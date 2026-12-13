"""Web task visibility across owners and workspaces, without external services."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
import pytest

from web.backend.dependencies import get_current_user, get_tenant_context
from web.backend.routers import pipeline


@pytest.mark.parametrize("method,path", [
    ("GET", "active"),
    ("POST", "stop"),
    ("POST", "process-jobs"),
    ("GET", "events/task"),
    ("GET", "resume-status/task"),
])
def test_pipeline_authenticates_before_resolving_tenant(
    monkeypatch: pytest.MonkeyPatch, method: str, path: str,
) -> None:
    monkeypatch.setenv("AUTH_MODE", "cloud-jwt")
    app = FastAPI()
    app.include_router(pipeline.router)

    def require_session() -> None:
        raise HTTPException(status_code=401, detail="Session required")

    app.dependency_overrides[get_current_user] = require_session
    with TestClient(app) as client:
        response = client.request(method, f"/api/pipeline/{path}", headers={"X-Tenant-Id": str(uuid4())})
    assert response.status_code == 401


def test_active_pipeline_resolves_membership_set_during_login(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AUTH_MODE", "cloud-jwt")
    app = FastAPI()
    app.include_router(pipeline.router)
    user = SimpleNamespace(id=uuid4())
    tenant = uuid4()

    def authenticate(request: Request) -> SimpleNamespace:
        if request.headers.get("X-Tenant-Id") != str(tenant):
            raise HTTPException(status_code=403, detail="No membership")
        request.state.tenant_id = tenant
        return user

    app.dependency_overrides[get_current_user] = authenticate
    with TestClient(app) as client, patch.object(pipeline, "_get_active_task", return_value=None) as active:
        assert client.get("/api/pipeline/active", headers={"X-Tenant-Id": str(tenant)}).status_code == 200
        assert client.get("/api/pipeline/active", headers={"X-Tenant-Id": str(uuid4())}).status_code == 403
        active.assert_called_once_with(user, tenant_id=tenant)


@pytest.mark.parametrize("mode,environment", [("google", "test"), ("dev-bypass", "production")])
def test_header_requires_trusted_tenant_outside_local_bypass(
    monkeypatch: pytest.MonkeyPatch, mode: str, environment: str,
) -> None:
    monkeypatch.setenv("AUTH_MODE", mode)
    monkeypatch.setenv("JOBSCOUT_ENV", environment)
    request = Request({"type": "http", "headers": [(b"x-tenant-id", str(uuid4()).encode())]})
    with pytest.raises(HTTPException) as denied:
        get_tenant_context(request)
    assert denied.value.status_code == 403
    request.state.tenant_id = uuid4()
    assert get_tenant_context(request).tenant_id == request.state.tenant_id


@pytest.mark.parametrize("mismatch", ["owner", "tenant", "missing_tenant", "task"])
def test_stale_marker_never_authorizes_mismatched_task(mismatch: str) -> None:
    app = FastAPI()
    owner = uuid4()
    tenant = uuid4()
    app.dependency_overrides[get_current_user] = lambda: SimpleNamespace(id=owner)
    app.include_router(pipeline.router)
    client = TestClient(app, headers={"X-Tenant-Id": str(tenant)})
    task = {
        "status": "running",
        "owner_id": str(uuid4() if mismatch == "owner" else owner),
        "task_id": "other" if mismatch == "task" else "task",
        "tenant_id": str(uuid4() if mismatch == "tenant" else tenant),
    }
    if mismatch == "missing_tenant":
        task.pop("tenant_id")
    with (
        patch.object(pipeline, "get_redis_client") as redis,
        patch.object(pipeline, "get_task_state", return_value=task),
        patch.object(pipeline, "set_task_cancellation_requested") as cancel,
    ):
        redis.return_value.get.return_value = "task"
        for endpoint in ("status", "events"):
            assert client.get(f"/api/pipeline/{endpoint}/task").status_code == 404
        assert client.get("/api/pipeline/active").json() is None
        assert client.post("/api/pipeline/stop").status_code == 404
        cancel.assert_not_called()


def test_same_owner_uses_independent_matching_markers_and_preserves_cancel_scope() -> None:
    user = SimpleNamespace(id=uuid4())
    first, second = uuid4(), uuid4()
    redis = MagicMock()
    markers: dict[str, str] = {}
    states: dict[str, dict] = {}

    def store_marker(key: str, value: str, *, ex: int, nx: bool = False) -> bool:
        if nx and key in markers:
            return False
        markers[key] = value
        return True

    def store_state(task_id: str, state: dict, *, ttl: int) -> None:
        states[task_id] = state

    redis.get.side_effect = markers.get
    redis.set.side_effect = store_marker
    with (
        patch.object(pipeline, "get_redis_client", return_value=redis),
        patch.object(pipeline, "set_task_state", side_effect=store_state),
        patch.object(pipeline, "get_task_state", side_effect=states.get),
        patch.object(pipeline, "enqueue_job") as enqueue,
        patch.object(pipeline, "consume_ephemeral_quota"),
        patch.object(pipeline, "set_task_cancellation_requested") as cancel,
    ):
        tasks = [
            pipeline._enqueue_matching_for_ready_resume(
                owner_id=user.id, upload_id="same", resume_fingerprint="same",
                trigger="resume_ready", tenant_id=tenant,
            )
            for tenant in (first, second, first)
        ]
        assert tasks[0] == tasks[2] and tasks[0] != tasks[1]
        assert enqueue.call_count == 2
        assert pipeline._get_active_task(user, tenant_id=second).task_id == tasks[1]
        assert pipeline._get_active_task(user) is None
        pipeline._stop_matching(user, tenant_id=first)
        cancel.assert_called_once_with(tasks[0], ttl=3600)
        assert states[tasks[0]]["owner_id"] == str(user.id)
        assert states[tasks[0]]["tenant_id"] == str(first)
        assert states[tasks[1]]["status"] == "pending"


def test_concurrent_stale_marker_replacement_respects_the_other_winner() -> None:
    redis = MagicMock()
    redis.set.return_value = False
    redis.get.return_value = b"old"
    redis.eval.return_value = b"concurrent"
    with patch.object(pipeline, "get_task_state", return_value={"status": "completed"}):
        assert pipeline._claim_active_task_id(redis, "owner", "mine") == "concurrent"
    key = "pipeline:active_task_id:owner"
    redis.set.assert_called_once_with(key, "mine", ex=3600, nx=True)
    redis.eval.assert_called_once_with(pipeline._REPLACE_STALE_MARKER, 1, key, b"old", "mine")
