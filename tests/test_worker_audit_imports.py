"""Workspace boundaries across the imported-job orchestration path."""

from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest

from database.database import current_database_tenant_id
from services.orchestrator import main, scrape_pipeline


@pytest.mark.asyncio
@pytest.mark.parametrize("durable", [True, False])
async def test_import_jobs_keeps_workspace_through_background_batches(
    monkeypatch: pytest.MonkeyPatch, durable: bool,
) -> None:
    owner_id, tenant_id = str(uuid4()), str(uuid4())
    registry = main.OrchestratorRegistry()
    runs = Mock()
    runs.start_run.return_value = runs.start_stage.return_value = {"pipeline_run_id": "run"}
    state = main.app.state
    monkeypatch.setattr(state, "registry", registry, raising=False)
    monkeypatch.setattr(state, "ctx", Mock(), raising=False)
    monkeypatch.setattr(state, "pipeline_runs_enabled", durable)
    monkeypatch.setattr(state, "pipeline_runs", runs)
    monkeypatch.setattr(main, "get_task_state", Mock(return_value=None))
    saved = Mock()
    monkeypatch.setattr(main, "set_task_state", saved)
    monkeypatch.setattr(main, "_handle_task_done", AsyncMock())
    embed = AsyncMock(side_effect=[(2, None), (0, None)])
    monkeypatch.setattr(main, "_run_batch_stage_via_queue", embed)
    extract = Mock()
    monkeypatch.setattr(scrape_pipeline, "enqueue_job", extract)
    transport = httpx.ASGITransport(app=main.app)
    endpoint = "/orchestrate/pipelines/process-imported-jobs"
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        invalid = await client.post(endpoint, json={"tenant_id": "bad"})
        assert invalid.status_code == 422
        response = await client.post(endpoint, json={"owner_id": owner_id, "tenant_id": tenant_id})
        assert response.status_code == 200
        assert current_database_tenant_id() is None
        await registry.tasks[response.json()["task_id"]]

    if durable:
        assert runs.start_run.call_args.kwargs["owner_id"] == owner_id
        assert runs.start_run.call_args.kwargs["tenant_id"] == tenant_id
    assert embed.await_count == 2
    extraction = extract.call_args.args[1]
    for batch in (
        *(call.kwargs["correlation"] for call in embed.await_args_list),
        extraction,
        extraction["enqueue_embeddings_batch"],
    ):
        assert batch["tenant_id"] == tenant_id
        assert "owner_id" not in batch
        if durable:
            assert batch["pipeline_run_id"] == "run"
    assert saved.call_args.args[1]["status"] == "completed"
    for call in saved.call_args_list:
        assert call.args[1]["owner_id"] == owner_id
        assert call.args[1]["tenant_id"] == tenant_id

    monkeypatch.setattr(main, "get_task_state", Mock(return_value=saved.call_args.args[1]))
    restored = await main.OrchestrationState.create(response.json()["task_id"])
    assert restored.owner_id == owner_id
    assert restored.tenant_id == tenant_id
