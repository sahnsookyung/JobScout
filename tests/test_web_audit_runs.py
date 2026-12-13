"""Exercise manual pipeline retries without relying on PostgreSQL isolation."""

import asyncio
from collections.abc import Iterator
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from core.matching_run_state import record_matching_state
from core.stream_consumer import StreamConsumerWithCompletion
from database.models import PipelineRun, PipelineRunStage, StructuredResume
from database.repositories.pipeline_run import PipelineRunRepository
from web.backend.dependencies import TenantContext
from web.backend.routers.pipeline_runs import get_pipeline_run, requeue_pipeline_run, retry_pipeline_run


@pytest.fixture
def retry_db() -> Iterator[Session]:
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    sessions = sessionmaker(bind=engine)
    with sessions() as db, patch("database.database.SessionLocal", sessions):
        conn = db.connection()
        conn.connection.create_function("now", 0, lambda: datetime.now(timezone.utc).isoformat())
        conn.connection.create_function("timezone", 2, lambda _, instant: instant)
        for model in (PipelineRun, PipelineRunStage, StructuredResume):
            fields = ", ".join(
                f'"{col.name}"' + (" DEFAULT CURRENT_TIMESTAMP" if col.name in {"created_at", "updated_at"} else "")
                for col in model.__table__.columns
            )
            conn.exec_driver_sql(f'CREATE TABLE "{model.__tablename__}" ({fields})')
        db.commit()
        yield db
    engine.dispose()


def _failed_run(db: Session, stage: str, owner: UUID, tenant: UUID | None) -> str:
    repo = PipelineRunRepository(db)
    source = repo.create_run(
        task_id="source", run_type="pipeline", owner_id=owner, tenant_id=tenant,
        current_stage=stage, resume_fingerprint="fingerprint",
    )
    repo.fail_run(source, error="private provider detail", retry_eligible=True)
    run_id = str(source.id)
    db.commit()
    return run_id


@pytest.mark.parametrize("tenant", [None, uuid4()])
def test_only_global_admin_can_retry_batches(retry_db: Session, tenant: UUID | None) -> None:
    user = SimpleNamespace(id=uuid4(), is_platform_admin=tenant is not None)
    context = TenantContext(tenant_id=tenant)
    run_id = _failed_run(retry_db, "embedding", user.id, tenant)
    with patch("web.backend.dependencies._auth_mode", return_value="required"), patch(
        "web.backend.services.pipeline_run_ops_service.enqueue_job",
    ) as enqueue:
        assert get_pipeline_run(run_id, retry_db, user, context).run.allowed_actions == []
        for route in (retry_pipeline_run, requeue_pipeline_run):
            with pytest.raises(HTTPException) as denied:
                route(run_id, retry_db, user, context)
            assert denied.value.status_code == 403
    enqueue.assert_not_called()


@pytest.mark.parametrize("stage", ["extraction", "embedding"])
def test_manual_batch_preserves_correlation_until_terminal(retry_db: Session, stage: str) -> None:
    user = SimpleNamespace(id=uuid4(), is_platform_admin=True)
    source = _failed_run(retry_db, stage, user.id, None)
    with patch("web.backend.services.pipeline_run_ops_service.enqueue_job") as enqueue:
        run = retry_pipeline_run(source, retry_db, user, TenantContext()).run
    stream, payload = enqueue.call_args.args
    worker = StreamConsumerWithCompletion(stream, "group", "worker", "done", Mock())
    worker._do_process = AsyncMock(side_effect=[
        (False, {"status": "failed", "retry_enqueued": True}),
        (True, {"status": "completed", "processed": 3}) if stage == "extraction"
        else (False, {"status": "failed", "error": "private provider detail"}),
    ])
    with patch("core.stream_consumer.publish_completion"), patch("core.stream_consumer.ack_message"):
        for field in ("owner_id", "tenant_id", "pipeline_run_id", "pipeline_stage_id", "task_id"):
            assert not asyncio.run(worker._process_message("1", {**payload, field: str(uuid4())}))
        worker._do_process.assert_not_awaited()
        assert not asyncio.run(worker._process_message("2", payload))
        retry_db.expire_all()
        assert retry_db.get(PipelineRun, UUID(run.id)).status == "running"
        assert asyncio.run(worker._process_message("3", payload)) == (stage == "extraction")
        assert not asyncio.run(worker._process_message("4", payload))
        assert worker._do_process.await_count == 2
    retry_db.expire_all()
    final = retry_db.get(PipelineRun, UUID(run.id))
    assert final.status == final.stages[0].status == ("completed" if stage == "extraction" else "failed")
    assert final.retry_eligible == (stage == "embedding")
    assert final.processed_count == (3 if stage == "extraction" else 0)


def test_matching_retry_requires_same_scope_and_uses_one_durable_run(retry_db: Session) -> None:
    user, other = SimpleNamespace(id=uuid4()), SimpleNamespace(id=uuid4())
    context = TenantContext(tenant_id=uuid4())
    source = _failed_run(retry_db, "matching", user.id, context.tenant_id)
    execute = retry_db.connection().exec_driver_sql
    execute("INSERT INTO structured_resume (id, owner_id, resume_fingerprint) VALUES (?, ?, 'fingerprint')",
            (uuid4().hex, other.id.hex))
    with patch("web.backend.services.pipeline_run_ops_service.enqueue_job") as enqueue, patch(
        "web.backend.services.pipeline_run_ops_service.consume_ephemeral_quota",
    ) as quota:
        for account, tenant in ((user, context), (other, context), (user, TenantContext())):
            with pytest.raises(HTTPException) as denied:
                retry_pipeline_run(source, retry_db, account, tenant)
            assert denied.value.status_code == 404
        enqueue.assert_not_called()
        quota.assert_not_called()
        execute("UPDATE structured_resume SET owner_id = ?", (user.id.hex,))
        run = retry_pipeline_run(source, retry_db, user, context).run
    payload = enqueue.call_args.args[1]
    assert "pipeline_run_id" not in payload
    record_matching_state(payload["task_id"], {**payload, "status": "completed"})
    retry_db.expire_all()
    durable = retry_db.scalars(select(PipelineRun).where(PipelineRun.task_id == payload["task_id"])).one()
    assert str(durable.id) == run.id
    assert durable.status == "completed"
    assert durable.stages == []


def test_publish_failure_ends_manual_retry(retry_db: Session) -> None:
    user = SimpleNamespace(id=uuid4(), is_platform_admin=True)
    source = _failed_run(retry_db, "extraction", user.id, None)
    with patch("web.backend.services.pipeline_run_ops_service.enqueue_job", side_effect=RuntimeError("private")):
        with pytest.raises(HTTPException) as failed:
            retry_pipeline_run(source, retry_db, user, TenantContext())
    assert failed.value.status_code == 503
    assert "private" not in failed.value.detail
    retry = retry_db.scalars(select(PipelineRun).where(PipelineRun.task_id != "source")).one()
    assert retry.status == retry.stages[0].status == "failed"
    assert retry.retry_eligible
    assert retry.last_error == "enqueue_failed"
