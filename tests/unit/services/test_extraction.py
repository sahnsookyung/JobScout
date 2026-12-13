"""
Unit Tests: Extraction Service

Tests the extraction service functionality without requiring
running services.

Usage:
    uv run pytest tests/unit/services/test_extraction.py -v
"""

import asyncio
import pytest
import threading
from unittest.mock import Mock, patch, AsyncMock, MagicMock

from fastapi.testclient import TestClient


class TestValidateResumePath:
    """Test _validate_resume_path function."""

    def test_valid_app_path(self):
        """Valid /app path is accepted."""
        from services.extraction.main import _validate_resume_path
        is_valid, path = _validate_resume_path("/app/resume.pdf")
        assert is_valid is True
        assert path.endswith("resume.pdf")

    def test_valid_data_path(self):
        """Valid /data path is accepted."""
        from services.extraction.main import _validate_resume_path
        is_valid, path = _validate_resume_path("/data/resume.pdf")
        assert is_valid is True

    def test_valid_cwd_path(self):
        """Valid CWD path is accepted."""
        from services.extraction.main import _validate_resume_path
        import os
        cwd_path = os.path.join(os.getcwd(), "resume.pdf")
        is_valid, path = _validate_resume_path(cwd_path)
        assert is_valid is True

    def test_invalid_path_rejected(self):
        """Invalid path is rejected."""
        from services.extraction.main import _validate_resume_path
        is_valid, error = _validate_resume_path("/etc/passwd")
        assert is_valid is False
        assert "Invalid" in error

    def test_path_traversal_rejected(self):
        """Path traversal is rejected."""
        from services.extraction.main import _validate_resume_path
        is_valid, error = _validate_resume_path("/app/../../../etc/passwd")
        assert is_valid is False


class TestExtractionState:
    """Test ExtractionState class."""

    def test_initialization(self):
        """Test ExtractionState initializes correctly."""
        from services.extraction.main import ExtractionState, ExtractionConsumer

        mock_ctx = Mock()
        mock_consumer = Mock(spec=ExtractionConsumer)
        state = ExtractionState(mock_ctx, mock_consumer)

        assert state.ctx is mock_ctx
        assert state.consumer is mock_consumer
        assert isinstance(state.stop_event, type(threading.Event()))
        assert state.consumer_task is None

    def test_stop_event_initially_clear(self):
        """Stop event is initially clear."""
        from services.extraction.main import ExtractionState, ExtractionConsumer

        mock_ctx = Mock()
        mock_consumer = Mock(spec=ExtractionConsumer)
        state = ExtractionState(mock_ctx, mock_consumer)

        assert state.stop_event.is_set() is False

    def test_stop_event_can_be_set(self):
        """Stop event can be set."""
        from services.extraction.main import ExtractionState, ExtractionConsumer

        mock_ctx = Mock()
        mock_consumer = Mock(spec=ExtractionConsumer)
        state = ExtractionState(mock_ctx, mock_consumer)

        state.stop_event.set()
        assert state.stop_event.is_set() is True

    def test_consumer_task_assignable(self):
        """Consumer task can be assigned."""
        from services.extraction.main import ExtractionState, ExtractionConsumer

        mock_ctx = Mock()
        mock_consumer = Mock(spec=ExtractionConsumer)
        state = ExtractionState(mock_ctx, mock_consumer)

        state.consumer_task = "dummy_task"
        assert state.consumer_task == "dummy_task"


class TestExtractionModels:
    """Test extraction Pydantic models."""

    def test_extract_resume_request_valid(self):
        """ExtractResumeRequest accepts resume_file."""
        from services.extraction.main import ExtractResumeRequest

        req = ExtractResumeRequest(resume_file="/app/resume.pdf")
        assert req.resume_file == "/app/resume.pdf"
        assert req.force_re_extraction is False

    def test_extract_response_defaults(self):
        """ExtractResponse has default processed."""
        from services.extraction.main import ExtractResponse

        resp = ExtractResponse(success=True, message="Done")
        assert resp.success is True
        assert resp.processed == 0

    def test_extract_response_with_fingerprint(self):
        """ExtractResponse accepts fingerprint."""
        from services.extraction.main import ExtractResponse

        resp = ExtractResponse(success=True, message="Done", processed=1, fingerprint="fp-123")
        assert resp.fingerprint == "fp-123"


class TestExtractionLogging:
    """Test extraction logging setup."""

    def test_setup_logging(self):
        """Test setup_service_logging configures logging."""
        from core.logging_utils import setup_service_logging
        import logging
        # Just verify it runs without error
        setup_service_logging(logging.getLogger("test"))


class TestExtractionEndpoints:
    """Test extraction FastAPI endpoints."""

    @pytest.fixture
    def app_with_state(self):
        """Create app with mocked state."""
        from services.extraction.main import app, ExtractionState, ExtractionConsumer

        mock_ctx = Mock()
        mock_consumer = Mock(spec=ExtractionConsumer)
        state = ExtractionState(mock_ctx, mock_consumer)
        state.consumer_task = Mock()
        state.consumer_task.done.return_value = False
        state.batch_consumer_task = Mock()
        state.batch_consumer_task.done.return_value = False
        app.state.extraction = state

        return app, TestClient(app)

    def test_health(self, app_with_state):
        """Test /health endpoint."""
        app, client = app_with_state
        r = client.get("/health")
        assert r.status_code == 200
        data = r.json()
        assert data["status"] == "healthy"
        assert data["service"] == "extraction"
        assert data["consumer_running"] is True
        assert data["batch_consumer_running"] is True

    def test_metrics_endpoint_prometheus(self, app_with_state):
        """/metrics serves Prometheus text including worker-liveness gauges."""
        app, client = app_with_state
        r = client.get("/metrics")
        assert r.status_code == 200
        assert "text/plain" in r.headers.get("content-type", "")
        assert b"jobscout_scorer_route_total" in r.content
        assert b'jobscout_worker_running{service="extraction",worker="consumer"} 1.0' in r.content

    def test_health_degraded_when_worker_task_stops(self, app_with_state):
        """Health reflects stopped worker loops."""
        app, client = app_with_state
        app.state.extraction.consumer_task.done.return_value = True
        r = client.get("/health")
        assert r.status_code == 200
        data = r.json()
        assert data["status"] == "degraded"
        assert data["consumer_running"] is False

    def test_stop_sets_stop_event(self, app_with_state):
        """Test /extract/stop sets stop event."""
        app, client = app_with_state
        r = client.post("/extract/stop")
        assert r.status_code == 200
        assert app.state.extraction.stop_event.is_set()

    def test_extract_resume_valid_path(self, app_with_state):
        """Test /extract/resume with valid path."""
        app, client = app_with_state
        with patch("services.extraction.main.extract_resume_file",
                   return_value=(True, "fp-abc")):
            r = client.post("/extract/resume", json={"resume_file": "/app/resume.pdf"})
        assert r.status_code == 200
        data = r.json()
        assert data["success"] is True
        assert data["fingerprint"] == "fp-abc"

    def test_extract_resume_invalid_path(self, app_with_state):
        """Test /extract/resume with invalid path."""
        app, client = app_with_state
        r = client.post("/extract/resume", json={"resume_file": "/etc/passwd"})
        assert r.status_code == 200
        data = r.json()
        assert data["success"] is False
        assert "Invalid" in data["message"]

    def test_extract_resume_unchanged_response(self, app_with_state):
        """Test /extract/resume returns unchanged message when changed=False."""
        app, client = app_with_state
        with patch("services.extraction.main.extract_resume_file",
                   return_value=(False, "fp-same")):
            r = client.post("/extract/resume", json={"resume_file": "/app/resume.pdf"})
        assert r.status_code == 200
        data = r.json()
        assert data["success"] is True
        assert data["processed"] == 0
        assert "unchanged" in data["message"].lower()

    def test_extract_resume_exception_returns_failure(self, app_with_state):
        """Test /extract/resume returns failure on unexpected exception."""
        app, client = app_with_state
        with patch("services.extraction.main.extract_resume_file",
                   side_effect=Exception("DB unavailable")):
            r = client.post("/extract/resume", json={"resume_file": "/app/resume.pdf"})
        assert r.status_code == 200
        data = r.json()
        assert data["success"] is False


class TestExtractionConsumer:
    """Test ExtractionConsumer class."""

    @pytest.mark.asyncio
    async def test_do_process_validates_fields(self):
        """_do_process validates required fields."""
        from services.extraction.main import ExtractionConsumer

        mock_ctx = Mock()
        consumer = ExtractionConsumer(mock_ctx)

        success, result = await consumer._do_process("msg-1", {"task_id": "t-1"})
        assert success is False
        assert result["status"] == "failed"

    @pytest.mark.asyncio
    async def test_do_process_validates_path(self):
        """_do_process validates resume path."""
        from services.extraction.main import ExtractionConsumer

        mock_ctx = Mock()
        consumer = ExtractionConsumer(mock_ctx)

        success, result = await consumer._do_process(
            "msg-1",
            {"task_id": "t-1", "resume_file": "/etc/passwd"}
        )
        assert success is False
        assert result["status"] == "failed"
        assert "Invalid" in result.get("error", "")

    @pytest.mark.asyncio
    async def test_do_process_success(self):
        """_do_process returns success on completion."""
        from services.extraction.main import ExtractionConsumer

        mock_ctx = Mock()
        consumer = ExtractionConsumer(mock_ctx)

        with patch("services.extraction.main.extract_resume_file",
                   return_value=(True, "fp-123")):
            success, result = await consumer._do_process(
                "msg-1",
                {"task_id": "t-1", "resume_file": "/app/resume.pdf"}
            )

        assert success is True
        assert result["status"] == "completed"
        assert result["resume_fingerprint"] == "fp-123"

    @pytest.mark.asyncio
    async def test_do_process_skipped(self):
        """_do_process returns skipped when no changes."""
        from services.extraction.main import ExtractionConsumer

        mock_ctx = Mock()
        consumer = ExtractionConsumer(mock_ctx)
        repo = Mock()
        repo.get_structured_resume_by_fingerprint.return_value = Mock(
            extracted_data={"profile": {}}
        )

        with patch("services.extraction.main.extract_resume_file",
                   return_value=(False, "fp-123")), \
             patch("services.extraction.main.job_uow") as mock_uow:
            mock_uow.return_value.__enter__.return_value = repo
            success, result = await consumer._do_process(
                "msg-1",
                {"task_id": "t-1", "resume_file": "/app/resume.pdf"}
            )

        assert success is True
        assert result["status"] == "skipped"

    @pytest.mark.asyncio
    async def test_do_process_fails_when_extraction_skips_without_structured_resume(self):
        """_do_process fails closed when extraction produced no usable resume."""
        from services.extraction.main import ExtractionConsumer

        mock_ctx = Mock()
        consumer = ExtractionConsumer(mock_ctx)
        repo = Mock()
        repo.get_structured_resume_by_fingerprint.return_value = None

        with patch("services.extraction.main.extract_resume_file",
                   return_value=(False, "fp-123")), \
             patch("services.extraction.main.job_uow") as mock_uow:
            mock_uow.return_value.__enter__.return_value = repo
            success, result = await consumer._do_process(
                "msg-1",
                {"task_id": "t-1", "resume_file": "/app/resume.pdf"}
            )

        assert success is False
        assert result["status"] == "failed"
        assert "structured data" in result["error"]

    @pytest.mark.asyncio
    async def test_batch_consumer_invalid_message(self):
        """Batch consumer rejects message missing task_id."""
        from services.extraction.main import ExtractionBatchConsumer

        mock_ctx = Mock()
        stop_event = threading.Event()
        consumer = ExtractionBatchConsumer(mock_ctx, stop_event)

        success, result = await consumer._do_process("msg-1", {})
        assert success is False
        assert result["status"] == "failed"
        assert "task_id" in result.get("error", "")

    @pytest.mark.asyncio
    async def test_batch_consumer_processes_job_batches(self):
        """Batch consumer should process queued extraction batch work."""
        from services.extraction.main import ExtractionBatchConsumer

        mock_ctx = Mock()
        stop_event = threading.Event()
        consumer = ExtractionBatchConsumer(mock_ctx, stop_event)

        with patch("services.extraction.main.run_job_extraction", return_value=4):
            success, result = await consumer._do_process(
                "msg-1",
                {"task_id": "t-1", "limit": 25},
            )

        assert success is True
        assert result["status"] == "completed"
        assert result["processed"] == 4

    @pytest.mark.asyncio
    async def test_batch_consumer_uses_background_budget_lane(self):
        """Catalog extraction cannot consume requests reserved for interactive work."""
        from services.extraction.main import ExtractionBatchConsumer

        mock_ctx = Mock()
        consumer = ExtractionBatchConsumer(mock_ctx, threading.Event())

        with patch("services.extraction.main.run_job_extraction", return_value=1), patch(
            "services.extraction.main.global_llm_budget_lane"
        ) as budget_lane:
            success, _ = await consumer._do_process(
                "msg-1",
                {"task_id": "t-1", "limit": 25},
            )

        assert success is True
        budget_lane.assert_called_once_with("background")

    @pytest.mark.asyncio
    async def test_batch_consumer_processes_targeted_recovery_jobs(self):
        """Targeted recovery batches pass explicit job IDs into extraction."""
        from services.extraction.main import ExtractionBatchConsumer

        mock_ctx = Mock()
        stop_event = threading.Event()
        consumer = ExtractionBatchConsumer(mock_ctx, stop_event)

        with patch("services.extraction.main.run_job_extraction", return_value=2) as run_job_extraction:
            success, result = await consumer._do_process(
                "msg-1",
                {
                    "task_id": "extract-recovered-1",
                    "limit": 25,
                    "job_ids": ["job-1", "job-2"],
                    "description_recovery_run_id": "recovery-run-1",
                },
            )

        assert success is True
        assert result["status"] == "completed"
        assert result["processed"] == 2
        assert result["targeted_jobs"] == 2
        assert result["description_recovery_run_id"] == "recovery-run-1"
        run_job_extraction.assert_called_once_with(
            mock_ctx,
            stop_event,
            25,
            job_ids=["job-1", "job-2"],
            description_recovery_run_id="recovery-run-1",
        )

    @pytest.mark.asyncio
    async def test_batch_consumer_enqueues_followup_embeddings_batch(self):
        """Batch consumer queues embeddings only after extraction completes."""
        from services.extraction.main import ExtractionBatchConsumer

        mock_ctx = Mock()
        stop_event = threading.Event()
        consumer = ExtractionBatchConsumer(mock_ctx, stop_event)
        followup = {"task_id": "embed-1", "limit": 25}

        with patch("services.extraction.main.run_job_extraction", return_value=4), \
             patch("services.extraction.main.enqueue_job", return_value="1-0") as enqueue:
            success, result = await consumer._do_process(
                "msg-1",
                {
                    "task_id": "extract-1",
                    "limit": 25,
                    "enqueue_embeddings_batch": followup,
                },
            )

        assert success is True
        assert result["status"] == "completed"
        assert result["processed"] == 4
        assert result["followup_embeddings_batch_enqueued"] is True
        assert result["followup_embeddings_task_id"] == "embed-1"
        enqueue.assert_called_once_with("embeddings:batch", followup)

    @pytest.mark.asyncio
    async def test_batch_consumer_fails_when_followup_embeddings_payload_invalid(self):
        """Invalid follow-up payloads surface as failed batch completion."""
        from services.extraction.main import ExtractionBatchConsumer

        mock_ctx = Mock()
        stop_event = threading.Event()
        consumer = ExtractionBatchConsumer(mock_ctx, stop_event)

        with patch("services.extraction.main.run_job_extraction", return_value=4), \
             patch("services.extraction.main.enqueue_job") as enqueue:
            success, result = await consumer._do_process(
                "msg-1",
                {
                    "task_id": "extract-1",
                    "limit": 25,
                    "enqueue_embeddings_batch": "embed-1",
                },
            )

        assert success is False
        assert result["status"] == "failed"
        assert result["followup_stage"] == "embeddings"
        assert "enqueue_embeddings_batch" in result["error"]
        enqueue.assert_not_called()

    @pytest.mark.asyncio
    async def test_batch_consumer_requeues_on_batch_exception(self, caplog):
        """Transient batch failures should enqueue a bounded retry payload."""
        from services.extraction.main import ExtractionBatchConsumer

        mock_ctx = Mock()
        stop_event = threading.Event()
        consumer = ExtractionBatchConsumer(mock_ctx, stop_event)

        with patch("services.extraction.main.run_job_extraction", side_effect=RuntimeError("db went away")), \
             patch("services.extraction.main.enqueue_job", return_value="1-0") as enqueue:
            success, result = await consumer._do_process(
                "msg-1",
                {"task_id": "extract-1", "limit": 25},
            )

        assert success is False
        assert result["status"] == "failed"
        assert "db went away" not in caplog.text + str(result)
        assert result["retry_enqueued"] is True
        assert result["batch_retry_count"] == 1
        enqueue.assert_called_once_with(
            "extraction:batch",
            {"task_id": "extract-1", "limit": 25, "batch_retry_count": 1},
        )

    @pytest.mark.asyncio
    async def test_batch_consumer_backs_off_on_provider_quota(self, caplog):
        """Provider quota failures should pause before bounded requeue."""
        from services.base.extraction import ProviderQuotaExceeded
        from services.extraction.main import ExtractionBatchConsumer

        mock_ctx = Mock()
        stop_event = threading.Event()
        consumer = ExtractionBatchConsumer(mock_ctx, stop_event)

        with patch(
            "services.extraction.main.run_job_extraction",
            side_effect=ProviderQuotaExceeded("tokens per day limit exceeded: private request"),
        ), patch("services.extraction.main.enqueue_job", return_value="1-0") as enqueue, patch(
            "services.extraction.main.asyncio.sleep",
            new_callable=AsyncMock,
        ) as sleep:
            success, result = await consumer._do_process(
                "msg-1",
                {"task_id": "extract-1", "limit": 25},
            )

        assert success is False
        assert result["status"] == "failed"
        assert result["retry_enqueued"] is True
        assert result["batch_retry_count"] == 0
        assert result["batch_quota_retry_count"] == 1
        assert "private request" not in caplog.text + str(result)
        assert result["provider_quota_backoff_seconds"] == 900
        sleep.assert_awaited_once_with(900)
        enqueue.assert_called_once_with(
            "extraction:batch",
            {
                "task_id": "extract-1",
                "limit": 25,
                "batch_quota_retry_count": 1,
            },
        )

    @pytest.mark.asyncio
    async def test_batch_consumer_does_not_requeue_after_retry_cap(self):
        """Batch retry payloads stop after the configured retry cap."""
        from services.extraction.main import ExtractionBatchConsumer

        mock_ctx = Mock()
        stop_event = threading.Event()
        consumer = ExtractionBatchConsumer(mock_ctx, stop_event)

        with patch("services.extraction.main.run_job_extraction", side_effect=RuntimeError("still broken")), \
             patch("services.extraction.main.enqueue_job") as enqueue:
            success, result = await consumer._do_process(
                "msg-1",
                {"task_id": "extract-1", "limit": 25, "batch_retry_count": 3},
            )

        assert success is False
        assert result["status"] == "failed"
        assert result["retry_enqueued"] is False
        assert result["batch_retry_count"] == 3
        enqueue.assert_not_called()


class TestExtractionLifespan:
    """Test extraction lifespan startup and shutdown."""

    @pytest.mark.asyncio
    async def test_lifespan_startup_sets_state(self):
        """Lifespan sets app.state.extraction to an ExtractionState instance."""
        from fastapi import FastAPI
        from services.extraction.main import ExtractionState, lifespan

        app = FastAPI()
        mock_ctx = Mock()
        mock_ctx.aclose = AsyncMock()

        done_task = asyncio.create_task(asyncio.sleep(0))
        _ = await done_task

        def _stub_create_task(coro):
            if hasattr(coro, "close"):
                coro.close()
            return done_task

        with patch("services.extraction.main.load_config"), \
             patch("services.extraction.main.AppContext.build", return_value=mock_ctx), \
             patch("asyncio.create_task", side_effect=_stub_create_task):
            async with lifespan(app):
                assert isinstance(app.state.extraction, ExtractionState)
                assert app.state.extraction.ctx is mock_ctx

    @pytest.mark.asyncio
    async def test_lifespan_shutdown_calls_aclose(self):
        """Lifespan shutdown invokes ctx.aclose() when available."""
        from fastapi import FastAPI
        from services.extraction.main import lifespan

        app = FastAPI()
        mock_ctx = Mock()
        mock_ctx.aclose = AsyncMock()

        done_task = asyncio.create_task(asyncio.sleep(0))
        _ = await done_task

        def _stub_create_task(coro):
            if hasattr(coro, "close"):
                coro.close()
            return done_task

        with patch("services.extraction.main.load_config"), \
             patch("services.extraction.main.AppContext.build", return_value=mock_ctx), \
             patch("asyncio.create_task", side_effect=_stub_create_task):
            async with lifespan(app):
                pass

        mock_ctx.aclose.assert_called_once()

    @pytest.mark.asyncio
    async def test_lifespan_shutdown_falls_back_to_sync_close(self):
        """Lifespan shutdown calls ctx.close() when ctx has no aclose."""
        from fastapi import FastAPI
        from services.extraction.main import lifespan

        app = FastAPI()

        class _SyncCtx:
            def close(self): pass

        mock_ctx = MagicMock(spec=_SyncCtx)

        done_task = asyncio.create_task(asyncio.sleep(0))
        _ = await done_task

        def _stub_create_task(coro):
            if hasattr(coro, "close"):
                coro.close()
            return done_task

        with patch("services.extraction.main.load_config"), \
             patch("services.extraction.main.AppContext.build", return_value=mock_ctx), \
             patch("asyncio.create_task", side_effect=_stub_create_task):
            async with lifespan(app):
                pass

        mock_ctx.close.assert_called_once()


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
