"""Regression tests for claimed job recovery and batch-provider failures."""

import asyncio
from threading import Event
from unittest.mock import Mock, call, patch

import pytest

from services.base import embeddings


JOBS = [("job-1", "first"), ("job-2", "second")]
REQUIREMENTS = [("req-1", "first"), ("req-2", "second")]


@pytest.mark.parametrize("vectors", [None, [], [[1]], [[1], [2], [3]]])
def test_bad_job_count_retries_entire_batch_without_guessing_alignment(
    vectors: list[list[int]] | None,
) -> None:
    ctx = Mock()
    ctx.job_etl_service.ai.generate_embeddings_batch.return_value = vectors
    with patch.object(embeddings, "job_uow") as uow:
        repo = uow.return_value.__enter__.return_value
        assert embeddings._process_job_embedding_batch(ctx, Event(), JOBS) == 0
        repo.save_job_embedding.assert_not_called()
        assert repo.mark_embedding_retryable_failed.call_args_list == [
            call(job_id, "embedding_response_count_mismatch") for job_id, _ in JOBS
        ]


def test_cancel_before_and_after_claiming_jobs() -> None:
    ctx, stop = Mock(), Event()
    stop.set()
    with patch.object(embeddings, "job_uow") as uow:
        assert embeddings._run_embedding_batch(ctx, stop) == 0
        uow.assert_not_called()
        assert embeddings._process_job_embedding_batch(ctx, stop, JOBS) == 0
        ctx.job_etl_service.ai.generate_embeddings_batch.assert_not_called()
        repo = uow.return_value.__enter__.return_value
        assert repo.mark_embedding_retryable_failed.call_args_list == [
            call(job_id, "embedding_cancelled") for job_id, _ in JOBS
        ]


def test_cancel_mid_write_retries_only_unhandled_jobs() -> None:
    ctx, stop = Mock(), Event()
    ctx.job_etl_service.ai.generate_embeddings_batch.return_value = [[1], [2]]
    with patch.object(embeddings, "job_uow") as uow:
        repo = uow.return_value.__enter__.return_value
        repo.save_job_embedding.side_effect = lambda *_: stop.set()
        assert embeddings._process_job_embedding_batch(ctx, stop, JOBS) == 1
        repo.save_job_embedding.assert_called_once()
        repo.mark_embedding_retryable_failed.assert_called_once_with("job-2", "embedding_cancelled")


def test_provider_cancellation_propagates_after_releasing_claims() -> None:
    ctx = Mock()
    ctx.job_etl_service.ai.generate_embeddings_batch.side_effect = asyncio.CancelledError()
    with patch.object(embeddings, "job_uow") as uow:
        with pytest.raises(asyncio.CancelledError):
            embeddings._process_job_embedding_batch(ctx, Event(), JOBS)
        assert uow.return_value.__enter__.return_value.mark_embedding_retryable_failed.call_count == 2


def test_requirement_count_mismatch_falls_back_and_skips_deleted_rows() -> None:
    ctx = Mock()
    ctx.job_etl_service.ai.generate_query_embeddings_batch.return_value = [[1]]
    with patch.object(embeddings, "job_uow") as uow:
        repo = uow.return_value.__enter__.return_value
        row = Mock()
        repo.get_requirement_by_id.side_effect = [None, row]
        assert embeddings._process_requirement_embedding_batch(ctx, Event(), REQUIREMENTS) == 1
        repo.save_requirement_embedding.assert_not_called()
        ctx.job_etl_service.embed_requirement_one.assert_called_once_with(repo, row)


def test_provider_and_storage_failures_keep_payloads_private(
    caplog: pytest.LogCaptureFixture,
) -> None:
    ctx = Mock()
    error = RuntimeError("private-provider-payload")
    ai = ctx.job_etl_service.ai
    ai.generate_embeddings_batch.side_effect = [error, [[1], [2]]]
    ai.generate_query_embeddings_batch.side_effect = [error, [[1], [2]]]
    ctx.job_etl_service.embed_requirement_one.side_effect = error
    with patch.object(embeddings, "job_uow") as uow:
        repo = uow.return_value.__enter__.return_value
        repo.mark_embedding_retryable_failed.side_effect = [error, None, None]
        repo.save_job_embedding.side_effect = [error, None]
        repo.save_requirement_embedding.side_effect = [None, error]
        assert embeddings._process_job_embedding_batch(ctx, Event(), JOBS) == 0
        assert embeddings._process_job_embedding_batch(ctx, Event(), JOBS) == 1
        assert embeddings._process_requirement_embedding_batch(ctx, Event(), REQUIREMENTS) == 0
        assert embeddings._process_requirement_embedding_batch(ctx, Event(), REQUIREMENTS) == 1
        assert repo.mark_embedding_retryable_failed.call_args_list == [
            call("job-1", "embedding_provider_failed"),
            call("job-2", "embedding_provider_failed"),
            call("job-1", "embedding_write_failed"),
        ]
    assert "private-provider-payload" not in caplog.text
    assert all(record.exc_info is None for record in caplog.records)
