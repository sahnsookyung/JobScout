"""Run real RQ jobs against an isolated queue, without calling a provider."""

import time
from concurrent.futures import ThreadPoolExecutor
from typing import Iterator
from unittest.mock import Mock
from uuid import uuid4

import pytest
from redis import Redis
from rq import Queue, SimpleWorker
from rq.registry import ScheduledJobRegistry

from core import llm_evaluation_queue as tasks

pytestmark = pytest.mark.redis


@pytest.fixture
def review_queue(redis_url: str, monkeypatch: pytest.MonkeyPatch) -> Iterator[Queue]:
    with Redis.from_url(redis_url) as client:
        name = f"review-test-{uuid4()}"
        queue = Queue(name, connection=client)
        monkeypatch.setattr(tasks, "LLM_RECOVERY_SWEEP_JOB_ID", f"{name}-sweep")
        monkeypatch.setattr(tasks, "_redis_conn", lambda: client)
        monkeypatch.setattr(tasks, "_queue", lambda: queue)
        monkeypatch.setattr(tasks, "monitor_nvidia_catalog", Mock())
        monkeypatch.setenv("JOBSCOUT_PUBLIC_TESTING_QUOTAS_ENABLED", "false")
        try:
            yield queue
        finally:
            for registry in (queue.scheduled_job_registry, queue.failed_job_registry, queue.finished_job_registry):
                for job_id in registry.get_job_ids():
                    registry.remove(job_id, delete_job=True)
            queue.delete(delete_jobs=True)


def _run_next(queue: Queue) -> None:
    """Promote one timer immediately to avoid wall-clock sleeps in tests."""
    registry = ScheduledJobRegistry(queue=queue)
    [job_id] = registry.get_job_ids()
    job = queue.fetch_job(job_id)
    registry.remove(job)
    queue.enqueue_job(job)
    SimpleWorker([queue], connection=queue.connection).work(burst=True)


def test_readiness_checks_queue_specific_workers_and_overdue_timers(
    review_queue: Queue, monkeypatch: pytest.MonkeyPatch,
) -> None:
    redis = review_queue.connection
    monkeypatch.setattr(tasks, "LLM_EVALUATION_QUEUE", review_queue.name)
    monkeypatch.setattr(tasks, "_db_backlog_status", lambda: {})
    tasks.schedule_llm_recovery_sweep(queue=review_queue)
    worker = SimpleWorker([review_queue], connection=redis)
    unrelated = SimpleWorker([Queue(f"other-{uuid4()}", connection=redis)], connection=redis)
    unrelated.register_birth()
    try:
        status = tasks.check_llm_evaluation_queue_readiness()
        assert status["ready"] is False
        assert "No active review worker" in status["error"]
        worker.register_birth()
        try:
            status = tasks.check_llm_evaluation_queue_readiness()
            assert status["ready"] is True
            assert status["scheduled"] == 0
            registry = review_queue.scheduled_job_registry
            [timer] = registry.get_job_ids()
            redis.zadd(registry.key, {timer: int(time.time()) - 180})
            status = tasks.check_llm_evaluation_queue_readiness()
            assert status["ready"] is False
            assert "scheduler" in status["error"]
        finally:
            worker.register_death()
    finally:
        unrelated.register_death()


def test_sweep_survives_multiple_cycles_and_concurrent_startup(
    review_queue: Queue, monkeypatch: pytest.MonkeyPatch,
) -> None:
    sweep = Mock(return_value=0)
    monkeypatch.setattr(tasks, "enqueue_stale_or_retryable_evaluations", sweep)
    pause = Mock(side_effect=[{"paused": False}, {"paused": True}, {"paused": False}])
    monkeypatch.setattr(tasks, "get_llm_evaluation_queue_pause_status", pause)
    with ThreadPoolExecutor(max_workers=2) as pool:
        states = list(pool.map(lambda _: tasks.schedule_llm_recovery_sweep(queue=review_queue), range(2)))
    assert sorted(result["state"] for result in states) == ["reused", "scheduled"]
    for _ in range(3):
        _run_next(review_queue)
        assert review_queue.scheduled_job_registry.count == 1
        assert tasks.schedule_llm_recovery_sweep(queue=review_queue)["state"] == "reused"
    assert sweep.call_count == 2
    assert review_queue.failed_job_registry.count == 0


def test_sweep_keeps_one_timer_when_database_fails_and_recovers(
    review_queue: Queue, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LLM_EVALUATION_RETRY_MAX", "1")
    monkeypatch.setenv("LLM_EVALUATION_RETRY_INTERVALS_SECONDS", "30")
    sweep = Mock(side_effect=[RuntimeError("offline"), RuntimeError("offline"), 0])
    monkeypatch.setattr(tasks, "enqueue_stale_or_retryable_evaluations", sweep)
    monkeypatch.setattr(tasks, "get_llm_evaluation_queue_pause_status", lambda: {})
    tasks.schedule_llm_recovery_sweep(queue=review_queue)
    for _ in range(3):
        _run_next(review_queue)
        assert review_queue.scheduled_job_registry.count == 1
    assert sweep.call_count == 3


def test_concurrent_recovery_does_not_double_enqueue_or_rewrite_metadata(
    review_queue: Queue, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LLM_EVALUATION_RETRY_MAX", "0")
    metadata = Mock()
    monkeypatch.setattr(tasks, "_update_evaluation_queue_metadata", metadata)
    evaluation_id = str(uuid4())
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(
            lambda _: tasks.enqueue_llm_evaluation(evaluation_id, queue=review_queue, skip_existing=True),
            range(2),
        ))
    assert results.count(None) == 1
    assert review_queue.count == 1
    assert not review_queue.jobs[0].retries_left
    metadata.assert_called_once()
