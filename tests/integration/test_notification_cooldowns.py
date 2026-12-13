"""Verify worker cooldowns with a real queue and no outbound webhook."""

import time
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from redis import Redis
from rq import Queue, SimpleWorker

from core import operational_alerts
from notification import runtime_config
from notification.service import NotificationRateLimiter, _rate_limit_scope

pytestmark = pytest.mark.redis


def test_discord_cooldowns_do_not_shorten_or_block_another_destination(redis_url: str) -> None:
    limiter = NotificationRateLimiter(redis_url)
    other = NotificationRateLimiter(redis_url)
    data = {"channel_type": "discord", "recipient": f"https://example.test/private/{uuid4()}"}
    first = _rate_limit_scope(data)
    second = _rate_limit_scope({**data, "recipient": f"https://example.test/private/{uuid4()}"})
    assert "private" not in first
    assert _rate_limit_scope({**data, "recipient": data["recipient"] + "?wait=true"}) == first
    personal = {"channel_type": "discord", "resolve_user_settings": True}
    assert _rate_limit_scope({**personal, "user_id": "A"}) != _rate_limit_scope({**personal, "user_id": "B"})
    with Redis.from_url(redis_url) as redis:
        try:
            limiter.set_rate_limit(first, 600)
            other.set_rate_limit(first, 5)
            assert redis.ttl(f"{limiter.RATE_LIMIT_PREFIX}{first}") >= 600
            assert other.get_wait_time(first) == 300
            assert other.get_wait_time(second) == 0
        finally:
            redis.delete(f"{limiter.RATE_LIMIT_PREFIX}{first}")
            limiter._get_redis().close()
            other._get_redis().close()


def test_rq_preserves_operator_alert_through_long_cooldown(
    redis_url: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JOBSCOUT_OPS_ALERTS_ENABLED", "true")
    monkeypatch.setenv("JOBSCOUT_OPS_DISCORD_WEBHOOK_URL", "https://discord.com/api/webhooks/123/test")
    monkeypatch.setattr(runtime_config, "get_notification_runtime_config", lambda: SimpleNamespace(dry_run=False))
    response = Mock(status_code=429, headers={})
    response.json.return_value = {"retry_after": 1200}
    post = Mock(return_value=response)
    monkeypatch.setattr(operational_alerts.requests, "post", post)
    with Redis.from_url(redis_url) as redis:
        queue = Queue(f"ops-{uuid4()}", connection=redis)
        job = queue.enqueue(operational_alerts.deliver_incident, "llm", "timeout", "nvidia", None, ttl=900)
        try:
            started = time.time()
            SimpleWorker([queue], connection=redis).work(burst=True)
            post.assert_called_once()
            assert redis.zscore(queue.scheduled_job_registry.key, job.id) >= started + 1200
            assert redis.ttl(job.key) >= 1200 or redis.ttl(job.key) == -1
        finally:
            job.delete()
            queue.delete(delete_jobs=True)
