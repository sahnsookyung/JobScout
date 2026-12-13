"""Operator alerts must never forward arbitrary diagnostics or account webhooks."""

from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call

import pytest
import requests
from rq import Retry

from core import operational_alerts as alerts
from notification import runtime_config


_WEBHOOK = "https://discord.com/api/v10/webhooks/1234/test-operator"
_ACCOUNT_WEBHOOK = "https://discord.com/api/webhooks/5678/test-account"


@pytest.fixture
def mock_ops(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    monkeypatch.setenv("JOBSCOUT_OPS_ALERTS_ENABLED", "true")
    monkeypatch.setenv("JOBSCOUT_OPS_DISCORD_WEBHOOK_URL", _WEBHOOK)
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", _ACCOUNT_WEBHOOK)
    monkeypatch.setenv("REDIS_URL", "redis://cache.invalid:6379/0")
    redis_factory = MagicMock()
    redis = redis_factory.from_url.return_value.__enter__.return_value
    queue = Mock()
    post = Mock(return_value=Mock(status_code=204))
    runtime = Mock(return_value=SimpleNamespace(dry_run=False))
    monkeypatch.setattr(alerts, "Redis", redis_factory)
    monkeypatch.setattr(alerts, "Queue", queue)
    monkeypatch.setattr(alerts.requests, "post", post)
    monkeypatch.setattr(runtime_config, "get_notification_runtime_config", runtime)
    return SimpleNamespace(
        connect=redis_factory.from_url, redis=redis, queue=queue, post=post, runtime=runtime,
    )


@pytest.mark.parametrize("enabled", [None, "false"])
def test_ops_require_explicit_enablement(
    mock_ops: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, enabled: str | None,
) -> None:
    if enabled is None:
        monkeypatch.delenv("JOBSCOUT_OPS_ALERTS_ENABLED")
    else:
        monkeypatch.setenv("JOBSCOUT_OPS_ALERTS_ENABLED", enabled)
    assert not alerts.report_incident("llm", "timeout")
    assert alerts.deliver_incident("llm", "timeout", "openai", None) is None
    mock_ops.connect.assert_not_called()
    mock_ops.queue.assert_not_called()
    mock_ops.post.assert_not_called()


def test_ops_queue_bounded_deduplicated_event(mock_ops: SimpleNamespace) -> None:
    mock_ops.redis.set.side_effect = [True, False]
    assert alerts.report_incident("scraper", "rate_limited", provider="JobSpy", retry_after_seconds=4.3)
    assert not alerts.report_incident("scraper", "rate_limit", provider="jobspy")

    key = "jobscout:ops:scraper:jobspy:rate_limit"
    lease = call(key, "1", nx=True, ex=30)
    assert mock_ops.redis.set.call_args_list == [lease, lease]
    mock_ops.queue.assert_called_once_with("notifications", connection=mock_ops.redis)
    mock_ops.queue.return_value.enqueue.assert_called_once_with(
        alerts.deliver_incident, "scraper", "rate_limit", "jobspy", 5,
        ttl=900, job_timeout=20, result_ttl=0, failure_ttl=3600,
    )
    mock_ops.redis.expire.assert_called_once_with(key, 900)
    mock_ops.post.assert_not_called()


def test_ops_drop_unrecognized_diagnostics(mock_ops: SimpleNamespace) -> None:
    assert not alerts.report_incident("private-input", "timeout")
    assert not alerts.report_incident("llm", "private-input")
    mock_ops.connect.assert_not_called()
    assert alerts.report_incident("llm", "unauthorized", provider="private-input", retry_after_seconds=float("inf"))
    assert mock_ops.queue.return_value.enqueue.call_args.args == (
        alerts.deliver_incident, "llm", "invalid_auth", "other", None,
    )
    assert "private-input" not in str(mock_ops.redis.mock_calls)


@pytest.mark.parametrize("failure", ["connect", "enqueue"])
def test_ops_enqueue_failure_is_redacted(
    mock_ops: SimpleNamespace, caplog: pytest.LogCaptureFixture, failure: str,
) -> None:
    target = mock_ops.connect if failure == "connect" else mock_ops.queue.return_value.enqueue
    target.side_effect = RuntimeError("private-connection-string")
    assert not alerts.report_incident("scraper", "timeout", provider="jobspy")
    assert "Unable to queue operator alert" in caplog.text
    assert "private-connection-string" not in caplog.text
    mock_ops.redis.expire.assert_not_called()
    mock_ops.post.assert_not_called()


def test_ops_dry_run_skips_delivery(mock_ops: SimpleNamespace) -> None:
    mock_ops.runtime.return_value.dry_run = True
    assert alerts.deliver_incident("llm", "timeout", "openai", None) is None
    mock_ops.post.assert_not_called()


def test_ops_delivery_uses_only_dedicated_webhook(mock_ops: SimpleNamespace) -> None:
    assert alerts.deliver_incident("llm", "provider_quota", "groq", 42) is None
    mock_ops.post.assert_called_once()
    args, kwargs = mock_ops.post.call_args
    assert args == (_WEBHOOK,)
    assert kwargs["allow_redirects"] is False
    assert kwargs["timeout"] == (3, 6)
    assert kwargs["json"]["allowed_mentions"] == {"parse": []}
    content = kwargs["json"]["content"]
    assert all(text in content for text in ("LLM", "groq", "provider_quota", "42 seconds"))
    assert _WEBHOOK not in content and _ACCOUNT_WEBHOOK not in content


def test_ops_worker_revalidates_incident(mock_ops: SimpleNamespace) -> None:
    with pytest.raises(ValueError, match="Unknown operator incident"):
        alerts.deliver_incident("llm", "timeout", "@everyone", None)
    mock_ops.post.assert_not_called()


@pytest.mark.parametrize("url", ["", "https://discord.com.invalid/api/webhooks/123/test", _WEBHOOK + "?redirect=1"])
def test_ops_never_fall_back_to_account_notifications(
    mock_ops: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, url: str,
) -> None:
    monkeypatch.setenv("JOBSCOUT_OPS_DISCORD_WEBHOOK_URL", url)
    with pytest.raises(ValueError, match="dedicated"):
        alerts.deliver_incident("scraper", "timeout", "jobspy", None)
    mock_ops.post.assert_not_called()


@pytest.mark.parametrize(
    ("status", "body", "headers", "seconds"),
    [
        (429, {"retry_after": 3.1}, {"Retry-After": "7"}, 4),
        (429, ValueError("invalid JSON"), {"Retry-After": "12"}, 12),
        (429, {}, {"X-RateLimit-Reset-After": "1.25"}, 2),
        (429, {"retry_after": -1}, {"Retry-After": "not a delay"}, 60),
        (503, {}, {}, 60),
    ],
)
def test_ops_discord_backoff(
    mock_ops: SimpleNamespace, status: int, body: object,
    headers: dict[str, str], seconds: int,
) -> None:
    response = mock_ops.post.return_value
    response.status_code = status
    response.headers = headers
    response.json.side_effect = [body]
    retry = alerts.deliver_incident("llm", "server_error", "openai", None)
    assert isinstance(retry, Retry)
    assert retry.max == 2 and retry.intervals == [seconds]
    mock_ops.post.assert_called_once()


def test_long_webhook_backoff_does_not_expire_the_scheduled_job(
    mock_ops: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    job = SimpleNamespace(ttl=900)
    monkeypatch.setattr(alerts, "get_current_job", lambda: job)
    mock_ops.post.return_value.status_code = 429
    mock_ops.post.return_value.json.return_value = {"retry_after": 1200}
    retry = alerts.deliver_incident("llm", "timeout", "nvidia", None)
    assert retry.intervals == [1201]
    assert job.ttl == 2101


def test_ops_retry_transport_error_without_secret(
    mock_ops: SimpleNamespace, caplog: pytest.LogCaptureFixture,
) -> None:
    mock_ops.post.side_effect = requests.Timeout(f"Timed out at {_WEBHOOK}")
    retry = alerts.deliver_incident("scraper", "timeout", "jobspy", None)
    assert isinstance(retry, Retry)
    assert retry.max == 2 and retry.intervals == [60]
    assert _WEBHOOK not in caplog.text + repr(vars(retry))


@pytest.mark.parametrize("status", [302, 400, 401, 404])
def test_ops_permanent_refusal_keeps_only_status(
    mock_ops: SimpleNamespace, caplog: pytest.LogCaptureFixture, status: int,
) -> None:
    response = mock_ops.post.return_value
    response.status_code = status
    response.text = f"private diagnostic at {_WEBHOOK}"
    with pytest.raises(RuntimeError, match=f"HTTP {status}") as caught:
        alerts.deliver_incident("llm", "unsupported_model", "gemini", None)
    assert _WEBHOOK not in caplog.text + str(caught.value)
    assert "private diagnostic" not in caplog.text + str(caught.value)
    mock_ops.post.assert_called_once()
    assert mock_ops.post.call_args.kwargs["allow_redirects"] is False
