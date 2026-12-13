"""Provider failure handling without live credentials, network, Redis or sleeps."""

from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from types import SimpleNamespace
from unittest.mock import Mock, patch

import httpx
import openai
import pytest

from core import llm_evaluation_queue
from core.config_loader import LlmJudgeProviderRuntimeConfig
from core.http_retry import parse_retry_after
from core.llm.errors import is_local_llm_endpoint
from core.llm.openai_service import OpenAIService, _is_retryable
from core.llm.provider_chain import LLMProviderCandidate, LLMProviderChain, LLMProviderChainError
from core.llm.provider_health import _provider_status_payload, _run_entry_canary
from core.llm.provider_rate_limiter import ProviderCircuitBreaker
from core.llm_evaluation import MatchLlmEvaluationService
from tests.unit.core.llm.test_provider_rate_limiter import _FakeCircuitRedis


@pytest.fixture
def report(monkeypatch: pytest.MonkeyPatch) -> Mock:
    reporter = Mock()
    monkeypatch.setattr("core.operational_alerts.report_incident", reporter)
    monkeypatch.setenv("JOBSCOUT_CLOUD_GLOBAL_LLM_BUDGET_ENABLED", "false")
    return reporter


def _error(status: int, message: str, delay: str | None = None) -> openai.APIStatusError:
    response = httpx.Response(
        status, headers={"Retry-After": delay} if delay else {},
        request=httpx.Request("POST", "https://integrate.api.nvidia.com/v1/chat/completions"),
    )
    cls = openai.RateLimitError if status == 429 else openai.APIStatusError
    return cls(message, response=response, body={"error": {"message": message}})


@pytest.mark.parametrize(
    "status,message,category",
    [
        (401, "network timeout", "invalid_auth"),
        (403, "rate limit", "invalid_auth"),
        (404, "Page not found", "endpoint_not_found"),
        (410, "Gone", "endpoint_not_found"),
        (422, "invalid request", "invalid_request"),
    ],
)
def test_auth_and_route_failures_never_forward_input(
    status: int, message: str, category: str, report: Mock,
) -> None:
    primary, fallback = Mock(), Mock()
    primary.extract_structured_data.side_effect = _error(status, message + " private-data")
    chain = LLMProviderChain([
        LLMProviderCandidate("first", "nvidia", "requested", primary),
        LLMProviderCandidate("backup", "groq", "other", fallback),
    ], circuit_breaker=Mock(spec=ProviderCircuitBreaker))
    with pytest.raises(LLMProviderChainError) as caught:
        chain.extract_structured_data("private-input", {})
    assert caught.value.error_category == category
    assert not caught.value.retryable
    fallback.extract_structured_data.assert_not_called()
    if status == 422:
        report.assert_not_called()
    else:
        report.assert_called_once_with("llm", category, provider="nvidia", retry_after_seconds=None)
    assert "private" not in str(chain.last_attempts)


@pytest.mark.parametrize("status,message", [(404, "model_not_found"), (410, "Model reached end of life")])
def test_single_alert_when_an_sdk_error_triggers_fallback(
    status: int, message: str, report: Mock,
) -> None:
    primary = OpenAIService(api_key="test")
    fallback = Mock()
    fallback.extract_structured_data.return_value = {"ok": True}
    try:
        chain = LLMProviderChain([
            LLMProviderCandidate("first", "nvidia", "old", primary),
            LLMProviderCandidate("second", "groq", "backup", fallback),
        ], circuit_breaker=Mock(spec=ProviderCircuitBreaker))
        with patch.object(primary.client.chat.completions, "create", side_effect=_error(status, message)):
            result = chain.extract_structured_data("private-input", {"type": "object", "properties": {}})
        assert result == {"ok": True}
        report.assert_called_once_with("llm", "unsupported_model", provider="nvidia", retry_after_seconds=None)
    finally:
        primary.client.close()


def test_retired_model_is_skipped_across_jobs_without_losing_the_diagnosis(report: Mock) -> None:
    client = _FakeCircuitRedis()
    primary, backup = Mock(), Mock()
    primary.extract_structured_data.side_effect = _error(410, "model reached end of life")
    backup.extract_structured_data.return_value = {"ok": True}
    unavailable = LLMProviderCandidate("first", "nvidia", "old", primary)
    alternate = LLMProviderCandidate("first", "nvidia", "new", backup)
    for _ in range(2):
        chain = LLMProviderChain(
            [unavailable, alternate], circuit_breaker=ProviderCircuitBreaker(client_factory=lambda: client),
        )
        assert chain.extract_structured_data("job", {}) == {"ok": True}
    without_fallback = LLMProviderChain(
        [unavailable], circuit_breaker=ProviderCircuitBreaker(client_factory=lambda: client),
    )
    with pytest.raises(LLMProviderChainError) as caught:
        without_fallback.extract_structured_data("job", {})
    assert caught.value.error_category == "unsupported_model"
    assert not caught.value.retryable
    primary.extract_structured_data.assert_called_once()
    assert backup.extract_structured_data.call_count == 2
    report.assert_called_once()


def test_long_retry_after_defers_same_model_without_enabling_fallback(report: Mock) -> None:
    client = _FakeCircuitRedis()
    circuit = ProviderCircuitBreaker(client_factory=lambda: client)
    primary, fallback = Mock(), Mock()
    primary.extract_structured_data.side_effect = _error(429, "Slow down", "123")
    chain = LLMProviderChain([
        LLMProviderCandidate("first", "nvidia", "a", primary),
        LLMProviderCandidate("second", "groq", "b", fallback),
    ], circuit_breaker=circuit)
    for _ in range(2):
        with pytest.raises(LLMProviderChainError) as caught:
            chain.extract_structured_data("private-input", {})
        assert caught.value.error_category == "rate_limit"
        assert caught.value.attempts[0]["retry_after_seconds"] == 123
    primary.extract_structured_data.assert_called_once()
    fallback.extract_structured_data.assert_not_called()
    circuit.assert_available("first", model="b")
    report.assert_called_once_with("llm", "rate_limit", provider="nvidia", retry_after_seconds=123)


def test_long_delay_and_daily_quota_skip_local_retry(report: Mock, caplog: pytest.LogCaptureFixture) -> None:
    assert not _is_retryable(_error(429, "insufficient_quota"))
    assert not _is_retryable(_error(429, "daily quota exceeded"))
    assert _is_retryable(_error(429, "slow down", "1"))
    service = OpenAIService(api_key="test", retry_max_attempts=3)
    try:
        error = _error(429, "private provider details", "86400")
        with patch.object(service.client.embeddings, "create", side_effect=error) as create:
            with pytest.raises(openai.RateLimitError):
                service.generate_embedding("resume")
        create.assert_called_once()
        report.assert_called_once_with("llm", "rate_limit", provider="nvidia", retry_after_seconds=86400)
        assert "private provider details" not in caplog.text
    finally:
        service.client.close()


def test_retry_after_date_and_malformed_headers() -> None:
    soon = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=120), usegmt=True)
    assert 115 < parse_retry_after(soon) <= 120
    for invalid in ("0", "-4", "nan", "inf", "bad", None):
        assert parse_retry_after(invalid) is None
    assert parse_retry_after("90000") == 86400
    assert not is_local_llm_endpoint("https://example.test/localhost")
    assert not is_local_llm_endpoint("https://ollama.example.test/v1")
    assert is_local_llm_endpoint("http://[::1]:11434/v1")


def test_provider_status_includes_only_the_origin_of_signed_endpoints() -> None:
    entry = LlmJudgeProviderRuntimeConfig(
        name="proxy", provider="openai_compatible", model="test",
        base_url="https://user:private@example.org:8443/private/v1?token=private",
    )
    circuit = Mock(spec=ProviderCircuitBreaker)
    circuit.status.return_value = {}
    payload = _provider_status_payload(entry, circuit)
    assert payload["base_url"] == "https://example.org:8443"
    assert "private" not in str(payload)


def test_health_checks_do_not_publish_private_errors(report: Mock) -> None:
    entry = LlmJudgeProviderRuntimeConfig(name="nvidia", provider="nvidia", model="test")
    circuit = Mock(spec=ProviderCircuitBreaker)
    circuit.status.return_value = {}
    provider = Mock()
    provider.extract_structured_data.side_effect = _error(404, "private canary details")
    with patch("core.llm.provider_health.build_llm_provider", return_value=provider):
        result = _run_entry_canary(entry, circuit_breaker=circuit, rate_limiter=Mock())
    assert result["error"] == "endpoint_not_found"
    prior = {"nvidia:test": {**result, "error": "private canary details"}}
    assert "private" not in str(_provider_status_payload(entry, circuit, prior))
    report.assert_called_once()


def test_retry_after_reaches_evaluation_and_rq_without_shortening_configured_delays(
    report: Mock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = Mock()
    provider.extract_structured_data.side_effect = _error(429, "slow down", "120")
    evaluation = SimpleNamespace(id="id", analysis={})
    service = MatchLlmEvaluationService(Mock(), llm_provider=provider, config=Mock())
    service._run_provider(evaluation, {})
    assert evaluation.analysis["queue"]["retry_after_seconds"] == 120
    assert evaluation.retryable
    job = SimpleNamespace(retries_left=3, retry_intervals=[60, 300, 900])
    monkeypatch.setattr(llm_evaluation_queue, "get_current_job", lambda: job)
    monkeypatch.setattr(llm_evaluation_queue, "get_llm_evaluation_queue_pause_status", lambda: {})
    monkeypatch.setattr(llm_evaluation_queue, "_claim_evaluation_for_execution", Mock(return_value=True))
    monkeypatch.setattr(llm_evaluation_queue, "SessionLocal", Mock())
    worker = Mock()
    worker.resume_pending_evaluation.return_value = evaluation
    monkeypatch.setattr(llm_evaluation_queue, "MatchLlmEvaluationService", Mock(return_value=worker))
    with pytest.raises(llm_evaluation_queue.RetryableLlmEvaluationError):
        llm_evaluation_queue.process_llm_evaluation_task("id")
    assert job.retry_intervals == [121, 300, 900]  # RQ floors timestamps to whole seconds.
