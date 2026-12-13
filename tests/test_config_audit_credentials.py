"""Credentials stay usable by clients without leaking through config or log exports."""

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from core.config_loader import (
    AppConfig,
    LlmJudgeProviderRuntimeConfig,
    LlmJudgeRuntimeConfig,
    apply_env_overrides,
)
from core.llm.provider_factory import runtime_llm_config_from_etl
from core.oci_critical_logging import emit_oci_critical_event


def test_secret_fields_are_not_exported() -> None:
    marker = "private-value"
    headers = {"X-Client": marker}
    config = AppConfig.model_validate({
        "database": {"url": f"postgresql://user:{marker}@localhost/db"},
        "schedule": {},
        "jobspy": {"url": "http://localhost", "api_token": marker},
        "orchestrator": {"redis_url": f"redis://:{marker}@localhost"},
        "etl": {"llm": {
            "api_key": marker,
            "api_secret": marker,
            "extraction_headers": headers,
            "embedding_api_key": marker,
            "embedding_api_secret": marker,
            "embedding_headers": headers,
        }},
        "preferences": {"parser": {"api_key": marker, "headers": headers}},
        "matching": {"llm_judge": {"runtime": {
            "api_key": marker,
            "providers": [{"provider": "groq", "api_key": marker, "headers": headers}],
        }}},
        "notifications": {
            "channels": {"discord": {"recipient": f"https://example.org/{marker}"}},
            "telegram_bot_token": marker,
            "redis_url": f"redis://:{marker}@localhost",
            "smtp": {"username": marker, "password": marker},
        },
    })
    runtime = runtime_llm_config_from_etl(config.etl.llm)
    assert runtime.api_key == marker
    assert runtime.headers == runtime.embedding_headers == headers
    assert config.matching.llm_judge.runtime.providers[0].api_key == marker
    for model in (config, runtime):
        assert marker not in repr(model)
        assert marker not in str(model.model_dump())
        assert marker not in model.model_dump_json()


@pytest.mark.parametrize("url", [
    "http://api.groq.com/v1",
    "https://api.groq.com:8443/v1",
    "https://user@api.groq.com/v1",
    "https://proxy.example.org/v1",
    "/v1",
])
def test_vendor_keys_never_follow_custom_urls(url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LLM_AS_A_JUDGE_API_KEY", raising=False)
    monkeypatch.setenv("LLM_AS_A_JUDGE_PROVIDER", "groq")
    monkeypatch.setenv("LLM_AS_A_JUDGE_BASE_URL", url)
    monkeypatch.setenv("GROQ_API_KEY", "vendor-key")
    runtime = apply_env_overrides({})["matching"]["llm_judge"]["runtime"]
    assert "api_key" not in runtime
    with pytest.raises(ValidationError, match="api.groq.com") as exc:
        LlmJudgeProviderRuntimeConfig(provider="groq", base_url=url, api_key="vendor-key")
    assert "vendor-key" not in str(exc.value)
    if url != "https://proxy.example.org/v1":
        with pytest.raises(ValidationError):
            LlmJudgeRuntimeConfig.model_validate(runtime)


@pytest.mark.parametrize("provider", ["openai_compatible", "cerebras"])
def test_proxy_uses_its_dedicated_key(provider: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_AS_A_JUDGE_PROVIDER", provider)
    monkeypatch.setenv("LLM_AS_A_JUDGE_BASE_URL", "http://localhost:11434/v1")
    monkeypatch.setenv("LLM_AS_A_JUDGE_API_KEY", "proxy-key")
    raw = apply_env_overrides({})["matching"]["llm_judge"]["runtime"]
    assert LlmJudgeRuntimeConfig.model_validate(raw).api_key == "proxy-key"


def test_implicit_provider_chain_key_requires_its_vendor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GROQ_API_KEY", "vendor-key")
    with pytest.raises(ValidationError, match="api.groq.com"):
        LlmJudgeProviderRuntimeConfig(
            provider="openai_compatible",
            base_url="https://proxy.example.org/v1",
            api_key_env="GROQ_API_KEY",
        )


def test_judge_runtime_matches_explicit_vendor_target(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LLM_AS_A_JUDGE_API_KEY", raising=False)
    monkeypatch.setenv("LLM_AS_A_JUDGE_PROVIDER", "cerebras")
    monkeypatch.setenv("LLM_AS_A_JUDGE_BASE_URL", "https://api.groq.com/openai/v1")
    monkeypatch.setenv("GROQ_API_KEY", "groq-key")
    raw = apply_env_overrides({})["matching"]["llm_judge"]["runtime"]
    assert LlmJudgeRuntimeConfig.model_validate(raw).api_key == "groq-key"


def test_web_configuration_validation_hides_private_input(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    from web.backend.config import AppConfig as WebConfig

    with pytest.raises(ValidationError) as exc:
        WebConfig.model_validate({"matching": {"llm_judge": {"runtime": {
            "api_key": "private-value",
            "base_url": "http://api.groq.com/v1",
        }}}})
    assert "private-value" not in str(exc.value)


def test_default_providers_follow_current_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("first-key", "second-key"):
        monkeypatch.setenv("NVIDIA_API_KEY", key)
        config = AppConfig.model_validate({"database": {"url": "test"}, "schedule": {}})
        assert config.matching.llm_judge.runtime.providers[0].api_key == key


def test_oci_logs_drop_nested_credentials(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("OCI_CRITICAL_LOG_ENABLED", "true")
    monkeypatch.setenv("OCI_CRITICAL_LOG_DIR", str(tmp_path))
    assert emit_oci_critical_event(
        "readiness_check",
        service="app",
        ready=True,
        details={"password": "private-value"},
        metadata=[{"token": "private-value"}],
        failure=ValueError("private-value"),
        **{"X-Api-Key": "private-value", "apiKey": "private-value"},
    )
    line = (tmp_path / "app.jsonl").read_text(encoding="utf-8")
    assert json.loads(line)["ready"] is True
    assert "private-value" not in line
