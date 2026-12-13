"""Use the real provider/SDK with all outbound HTTP intercepted."""

import json
import os
from collections.abc import Iterator
from unittest.mock import MagicMock, patch

import httpx
import pytest

from core.config_loader import NVIDIA_OPENAI_COMPATIBLE_BASE_URL, load_config
from core.llm.global_budget import GlobalLlmBudgetExceeded
from scripts.validation import nvidia


@pytest.fixture
def nvidia_config() -> Iterator[MagicMock]:
    providers = [
        {"provider": "nvidia", "api_key_env": "NVIDIA_API_KEY", "model": model,
         "structured_output_mode": "json_object"}
        for model in ("vendor/review", "vendor/second", "vendor/review")
    ]
    providers.append({"provider": "groq", "api_key_env": "GROQ_API_KEY"})
    with (
        patch.dict(os.environ, {
            "PYTHON_DOTENV_DISABLED": "1",
            "NVIDIA_API_KEY": "secret-review",
            "NVIDIA_EXTRACTION_API_KEY": "secret-extract",
            "NVIDIA_EXTRACTION_MODEL": "vendor/extract",
            "NVIDIA_EXTRACTION_FALLBACK_MODELS": "vendor/extract,vendor/second",
            "RESUME_GENERATION_MODEL": "vendor/resume",
            "LLM_AS_A_JUDGE_PROVIDERS_JSON": json.dumps(providers),
            "GROQ_API_KEY": "secret-unrelated",
        }, clear=True),
        patch.object(httpx.Client, "send") as send,
        patch("core.operational_alerts.report_incident") as report,
    ):
        yield send
        report.assert_not_called()


def test_checks_every_distinct_nvidia_model(nvidia_config: MagicMock) -> None:
    request = httpx.Request("POST", NVIDIA_OPENAI_COMPATIBLE_BASE_URL)
    nvidia_config.side_effect = [
        httpx.Response(410, request=request, json={"error": {"message": "model retired secret"}}),
        *[
            httpx.Response(200, request=request, json={
                "choices": [{"message": {"role": "assistant", "content": content}}],
            }) for content in (
                '{"matched_skill":"Python"}', '{"required_skill":"Rust"}', '{"unexpected":"secret"}',
                '{"supported_skill":"Go"}',
            )
        ],
    ]
    rows = nvidia.run()
    assert [(row["check"], row["status"]) for row in rows] == [
        ("nvidia.review.primary", "fail"), ("nvidia.review.fallback.1", "pass"),
        ("nvidia.extraction.primary", "pass"), ("nvidia.extraction.fallback.1", "fail"),
        ("nvidia.resume.primary", "pass"),
    ]
    assert "unsupported_model" in rows[0]["message"]
    assert "secret" not in str(rows)
    requests = [call.args[0] for call in nvidia_config.call_args_list]
    assert all(str(r.url) == f"{NVIDIA_OPENAI_COMPATIBLE_BASE_URL}/chat/completions" for r in requests)
    assert [r.headers["authorization"] for r in requests] == (
        ["Bearer secret-review"] * 2 + ["Bearer secret-extract"] * 2 + ["Bearer secret-review"]
    )
    payloads = [json.loads(r.content) for r in requests]
    assert [p["model"] for p in payloads] == [
        "vendor/review", "vendor/second", "vendor/extract", "vendor/second", "vendor/resume",
    ]
    assert [p["response_format"]["type"] for p in payloads] == ["json_object"] * 2 + ["json_schema"] * 3
    assert payloads[3]["chat_template_kwargs"] == {"enable_thinking": False}
    assert payloads[4]["response_format"]["json_schema"]["name"] == "jobscout_resume"
    assert all(p["max_tokens"] <= 512 and "secret" not in str(p) for p in payloads)


def test_nvidia_candidate_validation(nvidia_config: MagicMock) -> None:
    config = load_config()
    nvidia_config.return_value = httpx.Response(
        429, request=httpx.Request("POST", NVIDIA_OPENAI_COMPATIBLE_BASE_URL),
        json={"error": {"message": "secret-retry"}},
    )
    with patch("core.llm.openai_service.OPENAI_CLIENT_MAX_RETRIES", 3):
        row = nvidia.validate_candidate("vendor/next", "extraction", config=config)
    assert row["status"] == "fail" and "rate_limit" in row["message"]
    assert "secret" not in str(row)
    assert config.etl.llm.job_routing.nvidia_model == "vendor/extract"
    assert json.loads(nvidia_config.call_args.args[0].content)["model"] == "vendor/next"
    assert nvidia.validate_candidate("https://other.example/?secret", "review")["status"] == "blocked"
    config.matching.llm_judge.runtime.providers[0].base_url = "https://other.example"
    assert nvidia.validate_candidate("vendor/next", "review", config=config)["status"] == "blocked"
    nvidia_config.assert_called_once()


def test_nvidia_missing_settings(nvidia_config: MagicMock) -> None:
    del os.environ["NVIDIA_API_KEY"], os.environ["NVIDIA_EXTRACTION_API_KEY"]
    os.environ["OPENAI_API_KEY"] = "secret-unrelated"
    assert [row["status"] for row in nvidia.run()] == ["blocked"] * 5
    os.environ["LLM_AS_A_JUDGE_PROVIDERS_JSON"] = "malformed secret"
    row, = nvidia.run()
    assert row["status"] == "blocked" and "secret" not in str(row)
    nvidia_config.assert_not_called()


def test_nvidia_budget_denial(nvidia_config: MagicMock) -> None:
    os.environ["JOBSCOUT_CLOUD_GLOBAL_LLM_BUDGET_ENABLED"] = "true"
    with patch("core.llm.global_budget.reserve_global_llm_budget", side_effect=GlobalLlmBudgetExceeded("secret")):
        row = nvidia.validate_candidate("vendor/next", "review")
    assert row["status"] == "blocked" and "secret" not in str(row)
    nvidia_config.assert_not_called()


def test_nvidia_unconfigured(nvidia_config: MagicMock) -> None:
    config = load_config()
    config.matching.llm_judge.runtime.providers = []
    config.matching.resume_generation.runtime.provider = "groq"
    config.etl = None
    with patch.object(nvidia, "load_config", return_value=config):
        assert [row["status"] for row in nvidia.run()] == ["skip", "skip"]
        assert nvidia.validate_candidate("vendor/next", "review")["status"] == "blocked"
        assert nvidia.validate_candidate("vendor/next", "resume")["status"] == "blocked"
    nvidia_config.assert_not_called()


@pytest.mark.parametrize(
    ("model", "options"),
    [("nvidia/nemotron-3.5-super-vl-120b-a12b", {"enable_thinking": False}), ("vendor/next", None)],
)
def test_resume_candidate_uses_interactive_settings(
    nvidia_config: MagicMock, model: str, options: dict[str, bool] | None,
) -> None:
    nvidia_config.return_value = httpx.Response(
        200, request=httpx.Request("POST", NVIDIA_OPENAI_COMPATIBLE_BASE_URL),
        json={"choices": [{"message": {"role": "assistant", "content": '{"supported_skill":"Go"}'}}]},
    )
    assert nvidia.validate_candidate(model, "resume")["status"] == "pass"
    request = nvidia_config.call_args.args[0]
    assert json.loads(request.content).get("chat_template_kwargs") == options
    assert request.extensions["timeout"]["read"] == 20


def test_resume_nvidia_candidate(nvidia_config: MagicMock) -> None:
    nvidia_config.return_value = httpx.Response(
        200, request=httpx.Request("POST", NVIDIA_OPENAI_COMPATIBLE_BASE_URL),
        json={"choices": [{"message": {"role": "assistant", "content": '{"supported_skill":"Go"}'}}]},
    )
    config = load_config()
    row = nvidia.validate_candidate("vendor/resume-next", "resume", config=config)
    assert row["check"] == "nvidia.resume.candidate" and row["status"] == "pass"
    assert json.loads(nvidia_config.call_args.args[0].content)["model"] == "vendor/resume-next"
    assert config.matching.resume_generation.runtime.model == "vendor/resume"
    config.matching.resume_generation.runtime.base_url = "https://other.example"
    assert nvidia.validate_candidate("vendor/next", "resume", config=config)["status"] == "blocked"
    nvidia_config.assert_called_once()


@pytest.mark.parametrize("key", [" ", "your-nvidia-api-key", "${NVIDIA_API_KEY}"])
def test_nvidia_placeholder_keys(nvidia_config: MagicMock, key: str) -> None:
    os.environ["NVIDIA_API_KEY"] = key
    assert nvidia.validate_candidate("vendor/next", "resume")["status"] == "blocked"
    nvidia_config.assert_not_called()
