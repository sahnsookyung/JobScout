"""Opt-in NVIDIA checks. Each distinct model gets one synthetic request per task."""

from __future__ import annotations

import re
from typing import Literal

from core.config_loader import NVIDIA_OPENAI_COMPATIBLE_BASE_URL, AppConfig, load_config
from core.llm.global_budget import (
    BudgetedLLMProvider,
    GlobalLlmBudgetExceeded,
    GlobalLlmBudgetUnavailable,
)
from core.llm.openai_service import _parse_structured_json_content
from core.llm.provider_chain import classify_llm_provider_error, runtime_config_from_provider_entry
from core.llm.provider_factory import (
    RuntimeLLMConfig,
    build_llm_provider,
    runtime_llm_config_from_match_judge,
)
from core.resume_variants.llm_generator import resume_request_settings

Task = Literal["review", "extraction", "resume"]
_PROBES = {
    "review": (
        "The job requires Python. The applicant knows Java and Python. "
        "Return the one matching skill as matched_skill.",
        "matched_skill", "Python",
    ),
    "extraction": (
        "Job description: Rust is required. Java is optional. "
        "Return the one required skill as required_skill.",
        "required_skill", "Rust",
    ),
    "resume": (
        "A resume states: Built a service using Go. The job requests Go and Ruby. "
        "Return only the skill supported by the resume as supported_skill.",
        "supported_skill", "Go",
    ),
}


def configured_models(config: AppConfig, task: Task) -> list[RuntimeLLMConfig]:
    """Return ordered NVIDIA runtimes, retaining missing keys for explicit reporting."""
    if task == "extraction" and config.etl and config.etl.llm:
        routing = config.etl.llm.job_routing
        # Mirror build_job_extraction_provider without constructing its ETL fallback.
        return [
            RuntimeLLMConfig(
                base_url=NVIDIA_OPENAI_COMPATIBLE_BASE_URL, api_key=routing.nvidia_api_key,
                model=model, temperature=1.0, top_p=0.95, enable_thinking=False,
                structured_output_mode="json_schema", timeout_seconds=routing.timeout_seconds,
                max_output_tokens=routing.max_output_tokens, retry_max_attempts=1,
            )
            for model in dict.fromkeys([routing.nvidia_model, *routing.nvidia_fallback_models])
        ]
    if task == "resume" and config.matching:
        entry = config.matching.resume_generation.runtime
        return [runtime_config_from_provider_entry(entry)] if entry.provider == "nvidia" else []
    if task != "review" or not config.matching:
        return []
    runtime = config.matching.llm_judge.runtime
    if not runtime.providers and (runtime.base_url or "").rstrip("/") == NVIDIA_OPENAI_COMPATIBLE_BASE_URL:
        return [runtime_llm_config_from_match_judge(runtime)]
    models = {}
    for entry in runtime.providers:
        if entry.provider == "nvidia" or (entry.base_url or "").rstrip("/") == NVIDIA_OPENAI_COMPATIBLE_BASE_URL:
            models.setdefault(entry.model, runtime_config_from_provider_entry(entry))
    return list(models.values())


def _request_nvidia_json(runtime: RuntimeLLMConfig, task: Task) -> bool:
    """Use the production request and accounting without fallback, retries or incident alerts."""
    prompt, field, expected = _PROBES[task]
    schema = {
        "type": "object",
        "properties": {field: {"type": "string"}},
        "required": [field],
        "additionalProperties": False,
    }
    system = "Return only the requested JSON object. Preserve skill spelling."
    messages = [{"role": "system", "content": system}, {"role": "user", "content": prompt}]
    options: dict[str, int | bool | None] = {
        "max_output_tokens": min(runtime.max_output_tokens or 512, 512),
        "retry_max_attempts": 1,
    }
    # Apply this after candidate substitution so overrides use their own model's settings.
    if task == "resume":
        timeout, thinking = resume_request_settings(runtime.model, runtime.timeout_seconds)
        options.update(timeout_seconds=timeout, enable_thinking=thinking)
    provider = build_llm_provider(runtime.model_copy(update=options))
    try:
        provider.client.max_retries = 0
        if runtime.structured_output_mode == "json_object":
            messages = provider._messages_with_schema_guidance(messages, schema)
            response_format = {"type": "json_object"}
        else:
            response_format = {
                "type": "json_schema",
                "json_schema": {"name": f"jobscout_{task}", "strict": True, "schema": schema},
            }
        if isinstance(provider, BudgetedLLMProvider):
            tokens = provider.estimate_budget_tokens(
                "extract_structured_data", prompt, schema, system_prompt=system, user_message=prompt,
            )
            response = provider._run_with_budget(
                tokens, lambda: provider._create_chat_completion(messages, response_format),
            )
        else:
            response = provider._create_chat_completion(messages, response_format)
        try:
            return _parse_structured_json_content(response.choices[0].message.content) == {field: expected}
        except (IndexError, TypeError, AttributeError, ValueError):
            return False
    finally:
        provider.client.close()


def _check_nvidia_model(check: str, task: Task, runtime: RuntimeLLMConfig) -> dict[str, str]:
    if (runtime.base_url or "").rstrip("/") != NVIDIA_OPENAI_COMPATIBLE_BASE_URL:
        return dict(check=check, status="blocked", message="Expected the official NVIDIA API endpoint.")
    key = (runtime.api_key or "").strip()
    if key.casefold() in {"", "none", "null", "your-nvidia-api-key", "changeme"} or key.startswith("${"):
        return dict(check=check, status="blocked", message="NVIDIA API key is missing or a placeholder.")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_./:-]{0,199}", runtime.model or ""):
        return dict(check=check, status="blocked", message="Invalid NVIDIA model identifier.")
    try:
        passed = _request_nvidia_json(runtime, task)
    except (GlobalLlmBudgetExceeded, GlobalLlmBudgetUnavailable):
        return dict(check=check, status="blocked", message="Global LLM budget unavailable or exhausted.")
    except Exception as exc:
        category = classify_llm_provider_error(exc)
        return dict(check=check, status="fail", message=f"NVIDIA request failed ({category}).")
    if not passed:
        return dict(check=check, status="fail", message="Unexpected structured response.")
    return dict(check=check, status="pass", message="Synthetic structured response verified.")


def validate_candidate(
    model: str, task: Task, *, config: AppConfig | None = None,
) -> dict[str, str]:
    """Probe just the nominated model using the task's primary NVIDIA settings."""
    if task not in _PROBES:
        return dict(check="nvidia.candidate", status="blocked", message="Unknown NVIDIA task.")
    check = f"nvidia.{task}.candidate"
    try:
        models = configured_models(config or load_config(), task)
    except Exception:
        return dict(check=check, status="blocked", message="Cannot load NVIDIA configuration.")
    if not models:
        return dict(check=check, status="blocked", message="No NVIDIA runtime configured.")
    return _check_nvidia_model(check, task, models[0].model_copy(update={"model": model}))


def run() -> list[dict[str, str]]:
    """Check configured NVIDIA models even when automated routing is disabled."""
    try:
        config = load_config()
    except Exception:
        return [dict(check="nvidia.config", status="blocked", message="Cannot load NVIDIA configuration.")]
    results = []
    for task in ("review", "extraction", "resume"):
        models = configured_models(config, task)
        if task == "resume" and not models:
            continue
        if not models:
            results.append(dict(
                check=f"nvidia.{task}", status="skip", message="No NVIDIA runtime configured.",
            ))
        for index, runtime in enumerate(models):
            label = f"fallback.{index}" if index else "primary"
            results.append(_check_nvidia_model(f"nvidia.{task}.{label}", task, runtime))
    return results
