from __future__ import annotations

from typing import Dict, Literal, Optional

from pydantic import BaseModel, Field

from core.config_loader import (
    CEREBRAS_OPENAI_COMPATIBLE_BASE_URL,
    GROQ_OPENAI_COMPATIBLE_BASE_URL,
    LlmConfig,
    LlmJudgeRuntimeConfig,
    PreferenceModelConfig,
    SemanticFitLlmConfig,
)
from core.llm.interfaces import LLMProvider
from core.llm.global_budget import BudgetedLLMProvider, global_llm_budget_enabled
from core.llm.openai_service import OpenAIService


class RuntimeLLMConfig(BaseModel):
    provider: Literal["openai_compatible", "groq", "cerebras"] = "openai_compatible"
    base_url: Optional[str] = None
    api_key: Optional[str] = Field(default=None, repr=False, exclude=True)
    api_secret: Optional[str] = Field(default=None, repr=False, exclude=True)
    headers: Optional[Dict[str, str]] = Field(default=None, repr=False, exclude=True)
    model: Optional[str] = None
    temperature: float = 0.0
    top_p: Optional[float] = Field(default=None, gt=0, le=1)
    timeout_seconds: Optional[int] = None
    structured_output_mode: Optional[Literal["auto", "json_schema", "json_object"]] = None
    max_output_tokens: Optional[int] = Field(default=None, ge=1)
    retry_max_attempts: Optional[int] = Field(default=None, ge=1, le=4)
    enable_thinking: Optional[bool] = None
    requirements_system_prompt: Optional[str] = None
    embedding_model: Optional[str] = None
    embedding_dimensions: Optional[int] = None
    embedding_input_type_enabled: bool = False
    embedding_timeout_seconds: int = 60
    embedding_requests_per_minute: int = 10
    embedding_base_url: Optional[str] = None
    embedding_api_key: Optional[str] = Field(default=None, repr=False, exclude=True)
    embedding_api_secret: Optional[str] = Field(default=None, repr=False, exclude=True)
    embedding_headers: Optional[Dict[str, str]] = Field(default=None, repr=False, exclude=True)


def runtime_llm_config_from_etl(config: LlmConfig) -> RuntimeLLMConfig:
    return RuntimeLLMConfig(
        provider=config.provider,
        base_url=config.base_url,
        api_key=config.api_key,
        api_secret=config.api_secret,
        headers=config.extraction_headers,
        model=config.extraction_model,
        max_output_tokens=config.extraction_max_output_tokens,
        temperature=config.extraction_temperature,
        structured_output_mode=config.structured_output_mode,
        embedding_model=config.embedding_model,
        embedding_dimensions=config.embedding_dimensions,
        embedding_input_type_enabled=config.embedding_input_type_enabled,
        embedding_timeout_seconds=config.embedding_timeout_seconds,
        embedding_requests_per_minute=config.embedding_requests_per_minute,
        embedding_base_url=config.embedding_base_url,
        embedding_api_key=config.embedding_api_key,
        embedding_api_secret=config.embedding_api_secret,
        embedding_headers=config.embedding_headers,
    )


def runtime_llm_config_from_preference(config: PreferenceModelConfig) -> RuntimeLLMConfig:
    return RuntimeLLMConfig(
        provider=config.provider,
        base_url=config.base_url,
        api_key=config.api_key,
        api_secret=config.api_secret,
        headers=config.headers,
        model=config.model,
        temperature=config.temperature,
        timeout_seconds=config.timeout_seconds,
        max_output_tokens=config.max_output_tokens,
        structured_output_mode=config.structured_output_mode,
        embedding_model=config.embedding_model,
        embedding_dimensions=config.embedding_dimensions,
        embedding_base_url=config.embedding_base_url,
        embedding_api_key=config.embedding_api_key,
        embedding_api_secret=config.embedding_api_secret,
        embedding_headers=config.embedding_headers,
    )


def runtime_llm_config_from_fit(config: SemanticFitLlmConfig) -> RuntimeLLMConfig:
    return RuntimeLLMConfig(
        provider=config.provider,
        base_url=config.base_url,
        api_key=config.api_key,
        api_secret=config.api_secret,
        headers=config.headers,
        model=config.model,
        temperature=config.temperature,
        timeout_seconds=config.timeout_seconds,
        max_output_tokens=config.max_output_tokens,
        structured_output_mode=config.structured_output_mode,
        enable_thinking=config.enable_thinking,
    )


def runtime_llm_config_from_match_judge(config: LlmJudgeRuntimeConfig) -> RuntimeLLMConfig:
    return RuntimeLLMConfig(
        provider=config.provider,
        base_url=config.base_url,
        api_key=config.api_key,
        api_secret=config.api_secret,
        headers=config.headers,
        model=config.model,
        temperature=config.temperature,
        timeout_seconds=config.timeout_seconds,
        max_output_tokens=config.max_output_tokens,
        structured_output_mode=config.structured_output_mode,
    )


def _normalize_chat_provider(provider: str) -> str:
    if provider in {"groq", "cerebras"}:
        return "openai_compatible"
    return provider


def _normalize_base_url(config: RuntimeLLMConfig) -> Optional[str]:
    if config.provider == "groq" and not str(config.base_url or "").strip():
        return GROQ_OPENAI_COMPATIBLE_BASE_URL
    if config.provider == "cerebras" and not str(config.base_url or "").strip():
        return CEREBRAS_OPENAI_COMPATIBLE_BASE_URL
    return config.base_url


def _normalize_structured_output_mode(
    config: RuntimeLLMConfig,
) -> Optional[Literal["auto", "json_schema", "json_object"]]:
    if config.provider == "cerebras" and config.structured_output_mode in (None, "auto"):
        return "json_object"
    return config.structured_output_mode


def build_llm_provider(config: RuntimeLLMConfig) -> LLMProvider:
    provider = _normalize_chat_provider(config.provider)
    if provider != "openai_compatible":
        raise RuntimeError(
            f"Unsupported runtime LLM provider '{config.provider}'. "
            "Only 'openai_compatible', 'groq', and 'cerebras' are supported at runtime."
        )
    if not str(config.model or "").strip():
        raise RuntimeError(
            f"Runtime LLM provider configuration requires a model for provider='{config.provider}'."
        )

    model_config = {
        "extraction_model": config.model,
        "embedding_model": config.embedding_model,
        "embedding_dimensions": config.embedding_dimensions,
        "embedding_input_type_enabled": config.embedding_input_type_enabled,
        "embedding_timeout_seconds": config.embedding_timeout_seconds,
        "embedding_requests_per_minute": config.embedding_requests_per_minute,
        "extraction_temperature": config.temperature,
        "extraction_top_p": config.top_p,
    }
    service = OpenAIService(
        base_url=_normalize_base_url(config),
        api_key=config.api_key,
        api_secret=config.api_secret,
        model_config=model_config,
        extraction_headers=config.headers,
        timeout_seconds=config.timeout_seconds,
        max_output_tokens=config.max_output_tokens,
        retry_max_attempts=config.retry_max_attempts,
        enable_thinking=config.enable_thinking,
        requirements_system_prompt=config.requirements_system_prompt,
        structured_output_mode=_normalize_structured_output_mode(config),
        embedding_base_url=config.embedding_base_url,
        embedding_api_key=config.embedding_api_key,
        embedding_api_secret=config.embedding_api_secret,
        embedding_headers=config.embedding_headers,
    )
    if global_llm_budget_enabled():
        return BudgetedLLMProvider(service)
    return service
