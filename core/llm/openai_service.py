"""
OpenAI Service - LLM implementation using OpenAI API.

Provides structured data extraction and embedding generation.
"""

import os
from functools import wraps
from typing import Dict, Any, List, Optional, Tuple
import json
import logging
import copy
import math
import re
import requests
import httpx

import openai
from openai import OpenAI
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)
from tenacity import RetryCallState
from core.http_retry import parse_retry_after
from core.llm.errors import LLMOutputTruncatedError
from core.llm.global_budget import (
    GlobalLlmBudgetUnavailable,
    consume_global_llm_request,
    global_llm_budget_enabled,
    reconcile_current_global_llm_request_usage,
)
from core.llm.interfaces import LLMProvider
from core.llm.system_prompts import (
    DEFAULT_EXTRACTION_SYSTEM_PROMPT,
    RESUME_EXTRACTION_SYSTEM_PROMPT,
    REQUIREMENTS_EXTRACTION_SYSTEM_PROMPT,
)
from core.llm.schema_models import (
    RESUME_SCHEMA,
    EXTRACTION_SCHEMA,
)

logger = logging.getLogger(__name__)

LLM_RETRY_MAX_ATTEMPTS = max(1, int(os.getenv("LLM_RETRY_MAX_ATTEMPTS", "4")))
LLM_RETRY_EXPONENTIAL_MAX_SECONDS = max(
    2,
    float(os.getenv("LLM_RETRY_EXPONENTIAL_MAX_SECONDS", "8")),
)
LLM_RATE_LIMIT_WAIT_CAP_SECONDS = max(
    1,
    float(os.getenv("LLM_RATE_LIMIT_WAIT_CAP_SECONDS", "30")),
)
OPENAI_CLIENT_MAX_RETRIES = max(0, int(os.getenv("OPENAI_CLIENT_MAX_RETRIES", "0")))
MAX_EMBEDDING_BATCH_SIZE = 32


# ---------------------------------------------------------------------------
# Retry helpers
# ---------------------------------------------------------------------------


def _is_retryable(exc: BaseException) -> bool:
    """Return True for transient errors that are worth retrying."""
    if isinstance(exc, (openai.RateLimitError, openai.InternalServerError)):
        from core.llm.provider_chain import classify_llm_provider_error

        # Never shorten the provider's requested pause or retry a hard quota.
        return (
            classify_llm_provider_error(exc) != "provider_quota"
            and _wait_from_rate_limit_headers(exc) <= LLM_RATE_LIMIT_WAIT_CAP_SECONDS
        )
    return isinstance(
        exc,
        (
            openai.APITimeoutError,
            openai.APIConnectionError,
        ),
    )


def _log_retry(retry_state: RetryCallState) -> None:
    """Log a warning before each retry sleep, including Retry-After info."""
    exc = retry_state.outcome.exception()
    wait = retry_state.next_action.sleep if retry_state.next_action else 0
    logger.warning(
        "%s type=%s attempt=%s retry_in=%.1fs",
        "Rate limit" if isinstance(exc, openai.RateLimitError) else "Transient API error",
        type(exc).__name__, retry_state.attempt_number, wait,
    )


def _parse_reset_duration(value: str) -> float:
    """Parse an OpenAI reset-timer header value like '1s', '500ms', '1m30s' into seconds."""
    if not isinstance(value, str) or len(value) > 128:
        return 0.0
    total = 0.0
    # More specific regex to avoid catastrophic backtracking (S5852)
    for amount, unit in re.findall(r"(\d+(?:\.\d+)?)(ms|s|m|h)", value):  # NOSONAR
        a = float(amount)
        if unit == "ms":
            total += a / 1000
        elif unit == "s":
            total += a
        elif unit == "m":
            total += a * 60
        else:  # h
            total += a * 3600
    return min(total, 86400.0)


def _wait_from_rate_limit_headers(exc: BaseException) -> float:
    """Extract the longest declared wait from rate-limit response headers.

    Reads (in priority order, taking the maximum):
      - ``retry-after``                seconds or an HTTP date
      - ``x-ratelimit-reset-requests`` OpenAI request-quota reset duration
      - ``x-ratelimit-reset-tokens``   OpenAI token-quota reset duration

    Returns 0.0 if no usable header is present.
    """
    try:
        headers = {k.lower(): v for k, v in exc.response.headers.items()}
        candidates = [parse_retry_after(headers.get("retry-after")) or 0.0]

        for header in ("x-ratelimit-reset-requests", "x-ratelimit-reset-tokens"):
            parsed = _parse_reset_duration(headers.get(header, ""))
            if parsed > 0:
                candidates.append(parsed)

        return max(candidates)
    except Exception:
        return 0.0


def _wait_respecting_retry_after(retry_state: RetryCallState) -> float:
    """Return how long tenacity should sleep before the next attempt.

    For rate limits and server errors, respect declared retry times.
    For all other retryable errors: falls back to capped exponential backoff.
    """
    exc = retry_state.outcome.exception()
    if isinstance(exc, (openai.RateLimitError, openai.InternalServerError)):
        wait = _wait_from_rate_limit_headers(exc)
        if wait > 0:
            wait = min(wait, LLM_RATE_LIMIT_WAIT_CAP_SECONDS)
            logger.info("Rate limit headers indicate %.1fs wait.", wait)
            return wait

    # Fallback: exponential backoff 2 -> 4 -> 8 ... capped for interactive flows.
    exp = wait_exponential(multiplier=1, min=2, max=LLM_RETRY_EXPONENTIAL_MAX_SECONDS)
    return exp(retry_state)


def _llm_retry(**kwargs):
    """Return a tenacity @retry decorator for LLM API calls."""
    retry_call = retry(
        retry=retry_if_exception(_is_retryable),
        wait=_wait_respecting_retry_after,
        stop=lambda state: stop_after_attempt(
            getattr(state.args[0], "retry_max_attempts", LLM_RETRY_MAX_ATTEMPTS)
            if state.args else LLM_RETRY_MAX_ATTEMPTS
        )(state),
        before_sleep=_log_retry,
        reraise=True,
        **kwargs,
    )

    def decorate(operation):
        retried = retry_call(operation)

        @wraps(retried)
        def invoke(*args, **call_kwargs):
            try:
                return retried(*args, **call_kwargs)
            except openai.APIError as exc:
                from core.llm.provider_chain import classify_llm_provider_error, report_provider_failure

                category = classify_llm_provider_error(exc)
                if (
                    category == "unsupported_model" and operation.__name__ == "extract_structured_data"
                    and args and getattr(getattr(exc.request, "url", None), "host", None) == "integrate.api.nvidia.com"
                    and getattr(args[0].client.base_url, "host", None) == "integrate.api.nvidia.com"
                ):
                    from core.llm.nvidia_monitor import note_unavailable_model

                    note_unavailable_model(args[0].extraction_model)
                report_provider_failure(exc, category)
                raise

        return invoke

    return decorate


def _unwrap_schema_spec(spec: Dict[str, Any]) -> Tuple[str, bool, Dict[str, Any]]:
    """Unwrap a schema spec to extract name, strict flag, and raw JSON schema.

    Args:
        spec: Either a wrapped spec {'name': str, 'strict': bool, 'schema': {...}}
              or a raw JSON schema dict

    Returns:
        Tuple of (name, strict, raw_schema)
    """
    if isinstance(spec, dict) and "schema" in spec and "name" in spec:
        return (
            spec.get("name", "extraction_response"),
            bool(spec.get("strict", False)),
            spec["schema"],
        )
    return "extraction_response", False, spec


def _validate_embedding_vector(vector: Any) -> List[float]:
    """Ensure embedding responses are non-empty finite numeric vectors."""
    if not isinstance(vector, list) or not vector:
        raise ValueError("Embedding API returned an empty or non-list vector")

    validated: List[float] = []
    for value in vector:
        if not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            raise ValueError("Embedding API returned a non-finite vector value")
        validated.append(float(value))

    return validated


def _structured_output_rejected(exc: BaseException) -> bool:
    """Return True when an OpenAI-compatible backend rejects JSON Schema mode."""
    message = str(exc).lower()
    return any(
        token in message
        for token in (
            "response_format",
            "json_schema",
            "structured output",
            "structured_outputs",
            "schema",
        )
    )


def _structured_json_object_validation_failed(exc: BaseException) -> bool:
    """Return True when provider-enforced JSON object mode rejects generated output."""
    message = str(exc).lower()
    return "json_validate_failed" in message or "failed to validate json" in message


def _extract_fenced_json_candidate(stripped: str) -> str:
    """Return the content inside a Markdown JSON fence, if one wraps the payload."""
    fence_start = stripped.find("```")
    if fence_start == -1:
        return stripped

    header_start = fence_start + 3
    header_end = stripped.find("\n", header_start)
    if header_end == -1:
        return stripped

    fence_label = stripped[header_start:header_end].strip().lower()
    if fence_label not in ("", "json"):
        return stripped

    fence_end = stripped.find("```", header_end + 1)
    if fence_end == -1:
        return stripped

    return stripped[header_end + 1 : fence_end].strip()


def _parse_structured_json_content(content: Any) -> Dict[str, Any]:
    """Parse a JSON object from an LLM response, tolerating common fenced forms."""
    if not isinstance(content, str):
        raise ValueError("Structured data response content is not text")

    stripped = content.strip()
    try:
        parsed = json.loads(stripped)
    except json.JSONDecodeError:
        candidate = _extract_fenced_json_candidate(stripped)
        start = candidate.find("{")
        end = candidate.rfind("}")
        if start == -1 or end == -1 or end <= start:
            raise
        parsed = json.loads(candidate[start : end + 1])

    if not isinstance(parsed, dict):
        raise ValueError("Structured data response did not contain a JSON object")
    return parsed


class OpenAIService(LLMProvider):
    """
    OpenAI LLM Service.

    Provides structured data extraction using JSON Schema mode
    and embedding generation.
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        api_secret: Optional[str] = None,
        base_url: Optional[str] = None,
        model_config: Optional[Dict[str, Any]] = None,
        extraction_headers: Optional[Dict[str, str]] = None,
        embedding_api_key: Optional[str] = None,
        embedding_api_secret: Optional[str] = None,
        embedding_base_url: Optional[str] = None,
        embedding_headers: Optional[Dict[str, str]] = None,
        timeout_seconds: Optional[int] = None,
        structured_output_mode: Optional[str] = None,
        max_output_tokens: Optional[int] = None,
        retry_max_attempts: Optional[int] = None,
        enable_thinking: Optional[bool] = None,
        requirements_system_prompt: Optional[str] = None,
    ):
        self.model_config = model_config or {}
        self.embedding_input_type_enabled = self.model_config.get("embedding_input_type_enabled", False)
        if self.embedding_input_type_enabled and (embedding_headers or embedding_api_secret):
            raise ValueError("Query/passage embedding endpoints must not receive legacy provider headers or secrets")
        self._embedding_rate_limiter = None
        # Build extraction client
        # All budgeted retries must pass through our per-attempt accounting.
        client_retries = 0 if global_llm_budget_enabled() else OPENAI_CLIENT_MAX_RETRIES
        client_kwargs = {"max_retries": client_retries}
        if timeout_seconds:
            client_kwargs["timeout"] = timeout_seconds
        if api_key:
            client_kwargs["api_key"] = api_key
        if base_url:
            client_kwargs["base_url"] = base_url

        # If custom headers provided, create httpx client with headers
        if extraction_headers:
            http_client = httpx.Client(headers=extraction_headers)
            client_kwargs["http_client"] = http_client

        self.client = OpenAI(**client_kwargs)

        # Build embedding client (separate if different endpoint or headers)
        if embedding_base_url or embedding_api_key or embedding_api_secret or embedding_headers:
            embedding_client_kwargs = {"max_retries": client_retries}
            if timeout_seconds:
                embedding_client_kwargs["timeout"] = timeout_seconds
            if self.embedding_input_type_enabled:
                embedding_client_kwargs["timeout"] = self.model_config.get("embedding_timeout_seconds", 60)
            if embedding_api_key:
                embedding_client_kwargs["api_key"] = embedding_api_key
            if embedding_base_url:
                embedding_client_kwargs["base_url"] = embedding_base_url

            # If custom headers provided for embedding, create httpx client with headers
            if embedding_headers:
                http_client = httpx.Client(headers=embedding_headers)
                embedding_client_kwargs["http_client"] = http_client

            self.embedding_client = OpenAI(**embedding_client_kwargs)
        else:
            self.embedding_client = None

        self.extraction_model = self.model_config.get("extraction_model", "qwen3:14b")
        self.embedding_model = self.model_config.get("embedding_model", "qwen3-embedding:4b")
        self.embedding_dimensions = self.model_config.get("embedding_dimensions", 1024)
        self.extraction_temperature = self.model_config.get("extraction_temperature", 0.0)
        self.structured_output_mode = structured_output_mode or "json_schema"
        self.max_output_tokens = max_output_tokens
        self.retry_max_attempts = retry_max_attempts or LLM_RETRY_MAX_ATTEMPTS
        self.enable_thinking = enable_thinking
        self.requirements_system_prompt = requirements_system_prompt
        self.last_usage: Dict[str, int] | None = None

    def _record_usage(self, response: Any) -> int | None:
        usage = getattr(response, "usage", None)
        total_tokens = getattr(usage, "total_tokens", None) if usage is not None else None
        try:
            if total_tokens is None and usage is not None:
                prompt_tokens = getattr(usage, "prompt_tokens", None)
                completion_tokens = getattr(usage, "completion_tokens", None)
                if prompt_tokens is not None or completion_tokens is not None:
                    total_tokens = int(prompt_tokens or 0) + int(completion_tokens or 0)
            parsed = int(total_tokens)
        except (TypeError, ValueError, OverflowError):
            self.last_usage = None
            return None
        if parsed <= 0:
            self.last_usage = None
            return None
        self.last_usage = {"total_tokens": parsed}
        reconcile_current_global_llm_request_usage(parsed)
        return parsed

    def estimate_budget_tokens(self, operation: str, *args: Any, **kwargs: Any) -> int:
        """Estimate the actual prompt plus the complete configured output allowance.

        Character counts are an approximation, not a tokenizer guarantee. Include
        schema guidance even in auto mode so a format fallback remains covered.
        """
        if operation in {"generate_embedding", "generate_embeddings_batch"}:
            texts = [args[0]] if operation == "generate_embedding" else args[0][:MAX_EMBEDDING_BATCH_SIZE]
            return max(math.ceil(sum(len(text) for text in texts) / 4), 1)
        cap = self.max_output_tokens
        if not isinstance(cap, int) or isinstance(cap, bool) or cap <= 0:
            raise GlobalLlmBudgetUnavailable("Structured LLM calls require a finite output token cap.")
        text = args[0]
        if operation == "extract_resume_data":
            schema_spec = RESUME_SCHEMA
            system_prompt = RESUME_EXTRACTION_SYSTEM_PROMPT
            user_message = f"Extract the structured resume data following the schema.\n\nResume:\n{text}"
        elif operation == "extract_requirements_data":
            schema_spec = EXTRACTION_SCHEMA
            system_prompt = self.requirements_system_prompt or REQUIREMENTS_EXTRACTION_SYSTEM_PROMPT
            user_message = (
                f"<JOB_DESCRIPTION>\n{text}\n</JOB_DESCRIPTION>\n\n"
                "Extract qualification requirements and the job offerings profile."
            )
        elif operation == "extract_structured_data":
            schema_spec = args[1]
            system_prompt = kwargs.get("system_prompt")
            user_message = kwargs.get("user_message")
            if system_prompt is None:
                system_prompt = DEFAULT_EXTRACTION_SYSTEM_PROMPT
            if user_message is None:
                user_message = f"Extract the data into the requested JSON format.\n\nDescription:\n{text}"
        else:
            raise ValueError(f"Unsupported budget operation: {operation}")
        _, _, schema = _unwrap_schema_spec(schema_spec)
        messages = self._messages_with_schema_guidance(
            [{"role": "system", "content": system_prompt}, {"role": "user", "content": user_message}],
            schema,
        )
        # Include framing overhead; the actual response usage is reconciled later.
        prompt_tokens = math.ceil(sum(len(message["content"]) for message in messages) / 4) + 64
        return prompt_tokens + cap

    @_llm_retry()
    def extract_structured_data(
        self,
        text: str,
        schema_spec: Dict,
        system_prompt: Optional[str] = None,
        user_message: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Extract structured data using JSON Schema mode.

        Args:
            text: Text to extract from
            schema_spec: Either a wrapped spec {'name', 'strict', 'schema'} or raw JSON schema
            system_prompt: Optional custom system prompt. If None, uses default.
            user_message: Optional custom user message. If None, uses default.
        """
        name, strict, raw_schema = _unwrap_schema_spec(schema_spec)
        runtime_schema = copy.deepcopy(raw_schema)

        if runtime_schema.get("type") != "object" or "properties" not in runtime_schema:
            raise ValueError(
                f"Not a valid JSON Schema object. Top-level keys: {list(runtime_schema.keys())}"
            )

        if system_prompt is None:
            system_prompt = DEFAULT_EXTRACTION_SYSTEM_PROMPT

        if user_message is None:
            user_message = (
                f"Extract the data into the requested JSON format.\n\nDescription:\n{text}"
            )

        messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_message},
        ]

        response_format = {
            "type": "json_schema",
            "json_schema": {
                "name": name,
                "schema": runtime_schema,
                "strict": strict,
            },
        }
        if self.structured_output_mode == "json_object":
            response_format = {"type": "json_object"}
            messages = self._messages_with_schema_guidance(messages, runtime_schema)

        try:
            response = self._create_chat_completion(messages, response_format)
        except openai.BadRequestError as exc:
            if (
                self.structured_output_mode == "json_object"
                and _structured_json_object_validation_failed(exc)
            ):
                logger.info(
                    "JSON Object response_format generated invalid JSON for provider/model %s; retrying without provider response_format.",
                    self.extraction_model,
                )
                response = self._create_chat_completion(messages, None)
            elif self.structured_output_mode != "auto" or not _structured_output_rejected(exc):
                raise
            else:
                logger.info(
                    "JSON Schema response_format rejected by provider for model %s; retrying JSON Object mode.",
                    self.extraction_model,
                )
                json_object_messages = self._messages_with_schema_guidance(messages, runtime_schema)
                try:
                    response = self._create_chat_completion(
                        json_object_messages,
                        {"type": "json_object"},
                    )
                except openai.BadRequestError as json_object_exc:
                    if not _structured_json_object_validation_failed(json_object_exc):
                        raise
                    logger.info(
                        "JSON Object response_format generated invalid JSON for provider/model %s; retrying without provider response_format.",
                        self.extraction_model,
                    )
                    response = self._create_chat_completion(json_object_messages, None)

        try:
            content = response.choices[0].message.content
            data = _parse_structured_json_content(content)
        except (json.JSONDecodeError, IndexError, AttributeError, ValueError) as exc:
            choices = getattr(response, "choices", None)
            logger.warning(
                "Invalid structured LLM output: model=%s finish_reason=%s total_tokens=%s error_type=%s json_position=%s",
                self.extraction_model,
                getattr(choices[0], "finish_reason", None) if choices else None,
                self.last_usage.get("total_tokens") if self.last_usage else None,
                type(exc).__name__,
                exc.pos if isinstance(exc, json.JSONDecodeError) else None,
            )
            raise

        return data

    def _create_chat_completion(
        self,
        messages: List[Dict[str, str]],
        response_format: Optional[Dict[str, Any]],
    ) -> Any:
        kwargs: Dict[str, Any] = {}
        if response_format is not None:
            kwargs["response_format"] = response_format
        if self.max_output_tokens is not None:
            kwargs["max_tokens"] = self.max_output_tokens
        if self.model_config.get("extraction_top_p") is not None:
            kwargs["top_p"] = self.model_config["extraction_top_p"]
        if self.enable_thinking is not None:
            kwargs["extra_body"] = {"chat_template_kwargs": {"enable_thinking": self.enable_thinking}}
        self.last_usage = None
        consume_global_llm_request()
        response = self.client.chat.completions.create(
            model=self.extraction_model,
            messages=messages,
            temperature=self.extraction_temperature,
            **kwargs,
        )
        self._record_usage(response)
        choices = getattr(response, "choices", None)
        if choices and getattr(choices[0], "finish_reason", None) == "length":
            logger.warning(
                "Truncated structured LLM output: model=%s finish_reason=length max_tokens=%s total_tokens=%s",
                self.extraction_model,
                self.max_output_tokens,
                self.last_usage.get("total_tokens") if self.last_usage else None,
            )
            raise LLMOutputTruncatedError("Provider output reached its token limit (finish_reason=length).")
        return response

    @staticmethod
    def _messages_with_schema_guidance(
        messages: List[Dict[str, str]],
        runtime_schema: Dict[str, Any],
    ) -> List[Dict[str, str]]:
        guided_messages = [dict(message) for message in messages]
        schema_text = json.dumps(runtime_schema, sort_keys=True)
        guided_messages[-1]["content"] = (
            f"{guided_messages[-1]['content']}\n\n"
            "Return a single valid JSON object matching this JSON Schema. "
            "Do not include markdown fences or prose outside the JSON object.\n"
            f"{schema_text}"
        )
        return guided_messages

    def extract_resume_data(self, text: str) -> Dict[str, Any]:
        """Extract structured data from resumes using specialized resume instructions.

        Args:
            text: Resume text to extract from

        Returns:
            Extracted resume data following the RESUME_SCHEMA
        """
        data = self.extract_structured_data(
            text,
            RESUME_SCHEMA,
            system_prompt=RESUME_EXTRACTION_SYSTEM_PROMPT,
            user_message=f"Extract the structured resume data following the schema.\n\nResume:\n{text}",
        )

        logger.debug("=" * 60)
        logger.debug(f"RESUME EXTRACTION ({self.extraction_model}):")
        logger.debug("-" * 60)
        logger.debug(
            f"Extracted profile with {len(data.get('profile', {}).get('experience', []))} experience entries"
        )
        logger.debug("=" * 60)

        return data

    def extract_requirements_data(self, text: str) -> Dict[str, Any]:
        """Extract structured qualification requirements from job descriptions.

        Args:
            text: Job description text

        Returns:
            Extracted requirements with required/preferred classifications
        """
        data = self.extract_structured_data(
            text,
            EXTRACTION_SCHEMA,
            system_prompt=self.requirements_system_prompt or REQUIREMENTS_EXTRACTION_SYSTEM_PROMPT,
            user_message=(
                f"<JOB_DESCRIPTION>\n{text}\n</JOB_DESCRIPTION>\n\n"
                "Extract qualification requirements and the job offerings profile."
            ),
        )

        return data

    @_llm_retry()
    def generate_embedding(self, text: str) -> List[float]:
        """Generate embedding vector for text."""
        client = self.embedding_client if self.embedding_client else self.client
        self.last_usage = None
        self._wait_for_embedding_slot()
        consume_global_llm_request()
        response = client.embeddings.create(**self._embedding_request_kwargs(text, "passage"))
        self._record_usage(response)
        return self._validate_embedding_response(response, 1)[0]

    def generate_embeddings_batch(self, texts: List[str], *, input_type: str = "passage") -> List[List[float]]:
        """Generate embeddings for multiple texts in a single API call.

        Sends texts in chunks of up to 32 to stay within API limits.
        Returns embeddings in the same order as the input texts.
        """
        if not texts:
            return []

        client = self.embedding_client if self.embedding_client else self.client
        results: List[List[float]] = []
        total_tokens = 0
        usage_available = True

        for i in range(0, len(texts), MAX_EMBEDDING_BATCH_SIZE):
            chunk = texts[i : i + MAX_EMBEDDING_BATCH_SIZE]

            @_llm_retry()
            def _call(chunk=chunk):
                self.last_usage = None
                self._wait_for_embedding_slot()
                consume_global_llm_request(
                    estimated_tokens=self.estimate_budget_tokens("generate_embeddings_batch", chunk)
                )
                return client.embeddings.create(**self._embedding_request_kwargs(chunk, input_type))

            response = _call()
            chunk_tokens = self._record_usage(response)
            results.extend(self._validate_embedding_response(response, len(chunk)))
            if chunk_tokens is None:
                usage_available = False
            else:
                total_tokens += max(int(chunk_tokens), 0)

        self.last_usage = {"total_tokens": total_tokens} if usage_available else None

        return results

    def generate_query_embedding(self, text: str) -> List[float]:
        if not self.embedding_input_type_enabled:
            return self.generate_embedding(text)
        return self.generate_embeddings_batch([text], input_type="query")[0]

    def generate_query_embeddings_batch(self, texts: List[str]) -> List[List[float]]:
        return self.generate_embeddings_batch(texts, input_type="query")

    def _embedding_request_kwargs(self, inputs: Any, input_type: str) -> Dict[str, Any]:
        if input_type not in {"query", "passage"}:
            raise ValueError("Embedding input_type must be query or passage")
        kwargs = {"input": inputs, "model": self.embedding_model, "dimensions": self.embedding_dimensions}
        if self.embedding_input_type_enabled:
            kwargs.update(encoding_format="float", extra_body={"input_type": input_type, "truncate": "NONE"})
        return kwargs

    def _wait_for_embedding_slot(self) -> None:
        if not self.embedding_input_type_enabled:
            return
        if self._embedding_rate_limiter is None:
            from core.llm.provider_rate_limiter import ProviderRateLimiter
            from core.redis_streams import get_redis_client

            self._embedding_rate_limiter = ProviderRateLimiter(client_factory=get_redis_client)
        # Extraction and embedding use one NVIDIA account and share its rate bucket.
        self._embedding_rate_limiter.wait_for_slot(
            provider_name="nvidia-extraction",
            requests_per_minute=self.model_config.get("embedding_requests_per_minute", 10),
            max_wait_seconds=65,
        )

    def _validate_embedding_response(self, response: Any, count: int) -> List[List[float]]:
        if len(response.data) != count:
            raise ValueError("Embedding API returned an unexpected vector count")
        if self.embedding_input_type_enabled:
            indices = [item.index for item in response.data]
            if any(type(index) is not int for index in indices) or set(indices) != set(range(count)):
                raise ValueError("Embedding API returned missing or duplicate indices")
            items = sorted(response.data, key=lambda item: item.index)
        else:
            items = response.data
        vectors = [_validate_embedding_vector(item.embedding) for item in items]
        if self.embedding_input_type_enabled:
            for vector in vectors:
                if len(vector) != self.embedding_dimensions or not any(vector):
                    raise ValueError("Embedding API returned an invalid dimension or zero vector")
        return vectors

    def unload_model(self, model_name: str):
        """Unload model from Ollama (no-op for pure OpenAI)."""
        if (
            "localhost" in str(self.client.base_url)
            or "127.0.0.1" in str(self.client.base_url)
            or "host.docker.internal" in str(self.client.base_url)
        ):
            try:
                base = str(self.client.base_url).rstrip("/").replace("/v1", "")
                url = f"{base}/api/generate"
                payload = {"model": model_name, "keep_alive": 0}
                logger.info(f"Unloading model: {model_name} via {url}")
                response = requests.post(url, json=payload, timeout=10)
                response.raise_for_status()
            except Exception as e:
                logger.warning(f"Failed to unload model {model_name}: {e}")
