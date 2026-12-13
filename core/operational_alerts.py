"""Opt-in operator incidents. Never enqueue a webhook or a provider response."""

from __future__ import annotations

import logging
import math
import os
import re

import requests
from redis import Redis
from redis.backoff import NoBackoff
from redis.retry import Retry as RedisRetry
from rq import Queue, Retry, get_current_job

from core.http_retry import parse_retry_after

logger = logging.getLogger(__name__)

_COOLDOWN_SECONDS = 900
_WEBHOOK = re.compile(r"https://discord\.com/api/(?:v\d+/)?webhooks/\d+/[A-Za-z0-9._-]+")
_PROVIDERS = {"nvidia", "openai", "openai_compatible", "ollama", "gemini", "anthropic",
              "groq", "cerebras", "jobspy", "tokyodev", "japandev", "redis", "other"}
_GUIDANCE = {
    "unsupported_model": "The model is unavailable. Check alternatives in Job Management and test a replacement.",
    "catalog_update": "A configured model is unlisted or a higher version is available. Review NVIDIA alternatives in Job Management.",
    "delivery_test": "Staging notification test. No action is required.",
    "endpoint_not_found": "The provider route was not found. Verify the API base URL and version.",
    "invalid_auth": "The provider rejected access. Check credentials and permissions.",
    "provider_quota": "The provider quota is exhausted. Check billing and the reset window.",
    "rate_limit": "The upstream service is throttling requests. Reduce concurrency and respect its cooldown.",
    "timeout": "The upstream service timed out. Check latency and worker capacity.",
    "connection_error": "The provider could not be reached. Check service health and network access.",
    "server_error": "The provider returned a server error. Check its status and configured fallback.",
    "unavailable": "The upstream service is unavailable. Check its health and deployment.",
    "invalid_request": "The scraper rejected a request. Verify the configured source options.",
    "invalid_response": "The scraper response changed. Check its schema and parser before importing.",
    "task_not_found": "The scrape task expired or disappeared. Check job retention and worker restarts.",
    "scrape_failed": "A scrape failed. Check source health and the last successful import.",
    "ingest_failed": "A job import failed. Check database health before rerunning the source.",
    "queue_unavailable": "Work could not be queued. Check Redis and worker readiness.",
}
_ALIASES = {"unauthorized": "invalid_auth", "rate_limited": "rate_limit"}


def _enabled() -> bool:
    return os.getenv("JOBSCOUT_OPS_ALERTS_ENABLED", "").strip().lower() in {"1", "true", "yes", "on"}


def _seconds(value: object) -> int | None:
    try:
        seconds = math.ceil(float(value))
    except (TypeError, ValueError, OverflowError):
        return None
    return seconds if 0 < seconds <= 86400 else None


def report_incident(
    component: str,
    category: str,
    *,
    provider: str | None = None,
    retry_after_seconds: float | None = None,
) -> bool:
    """Send a bounded, installation-wide event to the existing notification queue."""
    if not _enabled() or component not in {"llm", "scraper"}:
        return False
    category = _ALIASES.get(category, category)
    if category not in _GUIDANCE:
        return False
    source = str(provider or "").lower()
    source = source if source in _PROVIDERS else "other"
    key = f"jobscout:ops:{component}:{source}:{category}"
    try:
        # RQ needs a binary client. A Redis outage must not block the original job
        # on the default connect timeout or an additional set of transport retries.
        with Redis.from_url(
            os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            socket_connect_timeout=0.5, socket_timeout=1, retry=RedisRetry(NoBackoff(), 0),
        ) as redis:
            # If enqueue fails, another worker may retry after the short lease.
            if not redis.set(key, "1", nx=True, ex=30):
                return False
            Queue("notifications", connection=redis).enqueue(
                deliver_incident, component, category, source, _seconds(retry_after_seconds),
                ttl=_COOLDOWN_SECONDS, job_timeout=20, result_ttl=0, failure_ttl=3600,
            )
            redis.expire(key, _COOLDOWN_SECONDS)
            return True
    except Exception:
        # Redis and RQ errors may include connection strings.
        logger.warning("Unable to queue operator alert (%s, %s)", component, category)
        return False


def _discord_retry(wait: int) -> Retry:
    # RQ reapplies the job TTL when scheduling. Keep the queued alert alive
    # through a long Retry-After plus its normal delivery window.
    if job := get_current_job():
        # RQ truncates the scheduled timestamp to a whole second.
        wait += 1
        job.ttl = wait + _COOLDOWN_SECONDS
    return Retry(max=2, interval=wait)


def deliver_incident(
    component: str, category: str, source: str, delay: int | None,
) -> Retry | None:
    """RQ entry point. Only the worker needs the dedicated Discord secret."""
    from notification.runtime_config import get_notification_runtime_config

    if not _enabled() or get_notification_runtime_config().dry_run:
        return None
    if component not in {"llm", "scraper"} or category not in _GUIDANCE or source not in _PROVIDERS:
        raise ValueError("Unknown operator incident")
    url = os.getenv("JOBSCOUT_OPS_DISCORD_WEBHOOK_URL", "").strip()
    if not _WEBHOOK.fullmatch(url):
        raise ValueError("A dedicated Discord operator webhook is required")
    content = f"**JobScout · {component.upper()} · {source} · {category}**\n{_GUIDANCE[category]}"
    if seconds := _seconds(delay):
        content += f"\nSuggested wait: {seconds} seconds."
    try:
        response = requests.post(
            url, json={"content": content, "allowed_mentions": {"parse": []}},
            timeout=(3, 6), allow_redirects=False,
        )
    except requests.RequestException:
        # Do not put token-bearing HTTP exceptions in RQ's failed-job registry.
        return _discord_retry(60)
    if response.status_code == 429:
        try:
            body = response.json()
        except ValueError:
            body = None
        wait = _seconds(body.get("retry_after")) if isinstance(body, dict) else None
        wait = wait or _seconds(parse_retry_after(response.headers.get("X-RateLimit-Reset-After")))
        wait = wait or _seconds(parse_retry_after(response.headers.get("Retry-After"))) or 60
        return _discord_retry(wait)
    if response.status_code >= 500:
        wait = _seconds(parse_retry_after(response.headers.get("Retry-After")))
        return _discord_retry(max(60, wait or 0))
    if not 200 <= response.status_code < 300:
        raise RuntimeError(f"Discord refused the operator alert (HTTP {response.status_code})")
    return None


def operator_delivery_probe() -> str:
    """Run on a staging worker. The producer receives only a bounded outcome."""
    from notification.runtime_config import get_notification_runtime_config

    if os.getenv("JOBSCOUT_ENV") != "staging" or not _enabled() or get_notification_runtime_config().dry_run:
        return "disabled"
    try:
        retry = deliver_incident("llm", "delivery_test", "other", None)
    except ValueError:
        return "unconfigured"
    except RuntimeError:
        return "refused"
    # Don't reschedule a staging test. One explicit request gets one attempt.
    return "retry_later" if retry else "accepted"
