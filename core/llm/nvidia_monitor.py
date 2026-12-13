"""Optional installation-wide catalog check during the regular evaluation sweep."""

import hashlib
import json
import logging
import os

from redis import Redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from core.config_loader import load_config
from core.llm.nvidia_catalog import CatalogReport, discover_nvidia_models
from core.operational_alerts import report_incident

logger = logging.getLogger(__name__)
_CHECK_KEY = "jobscout:ops:nvidia:catalog:check"
_LAST_KEY = "jobscout:ops:nvidia:catalog:last"


def _outage_key(model: str) -> str:
    return "jobscout:nvidia:unavailable:" + hashlib.sha256(model.encode()).hexdigest()


def _outage_client(url: str) -> Redis:
    return Redis.from_url(
        url, socket_connect_timeout=0.5, socket_timeout=1, retry=Retry(NoBackoff(), 0),
    )


def note_unavailable_model(model: str) -> None:
    """Keep a short signal even when the public catalog lags a retirement."""
    try:
        with _outage_client(load_config().orchestrator.redis_url) as redis:
            redis.set(_outage_key(model), "1", ex=900)
    except Exception:
        logger.debug("Could not record model availability.")


def apply_outage_signals(report: CatalogReport, redis_url: str) -> CatalogReport:
    """Keep recent failures visible and avoid suggesting another failed model."""
    models = {row.model for row in report.models}
    models.update(option.model for row in report.models for option in row.candidates)
    if not models:
        return report
    try:
        with _outage_client(redis_url) as redis:
            values = redis.mget([_outage_key(model) for model in models])
        unavailable = {model for model, value in zip(models, values, strict=True) if value}
    except Exception:
        return report
    for row in report.models:
        row.recently_unavailable = row.model in unavailable
        row.candidates = [option for option in row.candidates if option.model not in unavailable]
    return report


def _notify_changes(redis: Redis, report: CatalogReport) -> None:
    if report.status != "current":
        return
    findings = []
    for entry in report.models:
        if not entry.enabled:
            continue
        newer = sorted(option.model for option in entry.candidates if option.reason == "higher_version")
        if entry.listed is False or newer:
            findings.append((entry.task, entry.model, entry.listed, newer))
    if not findings:
        redis.delete(_LAST_KEY)
        return
    digest = hashlib.sha256(json.dumps(sorted(findings)).encode()).hexdigest()
    if redis.get(_LAST_KEY) == digest:
        return
    if report_incident("llm", "catalog_update", provider="nvidia"):
        redis.set(_LAST_KEY, digest)


def monitor_nvidia_catalog() -> None:
    """Avoid doing network work on every sweep or interrupting queue recovery."""
    if os.getenv("JOBSCOUT_NVIDIA_CATALOG_MONITOR_ENABLED", "").strip().lower() not in {"1", "true", "yes", "on"}:
        return
    try:
        config = load_config()
        with Redis.from_url(
            config.orchestrator.redis_url, decode_responses=True,
            socket_connect_timeout=1, socket_timeout=2,
        ) as redis:
            if redis.set(_CHECK_KEY, "1", nx=True, ex=6 * 3600):
                _notify_changes(redis, discover_nvidia_models(config))
    except Exception:
        logger.warning("NVIDIA catalog check unavailable. Evaluation recovery is unaffected.")
