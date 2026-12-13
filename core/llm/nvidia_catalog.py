"""Read-only recommendations from NVIDIA's public catalog. Never change routing."""

from __future__ import annotations

import json
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal

import requests
from pydantic import BaseModel

from core.config_loader import AppConfig, NVIDIA_OPENAI_COMPATIBLE_BASE_URL
from core.http_retry import parse_retry_after

CATALOG_URL = NVIDIA_OPENAI_COMPATIBLE_BASE_URL + "/models"
_MAX_BYTES = 1024 * 1024
_MODEL_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}/[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}")
# /models includes embeddings, guardrails, vision classifiers and rerankers.
# Only suggest known generative families, with numeric versions and a tier.
_SERIES = re.compile(
    r"(?P<family>nvidia/nemotron|mistralai/mistral|meta/llama|qwen/qwen|"
    r"google/gemma|deepseek-ai/deepseek|moonshotai/kimi|z-ai/glm)"
    r"-?(?P<tier_before>large-|medium-|small-|k|v|r)?"
    # Date-coded releases such as Mistral Medium 2505 aren't major versions.
    r"(?P<version>\d{1,2}(?:\.\d{1,2}){0,3})(?:-(?P<variant>[a-z0-9.-]+))?"
)
_SPECIALIZED = re.compile(
    r"embed|guard|rerank|safety|reward|retriev|moderation|classifier|detector|"
    r"translate|audio|speech|vision-only|preview|deprecated|(?:^|-)base(?:-|$)"
)


class ModelOption(BaseModel):
    model: str
    reason: Literal["higher_version", "same_family", "alternative"]


class ModelAdvice(BaseModel):
    task: Literal["review", "extraction", "resume"]
    model: str
    enabled: bool
    listed: bool | None
    recently_unavailable: bool = False
    candidates: list[ModelOption]


class CatalogReport(BaseModel):
    status: Literal["current", "stale", "unavailable"]
    checked_at: datetime | None
    models: list[ModelAdvice]


@dataclass(frozen=True)
class _Snapshot:
    ids: frozenset[str]
    checked_at: datetime
    fetched: float


class _Throttled(Exception):
    def __init__(self, delay: float) -> None:
        self.delay = delay


def _fetch_catalog() -> frozenset[str]:
    # No API key, .netrc, configured provider URL or private input is needed.
    with requests.Session() as session:
        session.trust_env = False
        with session.get(CATALOG_URL, stream=True, allow_redirects=False, timeout=(2, 4)) as response:
            if response.status_code in (429, 503):
                raise _Throttled(parse_retry_after(response.headers.get("Retry-After")) or 300)
            if response.status_code != 200:
                raise ValueError("Catalog unavailable")
            body = bytearray()
            for chunk in response.iter_content(65536):
                body.extend(chunk)
                if len(body) > _MAX_BYTES:
                    raise ValueError("Catalog too large")
    payload = json.loads(body)
    rows = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(rows, list) or not rows or payload.get("has_more"):
        raise ValueError("Incomplete catalog")
    ids = set()
    for row in rows:
        model = row.get("id") if isinstance(row, dict) else None
        if not isinstance(model, str) or not _MODEL_ID.fullmatch(model):
            raise ValueError("Invalid model identifier")
        ids.add(model)
    return frozenset(ids)


class NvidiaCatalog:
    """Coalesce dashboard reads, including negative caching during outages."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._snapshot: _Snapshot | None = None
        self._refresh_after = 0.0
        self._failed = False

    def read(self) -> tuple[_Snapshot | None, bool]:
        with self._lock:
            now = time.monotonic()
            if now >= self._refresh_after:
                try:
                    ids = _fetch_catalog()
                except (_Throttled, requests.RequestException, ValueError, RecursionError) as exc:
                    delay = exc.delay if isinstance(exc, _Throttled) else 300
                    self._refresh_after = time.monotonic() + max(delay, 300)
                    self._failed = True
                else:
                    self._snapshot = _Snapshot(ids, datetime.now(timezone.utc), now)
                    self._refresh_after = now + 3600
                    self._failed = False
            if self._snapshot is None or now - self._snapshot.fetched >= 86400:
                return None, True
            return self._snapshot, self._failed


_catalog = NvidiaCatalog()


def _series(model: str) -> tuple[str, str, tuple[int, ...]] | None:
    match = _SERIES.fullmatch(model.lower())
    if not match or _SPECIALIZED.search(model.lower()):
        return None
    family = match["family"]
    variant = (match["variant"] or "").split("-")[0]
    tier = (match["tier_before"] or variant).rstrip("-")
    if family == "nvidia/nemotron" and tier not in {"nano", "super", "ultra", "bolt", "lightning"}:
        return None
    version = tuple(int(n) for n in match["version"].split("."))
    return family, tier, version + (0,) * (4 - len(version))


def alternatives(model: str, ids: frozenset[str]) -> list[ModelOption]:
    """Rank by series and version. Catalog membership alone cannot prove compatibility."""
    current = _series(model)
    ranked = []
    for other in ids:
        series = _series(other)
        if other.casefold() == model.casefold() or series is None:
            continue
        family, tier, version = series
        if current and (family, tier) == current[:2] and version > current[2]:
            priority, reason = 0, "higher_version"
        elif current and family == current[0]:
            priority, reason = 1, "same_family"
        elif family == "nvidia/nemotron":
            priority, reason = 2, "alternative"
        else:
            continue
        ranked.append((priority, tuple(-n for n in version), other, reason))
    return [ModelOption(model=name, reason=reason) for _, _, name, reason in sorted(ranked)[:3]]


def discover_nvidia_models(config: AppConfig, *, catalog: NvidiaCatalog = _catalog) -> CatalogReport:
    targets = []
    if config.matching:
        judge = config.matching.llm_judge
        for entry in judge.runtime.providers or [judge.runtime]:
            if entry.model and (
                entry.provider == "nvidia" or (entry.base_url or "").rstrip("/") == NVIDIA_OPENAI_COMPATIBLE_BASE_URL
            ):
                targets.append(("review", entry.model, judge.enabled))
        resume = config.matching.resume_generation
        if resume.runtime.provider == "nvidia" and resume.runtime.model:
            targets.append(("resume", resume.runtime.model, resume.enabled))
    if config.etl and config.etl.llm:
        routing = config.etl.llm.job_routing
        for model in [routing.nvidia_model, *routing.nvidia_fallback_models]:
            targets.append(("extraction", model, routing.enabled))
    snapshot, failed = catalog.read()
    return CatalogReport(
        status="unavailable" if not snapshot else "stale" if failed else "current",
        checked_at=snapshot.checked_at if snapshot else None,
        models=[
            ModelAdvice(
                task=task, model=model, enabled=enabled,
                listed=model in snapshot.ids if snapshot and not failed else None,
                candidates=alternatives(model, snapshot.ids) if snapshot else [],
            )
            for task, model, enabled in dict.fromkeys(targets)
            if _MODEL_ID.fullmatch(model)
        ],
    )
