"""Catalog metadata may suggest candidates. It cannot establish availability or change routing."""

import json
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import pytest
import requests
from fastapi import FastAPI
from fastapi.testclient import TestClient

from core.config_loader import load_config
from core.llm import nvidia_catalog as catalog, nvidia_monitor as monitor
from web.backend.dependencies import get_current_user
from web.backend.routers import pipeline_runs

_OLD = "nvidia/nemotron-3-super-120b-a12b"
_NEW = "nvidia/nemotron-3.5-super-vl-120b-a12b"


def test_recommendations_compare_versions_within_a_series_and_exclude_other_tasks() -> None:
    newer = "nvidia/nemotron-3.10-super-120b"
    other = "nvidia/nemotron-3.5-bolt-e4b"
    options = catalog.alternatives(_OLD, frozenset({
        _OLD, _NEW, newer, other, "nvidia/nemotron-4-super-embed",
        "nvidia/nemotron-4-guard", "nvidia/nemotron-5-super-preview",
        "nvidia/nemotron-3.5-content-safety", "nvidia/nemotron-5-super-reranker",
    }))
    assert [(item.model, item.reason) for item in options] == [
        (newer, "higher_version"), (_NEW, "higher_version"), (other, "same_family")
    ]
    # Model size and tier changes alone are not evidence of a successor.
    assert catalog.alternatives("mistralai/mistral-medium-3.5-128b",
                                frozenset({"mistralai/mistral-large-4-1t-a52b"}))[0].reason == "same_family"


def test_read_uses_public_host_without_credentials_or_redirects() -> None:
    with patch.object(requests, "Session") as session_factory:
        session = session_factory.return_value.__enter__.return_value
        response = session.get.return_value.__enter__.return_value
        response.status_code = 200
        response.iter_content.return_value = [json.dumps({"data": [{"id": _NEW}]}).encode()]
        assert catalog._fetch_catalog() == {_NEW}
        assert session.trust_env is False
        session.get.assert_called_once_with(
            "https://integrate.api.nvidia.com/v1/models", stream=True, allow_redirects=False, timeout=(2, 4),
        )


@pytest.mark.parametrize("payload", [
    b"{}", b"not json", b"x" * (1024 * 1024 + 1), b'{"data":[]}',
    b'{"data":[{"id":"test/one"}],"has_more":true}', b'{"data":[{"id":"x/bad;echo"}]}',
])
def test_bad_catalog_does_not_invent_retirements(payload: bytes) -> None:
    with patch.object(requests, "Session") as session_factory:
        response = session_factory.return_value.__enter__.return_value.get.return_value.__enter__.return_value
        response.status_code = 200
        response.iter_content.return_value = [payload]
        report = catalog.discover_nvidia_models(load_config(), catalog=catalog.NvidiaCatalog())
    assert report.status == "unavailable"
    assert report.models and all(row.listed is None and not row.candidates for row in report.models)


def test_reads_coalesce_throttling_and_stale_expiry(monkeypatch: pytest.MonkeyPatch) -> None:
    cache = catalog.NvidiaCatalog()
    clock = Mock(return_value=100)
    monkeypatch.setattr(catalog, "time", SimpleNamespace(monotonic=clock))
    fetch = Mock(side_effect=[frozenset({_NEW}), catalog._Throttled(900), requests.Timeout()])
    monkeypatch.setattr(catalog, "_fetch_catalog", fetch)
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert all(row[0].ids == {_NEW} for row in pool.map(lambda _: cache.read(), range(16)))
    assert fetch.call_count == 1
    clock.return_value = 3701
    report = catalog.discover_nvidia_models(load_config(), catalog=cache)
    assert report.status == "stale" and all(row.listed is None for row in report.models)
    clock.return_value = 4500
    assert cache.read()[1] and fetch.call_count == 2
    clock.return_value = 87000
    assert cache.read() == (None, True)


def test_alternatives_require_platform_authority_and_do_not_leak_config(monkeypatch: pytest.MonkeyPatch) -> None:
    app = FastAPI()
    app.include_router(pipeline_runs.router)
    actor = SimpleNamespace(is_platform_admin=False)
    app.dependency_overrides[get_current_user] = lambda: actor
    monkeypatch.setenv("AUTH_MODE", "cloud")
    monkeypatch.setenv("NVIDIA_API_KEY", "private-key")
    monkeypatch.setenv("NVIDIA_EXTRACTION_MODEL", _OLD)
    monkeypatch.setenv("NVIDIA_EXTRACTION_FALLBACK_MODELS", _NEW)
    config = load_config()
    monkeypatch.setattr(pipeline_runs, "load_config", lambda: config)
    path = "/api/pipeline-runs/llm-evaluations/providers/alternatives"
    with (
        patch.object(catalog, "_fetch_catalog", return_value=frozenset({_NEW})) as get,
        patch.object(monitor, "_outage_client", side_effect=ConnectionError),
    ):
        cache = catalog.NvidiaCatalog()
        monkeypatch.setattr(pipeline_runs, "discover_nvidia_models",
                            lambda cfg: catalog.discover_nvidia_models(cfg, catalog=cache))
        with TestClient(app) as client:
            assert client.get(path).status_code == 403
            get.assert_not_called()
            actor.is_platform_admin = True
            response = client.get(path)
    assert response.status_code == 200 and "private-key" not in response.text
    extractions = [row for row in response.json()["models"] if row["task"] == "extraction"]
    assert [row["listed"] for row in extractions] == [False, True]
    assert extractions[0]["candidates"] == [{"model": _NEW, "reason": "higher_version"}]
    assert config.etl.llm.job_routing.nvidia_model == _OLD


def test_only_changed_active_findings_trigger_a_bounded_alert() -> None:
    entry = catalog.ModelAdvice(
        task="extraction", model=_OLD, enabled=False, listed=True,
        candidates=catalog.alternatives(_OLD, frozenset({_NEW})),
    )
    report = catalog.CatalogReport(status="current", checked_at=None, models=[entry])
    redis = Mock()
    with patch.object(monitor, "report_incident", return_value=True) as alert:
        monitor._notify_changes(redis, report)
        entry.enabled = True
        report.status = "stale"
        monitor._notify_changes(redis, report)
        alert.assert_not_called()
        report.status = "current"
        monitor._notify_changes(redis, report)
        redis.get.return_value = redis.set.call_args.args[1]
        monitor._notify_changes(redis, report)
        alert.assert_called_once_with("llm", "catalog_update", provider="nvidia")
        entry.listed = False
        monitor._notify_changes(redis, report)
        assert alert.call_count == 2


def test_optional_monitor_skips_repeated_sweeps_and_contains_outages(monkeypatch: pytest.MonkeyPatch) -> None:
    redis = MagicMock()
    redis.set.side_effect = [True, False]
    with (
        patch.object(monitor.Redis, "from_url") as client,
        patch.object(monitor, "discover_nvidia_models", side_effect=requests.Timeout) as fetch,
    ):
        client.return_value.__enter__.return_value = redis
        monkeypatch.delenv("JOBSCOUT_NVIDIA_CATALOG_MONITOR_ENABLED", raising=False)
        monitor.monitor_nvidia_catalog()
        client.assert_not_called()
        monkeypatch.setenv("JOBSCOUT_NVIDIA_CATALOG_MONITOR_ENABLED", "true")
        monitor.monitor_nvidia_catalog()
        monitor.monitor_nvidia_catalog()
        fetch.assert_called_once()
        redis.set.assert_called_with(monitor._CHECK_KEY, "1", nx=True, ex=21600)


def test_legacy_official_endpoint_and_untrusted_model_names() -> None:
    config = load_config()
    config.matching.llm_judge.runtime.providers = []
    config.matching.llm_judge.runtime.base_url = catalog.NVIDIA_OPENAI_COMPATIBLE_BASE_URL
    config.matching.llm_judge.runtime.model = _OLD
    config.etl.llm.job_routing.nvidia_model = "private-key\nsecret"
    with patch.object(catalog, "_fetch_catalog", return_value=frozenset({_NEW})):
        report = catalog.discover_nvidia_models(config, catalog=catalog.NvidiaCatalog())
    assert any(row.task == "review" and row.model == _OLD for row in report.models)
    assert "private-key" not in report.model_dump_json()
    assert not catalog.alternatives("mistralai/mistral-medium-3.5-128b",
                                    frozenset({"mistralai/mistral-medium-2505"}))


def test_explicit_model_failure_overrides_listing_and_filters_suggestions() -> None:
    import httpx
    import openai

    from core.llm.openai_service import OpenAIService

    client = MagicMock()
    redis = client.return_value.__enter__.return_value
    signal = {}
    redis.set.side_effect = lambda key, value, ex: signal.update({key: value})
    redis.mget.side_effect = lambda keys: [signal.get(key) for key in keys]
    service = OpenAIService(
        api_key="test-key", base_url=catalog.NVIDIA_OPENAI_COMPATIBLE_BASE_URL,
        model_config={"extraction_model": _NEW},
    )
    request = httpx.Request("POST", catalog.NVIDIA_OPENAI_COMPATIBLE_BASE_URL + "/chat/completions")
    error = openai.APIStatusError("model has been retired", response=httpx.Response(410, request=request), body={})
    cfg = load_config()
    cfg.etl.llm.job_routing.nvidia_model = _OLD
    cfg.etl.llm.job_routing.nvidia_fallback_models = [_NEW]
    try:
        with (
            patch.object(monitor, "_outage_client", client),
            patch.object(catalog, "_fetch_catalog", return_value=frozenset({_OLD, _NEW})),
            patch.object(service.client.chat.completions, "create", side_effect=error),
            patch("core.operational_alerts.report_incident"),
        ):
            with pytest.raises(openai.APIStatusError):
                service.extract_structured_data("synthetic", {"type": "object", "properties": {}})
            redis.set.assert_called_once_with(monitor._outage_key(_NEW), "1", ex=900)
            report = catalog.discover_nvidia_models(cfg, catalog=catalog.NvidiaCatalog())
            monitor.apply_outage_signals(report, "redis://unused")
    finally:
        service.client.close()
    rows = [row for row in report.models if row.task == "extraction"]
    assert rows[1].recently_unavailable and rows[1].listed
    assert not any(option.model == _NEW for row in rows for option in row.candidates)
    assert _NEW not in str(signal)
