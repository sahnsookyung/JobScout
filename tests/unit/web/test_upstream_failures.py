"""Errors should remain actionable without exposing upstream response bodies."""

from collections.abc import Iterator
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest
import requests
from fastapi import FastAPI
from fastapi.testclient import TestClient

from core.config_loader import ScraperConfig
from core.llm_evaluation import LlmJudgeCooldownError, LlmJudgeUnavailableError
from etl import external_seed_fetcher as seed
from tests.unit.etl.test_external_seed_fetcher import _config
from web.backend.dependencies import get_current_user, get_db
from web.backend.routers import matches, pipeline


@pytest.fixture
def client() -> Iterator[TestClient]:
    app = FastAPI()
    app.include_router(pipeline.router)
    app.include_router(matches.router)
    app.dependency_overrides[get_current_user] = lambda: SimpleNamespace(id=uuid4(), is_platform_admin=True)
    app.dependency_overrides[get_db] = lambda: Mock()
    with TestClient(app) as test_client:
        yield test_client


@pytest.mark.parametrize("status,expected,retryable", [
    (429, 429, True), (503, 502, True), (401, 502, False), (307, 502, False), (410, 502, False),
])
def test_source_http_failure_contract(
    client: TestClient, status: int, expected: int, retryable: bool,
) -> None:
    response = Mock(status_code=status, headers={"Retry-After": "12.4"}, text="private upstream diagnostic")
    with (
        patch.object(seed, "get_external_seed_fetcher_config", return_value=_config()),
        patch.object(seed, "_redis_or_error", return_value=None),
        patch.object(seed.requests, "post", return_value=response) as post,
        patch.object(seed, "report_incident") as alert,
    ):
        result = client.post("/api/pipeline/source-fetch", json={"source": "tokyodev"})
    assert result.status_code == expected
    assert result.json()["code"] == "external_seed_worker_error"
    assert result.json()["retryable"] is retryable
    assert result.json()["failure_class"] == f"worker_http_{status}"
    assert "private upstream diagnostic" not in result.text
    assert post.call_args.kwargs["allow_redirects"] is False
    response.close.assert_called_once()
    alert.assert_called_once()
    if retryable:
        assert result.headers["Retry-After"] == "13"
        assert result.json()["retry_after_seconds"] == 13
    else:
        assert "retry-after" not in result.headers


def test_catalog_lists_each_independently_scheduled_site(client: TestClient) -> None:
    config = SimpleNamespace(jobspy=None, scrapers=[ScraperConfig(site_type=["indeed", "linkedin", "indeed"])])
    with patch.object(pipeline, "get_config", return_value=config):
        result = client.get("/api/pipeline/sources")
    assert result.status_code == 200
    assert result.json()["total_count"] == 2
    assert [item["site_type"] for item in result.json()["sources"]] == ["indeed", "linkedin"]


def test_stream_timeout_is_sanitized_and_closed(client: TestClient) -> None:
    response = Mock(status_code=200)
    response.iter_content.side_effect = requests.Timeout("sensitive provider URL")
    with (
        patch.object(seed, "get_external_seed_fetcher_config", return_value=_config()),
        patch.object(seed, "_redis_or_error", return_value=None),
        patch.object(seed.requests, "post", return_value=response),
        patch.object(seed, "report_incident"),
    ):
        result = client.post("/api/pipeline/source-fetch", json={"source": "tokyodev"})
    assert result.status_code == 504
    assert result.json()["retryable"] is True
    assert "sensitive" not in result.text
    response.close.assert_called_once()


def test_review_cooldown_and_configuration_have_distinct_recovery(client: TestClient) -> None:
    path = f"/api/matches/{uuid4()}/llm-evaluations"
    with patch.object(matches, "MatchLlmEvaluationService") as service:
        service.return_value.retry_evaluation.side_effect = LlmJudgeCooldownError(47)
        blocked = client.post(f"{path}/{uuid4()}/retry")
        assert blocked.status_code == 429
        assert blocked.headers["Retry-After"] == "47"
        assert blocked.json()["retry_after_seconds"] == 47
        assert blocked.json()["code"] == "llm.provider_cooldown"
        service.return_value.start_for_match.side_effect = LlmJudgeUnavailableError("credential text")
        unavailable = client.post(path, json={})
        assert unavailable.status_code == 503
        assert unavailable.json()["retryable"] is False
        assert "credential text" not in unavailable.text


def test_openapi_documents_retry_fields(client: TestClient) -> None:
    schema = client.get("/openapi.json").json()
    for path, response_model in (
        ("/api/matches/{match_id}/llm-evaluations", "OperationError"),
        ("/api/pipeline/source-fetch", "SourceFetchResponse"),
    ):
        error = schema["paths"][path]["post"]["responses"]["429"]
        assert error["content"]["application/json"]["schema"]["$ref"].endswith(response_model)
        properties = schema["components"]["schemas"][response_model]["properties"]
        assert {"code", "message", "retryable", "retry_after_seconds"} <= set(properties)
