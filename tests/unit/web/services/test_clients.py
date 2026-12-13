#!/usr/bin/env python3
"""
Tests for Service Clients
Covers: web/backend/services/clients.py
"""

import os
from unittest.mock import Mock, patch

import httpx
import pytest

from web.backend.services import clients as clients_module
from web.backend.services.clients import (
    ServiceClient,
    ExtractionClient,
    EmbeddingsClient,
    ScorerMatcherClient,
    OrchestratorClient,
    _validate_url,
    get_extraction_client,
    get_embeddings_client,
    get_scorer_matcher_client,
    get_orchestrator_client,
    HEALTH_ENDPOINT,
    resolve_service_url,
)


class TestValidateUrl:
    """Test _validate_url function."""

    def test_valid_http_url(self, caplog):
        """Test validation of valid HTTP URL."""
        url = "http://localhost:8080"
        result = _validate_url(url, "TEST_URL")

        assert result == url
        assert "not configured" not in caplog.text

    def test_valid_https_url(self, caplog):
        """Test validation of valid HTTPS URL."""
        url = "https://api.example.com"
        result = _validate_url(url, "TEST_URL")

        assert result == url

    def test_empty_url_logs_warning(self, caplog):
        """Test that empty URL logs warning but returns empty string."""
        result = _validate_url("", "TEST_URL")

        assert result == ""
        assert "not configured" in caplog.text

    def test_malformed_url_raises(self):
        """Test that malformed URL raises RuntimeError."""
        with pytest.raises(RuntimeError) as exc_info:
            _validate_url("not-a-url", "TEST_URL")

        assert "must be a valid HTTP/HTTPS URL" in str(exc_info.value)

    def test_url_without_scheme_raises(self):
        """Test that URL without scheme raises RuntimeError."""
        with pytest.raises(RuntimeError) as exc_info:
            _validate_url("localhost:8080", "TEST_URL")

        assert "must be a valid HTTP/HTTPS URL" in str(exc_info.value)

    def test_url_with_invalid_scheme_raises(self):
        """Test that URL with invalid scheme raises RuntimeError."""
        with pytest.raises(RuntimeError) as exc_info:
            _validate_url("ftp://localhost:8080", "TEST_URL")

        assert "must be a valid HTTP/HTTPS URL" in str(exc_info.value)

    def test_url_without_netloc_raises(self):
        """Test that URL without netloc raises RuntimeError."""
        with pytest.raises(RuntimeError) as exc_info:
            _validate_url("http://", "TEST_URL")

        assert "must be a valid HTTP/HTTPS URL" in str(exc_info.value)


class TestResolveServiceUrl:
    def test_prefers_internal_service_url(self):
        with patch.dict(
            os.environ,
            {
                "INTERNAL_ORCHESTRATOR_URL": "http://orchestrator:8084",
                "ORCHESTRATOR_URL": "http://localhost:8084",
            },
            clear=False,
        ):
            assert (
                resolve_service_url("INTERNAL_ORCHESTRATOR_URL", "ORCHESTRATOR_URL")
                == "http://orchestrator:8084"
            )

    def test_falls_back_to_external_service_url(self):
        with patch.dict(
            os.environ,
            {"INTERNAL_ORCHESTRATOR_URL": "", "ORCHESTRATOR_URL": "http://localhost:8084"},
            clear=False,
        ):
            assert (
                resolve_service_url("INTERNAL_ORCHESTRATOR_URL", "ORCHESTRATOR_URL")
                == "http://localhost:8084"
            )


class TestServiceClient:
    """Test ServiceClient base class."""

    def test_init_with_url(self):
        """Test initialization with URL."""
        client = ServiceClient("http://localhost:8080", timeout=60)

        assert client.base_url == "http://localhost:8080"
        assert client.timeout == 60

    def test_init_with_env_var_validates(self):
        """Test initialization with env_var validates URL."""
        with patch('web.backend.services.clients._validate_url') as mock_validate:
            mock_validate.return_value = "http://validated:8080"

            client = ServiceClient("http://localhost:8080", env_var="TEST_URL")

            mock_validate.assert_called_once_with("http://localhost:8080", "TEST_URL")
            assert client.base_url == "http://validated:8080"

    def test_init_without_env_var_does_not_validate(self):
        """Test initialization without env_var skips validation."""
        with patch('web.backend.services.clients._validate_url') as mock_validate:
            client = ServiceClient("http://localhost:8080")

            mock_validate.assert_not_called()
            assert client.base_url == "http://localhost:8080"

    def test_request_get_success(self):
        """Test successful GET request."""
        client = ServiceClient("http://localhost:8080")

        mock_response = Mock()
        mock_response.json.return_value = {"status": "ok"}
        client._http_client = Mock()
        client._http_client.request.return_value = mock_response

        result = client._request("GET", "/health")

        assert result == {"status": "ok"}
        client._http_client.request.assert_called_once_with(
            "GET", "http://localhost:8080/health"
        )

    def test_request_post_success(self):
        """Test successful POST request."""
        client = ServiceClient("http://localhost:8080")

        mock_response = Mock()
        mock_response.json.return_value = {"success": True}
        client._http_client = Mock()
        client._http_client.request.return_value = mock_response

        result = client._request(
            "POST", "/api/test", json={"data": "value"}
        )

        assert result == {"success": True}
        client._http_client.request.assert_called_once_with(
            "POST", "http://localhost:8080/api/test", json={"data": "value"}
        )

    def test_request_no_base_url_raises(self):
        """Test request without base URL raises RuntimeError."""
        client = ServiceClient("")

        with pytest.raises(RuntimeError) as exc_info:
            client._request("GET", "/health")

        assert "base URL is empty" in str(exc_info.value)

    def test_request_http_status_error(self, caplog):
        """Test request with HTTP status error."""
        client = ServiceClient("http://localhost:8080")

        mock_error = httpx.HTTPStatusError(
            "Not Found",
            request=Mock(),
            response=Mock(status_code=404)
        )
        client._http_client = Mock()
        client._http_client.request.side_effect = mock_error

        with pytest.raises(httpx.HTTPStatusError):
            client._request("GET", "/not-found")

        assert "Service returned error" in caplog.text

    def test_request_connection_error(self, caplog):
        """Test request with connection error."""
        client = ServiceClient("http://localhost:8080")

        mock_error = httpx.RequestError("Connection refused", request=Mock())
        client._http_client = Mock()
        client._http_client.request.side_effect = mock_error

        with pytest.raises(httpx.RequestError):
            client._request("GET", "/health")

        assert "Service call failed" in caplog.text

    def test_request_invalid_json(self, caplog):
        """Test request with invalid JSON response."""
        client = ServiceClient("http://localhost:8080")

        mock_response = Mock()
        mock_response.json.side_effect = ValueError("Invalid JSON")
        client._http_client = Mock()
        client._http_client.request.return_value = mock_response

        with pytest.raises(ValueError):
            client._request("GET", "/health")

        assert "Invalid JSON response" in caplog.text

    def test_get_wrapper(self):
        """Test GET method wrapper."""
        client = ServiceClient("http://localhost:8080")

        with patch.object(client, '_request') as mock_request:
            mock_request.return_value = {"data": "value"}

            result = client.get("/api/test", params={"key": "value"})

            mock_request.assert_called_once_with("GET", "/api/test", params={"key": "value"})
            assert result == {"data": "value"}

    def test_post_wrapper(self):
        """Test POST method wrapper."""
        client = ServiceClient("http://localhost:8080")

        with patch.object(client, '_request') as mock_request:
            mock_request.return_value = {"success": True}

            result = client.post("/api/test", json={"data": "value"})

            mock_request.assert_called_once_with("POST", "/api/test", json={"data": "value"})
            assert result == {"success": True}

    def test_close_closes_http_client(self):
        client = ServiceClient("http://localhost:8080")
        client._http_client = Mock()

        client.close()

        client._http_client.close.assert_called_once()


class TestExtractionClient:
    """Test ExtractionClient."""

    def test_init_default_url(self):
        """Test initialization with default URL."""
        with patch.dict(os.environ, {"INTERNAL_EXTRACTION_URL": "", "EXTRACTION_URL": ""}, clear=False):
            with patch('web.backend.services.clients._validate_url', return_value=""):
                client = ExtractionClient()
                assert client.base_url == ""

    def test_init_custom_url(self):
        """Test initialization with custom URL."""
        client = ExtractionClient("http://extraction:8081")
        assert client.base_url == "http://extraction:8081"

    def test_extract_resume(self):
        """Test extract_resume method."""
        client = ExtractionClient("http://extraction:8081")
        owner_id = "user-123"

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True, "resume_id": "123"}

            result = client.extract_resume("/path/to/resume.pdf", owner_id=owner_id)

            mock_post.assert_called_once_with(
                "/extract/resume",
                json={
                    "resume_file": "/path/to/resume.pdf",
                    "force_re_extraction": False,
                    "owner_id": owner_id,
                },
            )
            assert result == {"success": True, "resume_id": "123"}

    def test_health(self):
        """Test health method."""
        client = ExtractionClient("http://extraction:8081")

        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = {"status": "healthy"}

            result = client.health()

            mock_get.assert_called_once_with(HEALTH_ENDPOINT)
            assert result == {"status": "healthy"}


class TestEmbeddingsClient:
    """Test EmbeddingsClient."""

    def test_init_default_url(self):
        """Test initialization with default URL."""
        with patch.dict(os.environ, {"INTERNAL_EMBEDDINGS_URL": "", "EMBEDDINGS_URL": ""}, clear=False):
            with patch('web.backend.services.clients._validate_url', return_value=""):
                client = EmbeddingsClient()
                assert client.base_url == ""

    def test_init_custom_url(self):
        """Test initialization with custom URL."""
        client = EmbeddingsClient("http://embeddings:8082")
        assert client.base_url == "http://embeddings:8082"

    def test_embed_resume(self):
        """Test embed_resume method."""
        client = EmbeddingsClient("http://embeddings:8082")
        owner_id = "user-123"

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True, "fingerprint": "abc123"}

            result = client.embed_resume("resume-fingerprint-123", owner_id=owner_id)

            mock_post.assert_called_once_with(
                "/embed/resume",
                json={
                    "resume_fingerprint": "resume-fingerprint-123",
                    "owner_id": owner_id,
                },
            )
            assert result == {"success": True, "fingerprint": "abc123"}

    def test_health(self):
        """Test health method."""
        client = EmbeddingsClient("http://embeddings:8082")

        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = {"status": "healthy"}

            result = client.health()

            mock_get.assert_called_once_with(HEALTH_ENDPOINT)
            assert result == {"status": "healthy"}


class TestScorerMatcherClient:
    """Test ScorerMatcherClient."""

    def test_init_default_url(self):
        """Test initialization with default URL."""
        with patch.dict(
            os.environ,
            {"INTERNAL_SCORER_MATCHER_URL": "", "SCORER_MATCHER_URL": ""},
            clear=False,
        ):
            with patch('web.backend.services.clients._validate_url', return_value=""):
                client = ScorerMatcherClient()
                assert client.base_url == ""

    def test_init_custom_url(self):
        """Test initialization with custom URL."""
        client = ScorerMatcherClient("http://matcher:8083")
        assert client.base_url == "http://matcher:8083"

    def test_match_resume(self):
        """Test match_resume method."""
        client = ScorerMatcherClient("http://matcher:8083")

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True, "matches": 10}

            result = client.match_resume("resume-fingerprint-123")

            mock_post.assert_called_once_with(
                "/match/resume", json={"resume_fingerprint": "resume-fingerprint-123"}
            )
            assert result == {"success": True, "matches": 10}

    def test_match_jobs(self):
        """Test match_jobs method."""
        client = ScorerMatcherClient("http://matcher:8083")

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True, "matches": 5}

            result = client.match_jobs(["job-1", "job-2", "job-3"])

            mock_post.assert_called_once_with(
                "/match/jobs", json={"job_ids": ["job-1", "job-2", "job-3"]}
            )
            assert result == {"success": True, "matches": 5}

    def test_health(self):
        """Test health method."""
        client = ScorerMatcherClient("http://matcher:8083")

        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = {"status": "healthy"}

            result = client.health()

            mock_get.assert_called_once_with(HEALTH_ENDPOINT)
            assert result == {"status": "healthy"}


class TestOrchestratorClient:
    """Test OrchestratorClient."""

    @pytest.fixture(autouse=True)
    def _use_fake_poll_clock(self, monkeypatch):
        """Advance polling deadlines without wall-clock sleeps."""
        clock = {"now": 0.0}

        def monotonic() -> float:
            return clock["now"]

        def sleep(seconds: float) -> None:
            clock["now"] += seconds

        monkeypatch.setattr(clients_module, "_poll_clock", monotonic)
        monkeypatch.setattr(clients_module, "_poll_sleep", sleep)
        yield clock

    def test_init_default_url(self):
        """Test initialization with default URL."""
        with patch.dict(
            os.environ,
            {"INTERNAL_ORCHESTRATOR_URL": "", "ORCHESTRATOR_URL": ""},
            clear=False,
        ):
            with patch('web.backend.services.clients._validate_url', return_value=""):
                client = OrchestratorClient()
                assert client.base_url == ""

    def test_init_prefers_internal_url_over_external(self):
        with patch.dict(
            os.environ,
            {
                "INTERNAL_ORCHESTRATOR_URL": "http://orchestrator:8084",
                "ORCHESTRATOR_URL": "http://localhost:8084",
            },
            clear=False,
        ):
            client = OrchestratorClient()
        assert client.base_url == "http://orchestrator:8084"

    def test_init_custom_url(self):
        """Test initialization with custom URL."""
        client = OrchestratorClient("http://orchestrator:8084")
        assert client.base_url == "http://orchestrator:8084"

    def test_start_matching(self):
        """Test start_matching method."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True, "task_id": "match-abc123"}

            result = client.start_matching()

            mock_post.assert_called_once_with("/orchestrate/match", json={})
            assert result == {"success": True, "task_id": "match-abc123"}

    def test_start_stage(self):
        """Test start_stage method."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True, "task_id": "extract-abc123"}

            result = client.start_stage("extract", limit=50)

            mock_post.assert_called_once_with(
                "/orchestrate/stages/extract", json={"limit": 50}
            )
            assert result["task_id"] == "extract-abc123"

    def test_start_scrape_extract_embed_pipeline(self):
        """Test canonical scrape-extract-embed pipeline trigger."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True, "task_id": "pipeline-abc123"}

            result = client.start_scrape_extract_embed_pipeline()

            mock_post.assert_called_once_with(
                "/orchestrate/pipelines/scrape-extract-embed", json={}
            )
            assert result["task_id"] == "pipeline-abc123"

    def test_start_process_imported_jobs_pipeline(self):
        """Test canonical process-imported-jobs pipeline trigger."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True, "task_id": "process-jobs-abc123"}

            result = client.start_process_imported_jobs_pipeline()

            mock_post.assert_called_once_with(
                "/orchestrate/pipelines/process-imported-jobs", json={}
            )
            assert result["task_id"] == "process-jobs-abc123"

            client.start_process_imported_jobs_pipeline(owner_id="user", tenant_id="workspace")
            mock_post.assert_called_with(
                "/orchestrate/pipelines/process-imported-jobs",
                json={"owner_id": "user", "tenant_id": "workspace"},
            )

    def test_get_task_status(self):
        """Test get_task_status method."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = {
                "task_id": "match-abc123",
                "status": "running",
                "step": "matching"
            }

            result = client.get_task_status("match-abc123")

            mock_get.assert_called_once_with("/orchestrate/tasks/match-abc123")
            assert result["status"] == "running"

    def test_get_active_task(self):
        """Test get_active_task method."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = {
                "task_id": "match-abc123",
                "status": "running"
            }

            result = client.get_active_task()

            mock_get.assert_called_once_with("/orchestrate/active")
            assert result["task_id"] == "match-abc123"

    def test_stop_task(self):
        """Test stop_task method."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True, "message": "Task stopped"}

            result = client.stop_task()

            mock_post.assert_called_once_with("/orchestrate/stop", json={})
            assert result == {"success": True, "message": "Task stopped"}

    def test_wait_for_completion_success(self):
        """Test wait_for_completion with successful completion."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = {"status": "completed", "result": "success"}

            result = client.wait_for_completion("match-abc123", timeout=1.0, poll_interval=0.1)

            mock_get.assert_called_once_with("/orchestrate/tasks/match-abc123")
            assert result["success"] is True
            assert result["status"] == "completed"

    def test_wait_for_completion_failed(self):
        """Test wait_for_completion with failed task."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = {"status": "failed", "error": "Pipeline error"}

            result = client.wait_for_completion("match-abc123", timeout=1.0, poll_interval=0.1)

            assert result["success"] is True
            assert result["status"] == "failed"

    def test_wait_for_completion_cancelled(self):
        """Test wait_for_completion with cancelled task."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = {"status": "cancelled"}

            result = client.wait_for_completion("match-abc123", timeout=1.0, poll_interval=0.1)

            assert result["success"] is True
            assert result["status"] == "cancelled"

    def test_wait_for_completion_timeout(self, _use_fake_poll_clock):
        """Test wait_for_completion with timeout."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = {"status": "running"}

            result = client.wait_for_completion("match-abc123", timeout=0.2, poll_interval=1.0)

            assert result["success"] is False
            assert result["status"] == "timeout"
            assert "Timeout" in result["error"]
            assert _use_fake_poll_clock["now"] == pytest.approx(0.2)

    def test_wait_for_completion_http_404_continues(self, caplog):
        """Test wait_for_completion handles 404 by continuing."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'get') as mock_get:
            mock_get.side_effect = httpx.HTTPStatusError(
                "Not Found",
                request=Mock(),
                response=Mock(status_code=404)
            )

            result = client.wait_for_completion("match-abc123", timeout=0.2, poll_interval=0.1)

            assert result["success"] is False
            assert result["status"] == "timeout"

    def test_wait_for_completion_http_error_logs_warning(self, caplog):
        """Test wait_for_completion logs warning for other HTTP errors."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'get') as mock_get:
            mock_get.side_effect = httpx.HTTPStatusError(
                "Internal Error",
                request=Mock(),
                response=Mock(status_code=500)
            )

            client.wait_for_completion("match-abc123", timeout=0.2, poll_interval=0.1)

            assert "HTTP error polling" in caplog.text

    def test_wait_for_completion_request_error_logs_warning(self, caplog):
        """Test wait_for_completion logs warning for request errors."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'get') as mock_get:
            mock_get.side_effect = httpx.RequestError(
                "Connection refused",
                request=Mock()
            )

            client.wait_for_completion("match-abc123", timeout=0.2, poll_interval=0.1)

            assert "Connection error polling" in caplog.text

    def test_health(self):
        """Test health method."""
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = {"status": "healthy"}

            result = client.health()

            mock_get.assert_called_once_with(HEALTH_ENDPOINT)
            assert result == {"status": "healthy"}

    def test_process_resume_includes_all_optional_fields(self):
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True}

            result = client.process_resume(
                "/tmp/resume.pdf",
                "task-1",
                upload_id="upload-1",
                owner_id="owner-1",
                resume_fingerprint="fp-1",
                mode="embed_only",
            )

            mock_post.assert_called_once_with(
                "/orchestrate/resume-etl",
                json={
                    "task_id": "task-1",
                    "mode": "embed_only",
                    "file_path": "/tmp/resume.pdf",
                    "upload_id": "upload-1",
                    "owner_id": "owner-1",
                    "resume_fingerprint": "fp-1",
                },
            )
            assert result == {"success": True}

    def test_process_resume_omits_none_fields(self):
        client = OrchestratorClient("http://orchestrator:8084")

        with patch.object(client, 'post') as mock_post:
            mock_post.return_value = {"success": True}

            client.process_resume(None, "task-2")

            mock_post.assert_called_once_with(
                "/orchestrate/resume-etl",
                json={
                    "task_id": "task-2",
                    "mode": "extract_and_embed",
                },
            )


class TestSingletonFunctions:
    """Test singleton getter functions."""

    def setup_method(self):
        """Reset singletons before each test."""
        from web.backend.services import clients as clients_module
        clients_module._extraction_client = None
        clients_module._embeddings_client = None
        clients_module._scorer_matcher_client = None
        clients_module._orchestrator_client = None

    def test_get_extraction_client_creates_singleton(self):
        """Test get_extraction_client creates singleton instance."""
        with patch.dict(os.environ, {"INTERNAL_EXTRACTION_URL": "", "EXTRACTION_URL": ""}, clear=False):
            client1 = get_extraction_client()
            client2 = get_extraction_client()

            assert client1 is client2
            assert isinstance(client1, ExtractionClient)

    def test_get_embeddings_client_creates_singleton(self):
        """Test get_embeddings_client creates singleton instance."""
        with patch.dict(os.environ, {"INTERNAL_EMBEDDINGS_URL": "", "EMBEDDINGS_URL": ""}, clear=False):
            client1 = get_embeddings_client()
            client2 = get_embeddings_client()

            assert client1 is client2
            assert isinstance(client1, EmbeddingsClient)

    def test_get_scorer_matcher_client_creates_singleton(self):
        """Test get_scorer_matcher_client creates singleton instance."""
        with patch.dict(
            os.environ,
            {"INTERNAL_SCORER_MATCHER_URL": "", "SCORER_MATCHER_URL": ""},
            clear=False,
        ):
            client1 = get_scorer_matcher_client()
            client2 = get_scorer_matcher_client()

            assert client1 is client2
            assert isinstance(client1, ScorerMatcherClient)

    def test_get_orchestrator_client_creates_singleton(self):
        """Test get_orchestrator_client creates singleton instance."""
        with patch.dict(
            os.environ,
            {"INTERNAL_ORCHESTRATOR_URL": "", "ORCHESTRATOR_URL": ""},
            clear=False,
        ):
            client1 = get_orchestrator_client()
            client2 = get_orchestrator_client()

            assert client1 is client2
            assert isinstance(client1, OrchestratorClient)


class TestLazyLoading:
    """Test lazy loading via __getattr__."""

    def setup_method(self):
        """Reset singletons before each test."""
        from web.backend.services import clients as clients_module
        clients_module._extraction_client = None
        clients_module._embeddings_client = None
        clients_module._scorer_matcher_client = None
        clients_module._orchestrator_client = None

    def test_getattr_extraction_client(self):
        """Test lazy loading of extraction_client."""
        from web.backend.services import clients

        with patch.dict(os.environ, {"INTERNAL_EXTRACTION_URL": "", "EXTRACTION_URL": ""}, clear=False):
            client = clients.extraction_client
            assert isinstance(client, ExtractionClient)

    def test_getattr_embeddings_client(self):
        """Test lazy loading of embeddings_client."""
        from web.backend.services import clients

        with patch.dict(os.environ, {"INTERNAL_EMBEDDINGS_URL": "", "EMBEDDINGS_URL": ""}, clear=False):
            client = clients.embeddings_client
            assert isinstance(client, EmbeddingsClient)

    def test_getattr_scorer_matcher_client(self):
        """Test lazy loading of scorer_matcher_client."""
        from web.backend.services import clients

        with patch.dict(
            os.environ,
            {"INTERNAL_SCORER_MATCHER_URL": "", "SCORER_MATCHER_URL": ""},
            clear=False,
        ):
            client = clients.scorer_matcher_client
            assert isinstance(client, ScorerMatcherClient)

    def test_getattr_orchestrator_client(self):
        """Test lazy loading of orchestrator_client."""
        from web.backend.services import clients

        with patch.dict(
            os.environ,
            {"INTERNAL_ORCHESTRATOR_URL": "", "ORCHESTRATOR_URL": ""},
            clear=False,
        ):
            client = clients.orchestrator_client
            assert isinstance(client, OrchestratorClient)

    def test_getattr_invalid_attribute(self):
        """Test accessing invalid attribute raises AttributeError."""
        from web.backend.services import clients

        with pytest.raises(AttributeError) as exc_info:
            _ = clients.nonexistent_client

        assert "has no attribute 'nonexistent_client'" in str(exc_info.value)
