"""Service-client logging and connection concurrency regressions."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import patch

import httpx
import pytest

from web.backend.services.clients import ServiceClient, _validate_url


@pytest.mark.parametrize(
    "url",
    [
        "https://user:private@service.test",
        "https://service.test?token=private",
        "https://service.test:private",
        "https://[private",
    ],
)
def test_invalid_base_url_does_not_echo_credentials(url: str) -> None:
    with pytest.raises(RuntimeError, match="SERVICE_URL") as error:
        _validate_url(url, "SERVICE_URL")
    assert "private" not in str(error.value)


def test_request_failure_does_not_log_url_or_exception(caplog: pytest.LogCaptureFixture) -> None:
    client = ServiceClient("https://service.test")
    try:
        with patch.object(client._http_client, "request", side_effect=httpx.ConnectError("private error")):
            with pytest.raises(httpx.ConnectError):
                client.get("/private?token=private")
    finally:
        client.close()
    assert "Service call failed" in caplog.text
    assert "private" not in caplog.text


def test_shared_service_client_does_not_serialize_independent_requests() -> None:
    barrier = Barrier(2)

    def respond(method: str, url: str) -> httpx.Response:
        barrier.wait(timeout=3)
        return httpx.Response(200, request=httpx.Request(method, url), json={"ok": True})

    client = ServiceClient("https://service.test")
    try:
        with patch.object(client._http_client, "request", side_effect=respond), ThreadPoolExecutor(2) as pool:
            assert list(pool.map(client.get, ["/health", "/status"])) == [{"ok": True}] * 2
    finally:
        client.close()
