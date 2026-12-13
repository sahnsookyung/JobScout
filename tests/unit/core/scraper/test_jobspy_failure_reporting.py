"""Scrape failures must remain distinct from a completed, empty search."""

import threading
from unittest.mock import MagicMock, patch

import pytest
import requests

from core.config_loader import ScraperConfig
from core.scraper.jobspy_client import JobSpyClient, JobSpyTaskError


def test_strict_polling_preserves_terminal_failure_and_does_not_repoll() -> None:
    with JobSpyClient() as client:
        client._poll_status = MagicMock(return_value={
            "status": "failed",
            "error": "scrape exceeded request timeout of 45 seconds",
        })

        with pytest.raises(JobSpyTaskError, match="request timeout of 45 seconds"):
            client.wait_for_result("failed-task", raise_on_failure=True)

        client._poll_status.assert_called_once()


def test_strict_polling_reports_an_unfinished_task_as_failure() -> None:
    with JobSpyClient(job_timeout_seconds=0) as client:
        client._poll_status = MagicMock(return_value={"status": "processing"})

        with pytest.raises(JobSpyTaskError, match="timed out"):
            client.wait_for_result("unfinished-task", raise_on_failure=True)


def test_strict_polling_accepts_successful_empty_results() -> None:
    with JobSpyClient() as client:
        client._poll_status = MagicMock(return_value={"status": "completed", "data": []})

        assert client.wait_for_result("empty-task", raise_on_failure=True) == []


def test_strict_polling_preserves_cooperative_cancellation() -> None:
    stop_event = threading.Event()
    stop_event.set()
    with JobSpyClient() as client:
        client._poll_status = MagicMock()

        assert client.wait_for_result(
            "cancelled-task", stop_event=stop_event, raise_on_failure=True,
        ) is None
        client._poll_status.assert_not_called()


@pytest.mark.parametrize(
    ("status", "kind"),
    [(401, "unauthorized"), (404, "task_not_found"), (429, "rate_limited")],
)
def test_permanent_poll_failures_are_not_retried(status, kind, caplog) -> None:
    response = requests.Response()
    response.status_code = status
    response.headers["Retry-After"] = "17.5"
    response.url = "https://example.invalid/private-url"
    with JobSpyClient(base_url="https://example.invalid") as client:
        client.session.get = MagicMock(return_value=response)
        with pytest.raises(JobSpyTaskError) as caught:
            client.wait_for_result("private-task", raise_on_failure=True)
        assert caught.value.failure_class == kind
        if status == 429:
            assert caught.value.retry_after_seconds == 17.5
        client.session.get.assert_called_once()
        assert client.session.get.call_args.kwargs["allow_redirects"] is False
        assert "private-" not in caplog.text + str(caught.value)


@pytest.mark.parametrize("data", [None, "not a list", [None], {}])
def test_invalid_completion_is_not_an_empty_success(data) -> None:
    with JobSpyClient() as client:
        client._poll_status = MagicMock(return_value={"status": "completed", "data": data})
        with pytest.raises(JobSpyTaskError) as caught:
            client.wait_for_result("task", raise_on_failure=True)
        assert caught.value.failure_class == "invalid_response"


def test_submit_uses_timeout_and_sanitizes_retry_diagnostics(monkeypatch, caplog) -> None:
    monkeypatch.setattr("time.sleep", lambda _: None)
    success = MagicMock()
    success.json.return_value = {"task_id": "task-id"}
    with JobSpyClient(base_url="https://example.invalid", request_timeout_seconds=12) as client:
        client.session.post = MagicMock(side_effect=[requests.ConnectTimeout("private-url"), success])
        assert client.submit_scrape(ScraperConfig(site_type=["tokyodev"])) == "task-id"
        assert client.session.post.call_args.kwargs["timeout"] == 12
        assert client.session.post.call_args.kwargs["allow_redirects"] is False
        assert "Retrying" in caplog.text
        assert "private-url" not in caplog.text


def test_submission_with_uncertain_outcome_is_not_duplicated() -> None:
    with JobSpyClient(base_url="https://example.invalid") as client:
        client.session.post = MagicMock(side_effect=requests.ReadTimeout())
        with pytest.raises(requests.ReadTimeout):
            client.submit_scrape(ScraperConfig(site_type=["tokyodev"]))
        client.session.post.assert_called_once()


def test_deadline_limits_sleep_and_prevents_an_extra_poll() -> None:
    with JobSpyClient(poll_interval_seconds=60, job_timeout_seconds=3) as client:
        client._poll_status = MagicMock(return_value={"status": "processing"})
        client._sleep_for_poll_interval = MagicMock()
        with pytest.raises(JobSpyTaskError) as caught:
            client.wait_for_result("task", raise_on_failure=True)
        assert caught.value.failure_class == "timeout"
        client._poll_status.assert_called_once()
        assert client._poll_status.call_args.args[1] <= 3
        assert client._sleep_for_poll_interval.call_args.args[0] <= 3


@pytest.mark.parametrize(("budget", "attempts"), [(1, 1), (2, 2)])
def test_poll_retries_stay_within_budget(budget: int, attempts: int) -> None:
    now = 100.0

    def advance(seconds: float) -> None:
        nonlocal now
        now += seconds

    response = requests.Response()
    response.status_code = 503
    with (
        JobSpyClient(base_url="https://example.invalid", job_timeout_seconds=budget) as client,
        patch("time.monotonic", side_effect=lambda: now),
        patch("time.sleep", side_effect=advance),
    ):
        client.session.get = MagicMock(return_value=response)
        with pytest.raises(JobSpyTaskError) as caught:
            client.wait_for_result("task", raise_on_failure=True)
    assert caught.value.failure_class == "unavailable"
    assert client.session.get.call_count == attempts
    assert [call.kwargs["timeout"] for call in client.session.get.call_args_list] == list(range(budget, 0, -1))
    assert now < 100.0 + budget
