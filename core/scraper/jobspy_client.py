"""JobSpy API Client with connection reuse and retry logic."""
import logging
import re
import threading
import time
from collections.abc import Iterable, Iterator
from typing import Optional, Dict, Any, List

import requests
from tenacity import (
    retry,
    stop_after_attempt,
    wait_fixed,
    retry_if_exception,
    retry_if_exception_type,
    RetryCallState,
)

from core.config_loader import ScraperConfig
from core.http_retry import parse_retry_after

logger = logging.getLogger(__name__)

_FAILURE_MESSAGES = {
    "rate_limited": "JobSpy rate limited the scrape",
    "timeout": "JobSpy scrape timed out",
    "unauthorized": "JobSpy denied access",
    "invalid_request": "JobSpy rejected the request",
    "invalid_response": "Invalid JobSpy response",
    "task_not_found": "JobSpy task not found",
    "unavailable": "JobSpy service unavailable",
    "scrape_failed": "Failed to scrape jobs",
}


def has_required_job_fields(job: object) -> bool:
    """The ETL importer skips records that lack a title or company."""
    return isinstance(job, dict) and all(
        isinstance(job.get(field), str) and job[field].strip()
        for field in ("title", "company_name")
    )


def iter_scraper_sites(scrapers: Iterable[ScraperConfig]) -> Iterator[ScraperConfig]:
    """Keep task outcomes, source attribution and locks independent per site."""
    for config in scrapers:
        if not isinstance(config.site_type, list) or len(config.site_type) <= 1:
            yield config
            continue
        for site in dict.fromkeys(config.site_type):
            yield config.model_copy(update={"site_type": [site]})


class _JobSpyTaskMissing(ValueError):
    """The worker no longer has this task."""


class JobSpyTaskError(RuntimeError):
    """A submitted scrape failed or did not complete before its deadline."""

    def __init__(
        self, message: str, *, failure_class: str = "scrape_failed",
        retry_after_seconds: Optional[float] = None,
    ) -> None:
        super().__init__(message)
        self.failure_class = failure_class
        self.retry_after_seconds = retry_after_seconds


def jobspy_failure_class(exc: BaseException) -> str:
    if isinstance(exc, JobSpyTaskError):
        return exc.failure_class
    if isinstance(exc, _JobSpyTaskMissing):
        return "task_not_found"
    if isinstance(exc, (requests.Timeout, TimeoutError)):
        return "timeout"
    if isinstance(exc, ValueError):
        return "invalid_response"
    if isinstance(exc, requests.RequestException):
        status = getattr(exc.response, "status_code", None)
        if status == 429:
            return "rate_limited"
        if status in (408, 504):
            return "timeout"
        if status in (401, 403):
            return "unauthorized"
        if status is not None and 400 <= status < 500:
            return "invalid_request"
        return "unavailable"
    return "scrape_failed"


def jobspy_retry_after_seconds(exc: BaseException) -> Optional[float]:
    if isinstance(exc, JobSpyTaskError):
        return exc.retry_after_seconds
    if isinstance(exc, requests.RequestException) and exc.response is not None:
        return parse_retry_after(exc.response.headers.get("Retry-After"))
    return None


def jobspy_failure_message(exc: BaseException) -> str:
    """Never include provider bodies, request URLs or task IDs in diagnostics."""
    if isinstance(exc, JobSpyTaskError) and re.fullmatch(
        r"JobSpy scrape exceeded request timeout of [0-9]{1,6} seconds", str(exc)
    ):
        return str(exc)
    return _FAILURE_MESSAGES.get(jobspy_failure_class(exc), "Failed to scrape jobs")


def _jobspy_task_failure(result: Dict[str, Any]) -> JobSpyTaskError:
    # Workers may supply only free text. Classify it without echoing it.
    detail = str(result.get("error") or "")[:1024].lower()
    code = result.get("failure_class") or result.get("status")
    duration = re.search(r"request timeout of ([0-9]{1,6}) seconds", detail)
    if code == "rate_limited" or result.get("status_code") == 429 or re.search(
        r"\b429\b|rate[ _-]?limit|too many requests", detail
    ):
        kind = "rate_limited"
    elif code in ("timeout", "timed_out") or "timeout" in detail or "timed out" in detail:
        kind = "timeout"
    else:
        kind = code if isinstance(code, str) and code in _FAILURE_MESSAGES else "scrape_failed"
    message = _FAILURE_MESSAGES[kind]
    if kind == "timeout" and duration:
        message = f"JobSpy scrape exceeded request timeout of {duration.group(1)} seconds"
    return JobSpyTaskError(
        message, failure_class=kind,
        retry_after_seconds=parse_retry_after(str(result.get("retry_after_seconds", ""))),
    )


def _log_jobspy_retry(state: RetryCallState) -> None:
    operation = "submission" if state.fn.__name__ == "submit_scrape" else "poll"
    logger.log(
        logging.WARNING if operation == "submission" else logging.INFO,
        "Retrying JobSpy %s after attempt %d (%s)", operation, state.attempt_number,
        jobspy_failure_class(state.outcome.exception()),
    )


def _stop_jobspy_poll(state: RetryCallState) -> bool:
    deadline = state.kwargs.get("deadline")
    return state.attempt_number >= 3 or (
        deadline is not None and time.monotonic() + state.upcoming_sleep >= deadline
    )


def _is_retryable_error(exc: Exception) -> bool:
    """
    Determine if an exception is retryable.
    
    Only retries on:
    - Timeouts
    - Server errors (5xx)
    - Connection errors without a response
    
    Does NOT retry on client errors (4xx).
    """
    if isinstance(exc, requests.Timeout):
        return True
    
    if isinstance(exc, requests.HTTPError):
        response = getattr(exc, 'response', None)
        if response is not None:
            return response.status_code >= 500 and not jobspy_retry_after_seconds(exc)
        return True
    
    if isinstance(exc, requests.RequestException):
        response = getattr(exc, 'response', None)
        if response is not None and response.status_code >= 400 and response.status_code < 500:
            return False
        return True
    
    return False


class JobSpyClient:
    """
    Client for JobSpy API with connection pooling and retry logic.
    
    Responsibilities:
    - Own a requests.Session for connection reuse
    - Submit scraping jobs with retry logic
    - Poll for results with cancellation support
    """
    
    def __init__(
        self,
        base_url: Optional[str] = None,
        api_token: Optional[str] = None,
        poll_interval_seconds: int = 10,
        job_timeout_seconds: int = 300,
        request_timeout_seconds: int = 30
    ):
        self.base_url = base_url.rstrip("/") if base_url else None
        self.poll_interval_seconds = poll_interval_seconds
        self.job_timeout_seconds = job_timeout_seconds
        self.request_timeout_seconds = request_timeout_seconds
        
        self.session = requests.Session()
        if api_token:
            self.session.headers.update({"X-JobSpy-Token": api_token})
        
        logger.info(
            f"JobSpyClient initialized: configured={bool(self.base_url)}, "
            f"poll_interval={poll_interval_seconds}s, "
            f"job_timeout={job_timeout_seconds}s"
        )
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_fixed(2),
        # A read timeout or gateway error can follow a successful submission.
        # Only retry when we failed to establish the connection.
        retry=retry_if_exception_type(requests.ConnectTimeout),
        before_sleep=_log_jobspy_retry,
        reraise=True,
    )
    def submit_scrape(self, scraper_cfg: ScraperConfig) -> Optional[str]:
        """Submit a scraping job to JobSpy API."""
        if not self.base_url:
            raise RuntimeError("JobSpy API URL is not configured")

        payload = scraper_cfg.model_dump(
            exclude_none=True,
            exclude={
                "description",
                "display_name",
                "enabled",
                "fetch_mode",
                "seed_url",
                "tags",
            },
        )
        site_types = payload.get("site_type") or ["unknown"]
        site_name = site_types[0] if site_types else "unknown"
        
        request_timeout = getattr(scraper_cfg, "request_timeout", None) or self.request_timeout_seconds

        logger.info(f"Submitting job for {site_name}")
        
        response = self.session.post(  # codeql[py/partial-ssrf] URL is config-driven (config.yaml), not user-supplied
            f"{self.base_url}/scrape",
            json=payload,
            timeout=request_timeout,
            allow_redirects=False,
        )
        response.raise_for_status()
        if response.status_code in range(300, 400):
            raise JobSpyTaskError("JobSpy redirected submission", failure_class="invalid_response")
        body = response.json()
        task_id = body.get("task_id") if isinstance(body, dict) else None
        if task_id is not None and (
            not isinstance(task_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", task_id)
        ):
            raise JobSpyTaskError("Invalid JobSpy response", failure_class="invalid_response")
        logger.info("Job submitted for %s", site_name)
        return task_id

    def check_health(
        self,
        *,
        timeout_seconds: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Check whether the JobSpy API is reachable without starting a scrape."""
        if not self.base_url:
            return {
                "available": False,
                "status": "not_configured",
                "endpoint": None,
                "status_code": None,
                "response_time_ms": 0,
                "error": "JobSpy API URL is not configured",
            }

        timeout = timeout_seconds or self.request_timeout_seconds
        endpoint = f"{self.base_url}/health"
        started = time.monotonic()

        try:
            response = self.session.get(  # codeql[py/partial-ssrf] URL is config-driven, not user input
                endpoint,
                timeout=timeout,
                allow_redirects=False,
            )
            elapsed_ms = int((time.monotonic() - started) * 1000)
            available = 200 <= response.status_code < 300
            return {
                "available": available,
                "status": "available" if available else "unavailable",
                "endpoint": endpoint,
                "status_code": response.status_code,
                "response_time_ms": elapsed_ms,
                "error": None if available else f"HTTP {response.status_code}",
            }
        except requests.Timeout:
            elapsed_ms = int((time.monotonic() - started) * 1000)
            return {
                "available": False,
                "status": "timeout",
                "endpoint": endpoint,
                "status_code": None,
                "response_time_ms": elapsed_ms,
                "error": "JobSpy health check timed out",
            }
        except requests.RequestException as exc:
            elapsed_ms = int((time.monotonic() - started) * 1000)
            return {
                "available": False,
                "status": "unavailable",
                "endpoint": endpoint,
                "status_code": getattr(getattr(exc, "response", None), "status_code", None),
                "response_time_ms": elapsed_ms,
                "error": exc.__class__.__name__,
            }

    @retry(
        stop=_stop_jobspy_poll,
        wait=wait_fixed(1),
        retry=retry_if_exception(_is_retryable_error),
        before_sleep=_log_jobspy_retry,
        reraise=True,
    )
    def _poll_status(
        self,
        task_id: str,
        request_timeout_s: Optional[float] = None,
        *,
        deadline: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """Poll job status once."""
        if not self.base_url:
            raise RuntimeError("JobSpy API URL is not configured")
        timeout = request_timeout_s or self.request_timeout_seconds
        if deadline is not None:
            # Recompute after each retry sleep, not just before the first GET.
            timeout = min(timeout, deadline - time.monotonic())
            if timeout <= 0:
                raise JobSpyTaskError("JobSpy scrape timed out", failure_class="timeout")
        response = self.session.get(  # codeql[py/partial-ssrf] URL is config-driven (config.yaml), not user-supplied
            f"{self.base_url}/status/{task_id}",
            timeout=timeout,
            allow_redirects=False,
        )
        if response.status_code == 200:
            payload = response.json()
            if not isinstance(payload, dict):
                raise JobSpyTaskError("Invalid JobSpy response", failure_class="invalid_response")
            return payload
        elif response.status_code == 404:
            raise _JobSpyTaskMissing("JobSpy task not found")
        elif response.status_code == 202:
            return None
        raise requests.HTTPError("JobSpy status request failed", response=response)

    @staticmethod
    def _is_cancelled(task_id: str, stop_event: Optional[threading.Event]) -> bool:
        if stop_event and stop_event.is_set():
            logger.info("JobSpy polling cancelled")
            return True
        return False

    @staticmethod
    def _handle_poll_result(task_id: str, result: Optional[Dict[str, Any]]) -> Optional[List[Dict[str, Any]]]:
        if result is None:
            return None
        if not isinstance(result, dict):
            raise JobSpyTaskError("Invalid JobSpy response", failure_class="invalid_response")

        status = result.get("status")
        if status in ("pending", "queued", "processing", "running", "started"):
            return None
        if status in ("failed", "error", "rate_limited", "timeout", "timed_out", "cancelled") or (
            result.get("error") or result.get("failure_class")
        ):
            raise _jobspy_task_failure(result)
        if status == "completed":
            jobs = result.get("data")
            if isinstance(jobs, list) and (not jobs or any(isinstance(job, dict) for job in jobs)):
                logger.info("JobSpy scrape completed. Found %d jobs.", len(jobs))
                # Keep row positions for per-job ingestion errors in a mixed batch.
                return [job if isinstance(job, dict) else {} for job in jobs]
        raise JobSpyTaskError("Invalid JobSpy response", failure_class="invalid_response")

    @staticmethod
    def _sleep_for_poll_interval(
        poll_interval: float,
        stop_event: Optional[threading.Event],
    ) -> None:
        if stop_event:
            stop_event.wait(poll_interval)
            return

        time.sleep(poll_interval)
    
    def wait_for_result(
        self,
        task_id: str,
        *,
        poll_interval_s: Optional[int] = None,
        job_timeout_s: Optional[int] = None,
        request_timeout_s: Optional[int] = None,
        stop_event: Optional[threading.Event] = None,
        raise_on_failure: bool = False,
    ) -> Optional[List[Dict[str, Any]]]:
        """Poll for completion; optionally distinguish failures from empty results.

        Cancellation still returns None. The orchestrator uses strict failure
        reporting so failed jobs cannot become successful zero-job imports.
        """
        poll_interval = self.poll_interval_seconds if poll_interval_s is None else poll_interval_s
        job_timeout = self.job_timeout_seconds if job_timeout_s is None else job_timeout_s
        request_timeout = request_timeout_s or self.request_timeout_seconds
        deadline = time.monotonic() + job_timeout
        remaining = job_timeout
        while remaining > 0:
            if self._is_cancelled(task_id, stop_event):
                return None
            try:
                timeout = min(request_timeout, remaining)
                status_result = self._poll_status(task_id, timeout, deadline=deadline)
                if time.monotonic() >= deadline:
                    break
                poll_result = self._handle_poll_result(task_id, status_result)
                if poll_result is not None:
                    return poll_result
            except (JobSpyTaskError, requests.RequestException, ValueError) as exc:
                # Transport retries have already run. Terminal failures and 429s
                # must not be polled again until a generic timeout replaces them.
                kind = jobspy_failure_class(exc)
                message = jobspy_failure_message(exc)
                logger.warning("Polling error for JobSpy (%s)", kind)
                if raise_on_failure:
                    raise JobSpyTaskError(
                        message, failure_class=kind,
                        retry_after_seconds=jobspy_retry_after_seconds(exc),
                    ) from None
                return None
            except Exception:
                logger.warning("Polling error for JobSpy")

            remaining = min(remaining, deadline - time.monotonic())
            if remaining <= 0:
                break
            interval = min(max(0, poll_interval), remaining)
            self._sleep_for_poll_interval(interval, stop_event)
            remaining = min(remaining - interval, deadline - time.monotonic())

        if self._is_cancelled(task_id, stop_event):
            return None
        logger.warning("Timeout waiting for JobSpy")
        if raise_on_failure:
            raise JobSpyTaskError("JobSpy scrape timed out", failure_class="timeout")
        return None

    def close(self):
        """Close the session and release resources."""
        self.session.close()
        logger.info("JobSpyClient session closed")
    
    def __enter__(self):
        """Context manager entry."""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()
        return False
