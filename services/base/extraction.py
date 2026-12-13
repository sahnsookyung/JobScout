"""
Extraction module - handles job and resume ETL.

This module provides extraction functionality for the extraction
microservice and shared extraction helpers used by the current runtime.
"""

import logging
import threading
from datetime import datetime, timezone
from typing import Optional

from core.app_context import AppContext
from core.llm.global_budget import GlobalLlmBudgetExceeded, GlobalLlmBudgetUnavailable
from core.llm.provider_chain import LLMProviderChainError, classify_llm_provider_error
from database.uow import job_uow
from etl.resume.loader import load_resume_with_parser
from database.models import SYSTEM_OWNER_ID, generate_file_fingerprint

logger = logging.getLogger(__name__)

_FAILURE_CATEGORIES = frozenset({
    "circuit_open", "connection_error", "daily_quota", "input_too_large", "invalid_auth",
    "invalid_request", "output_truncated", "provider_quota", "rate_limit", "schema_error",
    "server_error", "timeout", "unsupported_model", "endpoint_not_found",
})


class ProviderQuotaExceeded(RuntimeError):
    """Raised when the extraction provider reports a non-transient quota limit."""

    def __init__(self, message: str, *, reset_at: Optional[int] = None) -> None:
        super().__init__(message)
        self.reset_at = reset_at
        self.processed = 0


def _format_http_error(e: Exception) -> str:
    """Never include response text, request URLs or headers in diagnostics."""
    status = getattr(getattr(e, "response", None), "status_code", None)
    return f"HTTP {status}" if isinstance(status, int) and 100 <= status <= 599 else "N/A"


def _provider_quota_exhausted(e: Exception) -> bool:
    """Return True for provider quota failures that cannot recover in this batch."""
    return _provider_quota_reason(e) is not None


def _provider_quota_reason(e: Exception) -> Optional[str]:
    """Classify sensitive provider details locally before discarding them."""
    if isinstance(e, GlobalLlmBudgetExceeded):
        return "daily_quota"
    if isinstance(e, GlobalLlmBudgetUnavailable):
        return "provider_quota"

    response = getattr(e, 'response', None)
    status_code = getattr(response, 'status_code', None)
    if status_code != 429:
        return None

    try:
        response_text = str(response.text or "")
    except Exception:
        response_text = ""
    details = f"{response_text} {e}".lower()

    # Per-minute throttles can recover inside the retry loop. Daily/insufficient
    # quota cannot, so abort the batch and let stream-level retry/backoff own the
    # later retry.
    if any(marker in details for marker in ("per day", "daily", "tpd")):
        return "daily_quota"
    if any(marker in details for marker in ("insufficient_quota", "billing")):
        return "provider_quota"
    return None


def _mark_job_retryable(job_id: int, exc_type: str, exc_message: str) -> None:
    """Persist retryable failure state for backoff-based reprocessing."""
    category = exc_message if exc_message in _FAILURE_CATEGORIES else "unknown"
    try:
        with job_uow() as repo:
            repo.mark_extraction_retryable_failed(job_id, f"{exc_type}: {category}")
    except Exception as mark_err:
        logger.warning("Failed to mark job %s as retryable: %s", job_id, type(mark_err).__name__)


def _mark_job_failed(job_id: int, exc_type: str, exc_message: str) -> None:
    """Compatibility wrapper: failed extraction remains retryable."""
    _mark_job_retryable(job_id, exc_type, exc_message)


def _on_extraction_error(
    e: Exception,
    job_id: int,
    job_title: Optional[str],
    attempt: int,
    retry_intervals: list,
    wait_time: int,
    stop_event: threading.Event,
) -> bool:
    """Log a failed attempt and decide whether the retry loop should stop.

    Returns True if the caller should break out of the retry loop.
    """
    del job_title
    exc_type = type(e).__name__

    if isinstance(e, LLMProviderChainError):
        # The chain already tried its eligible providers; durable backoff owns retries.
        _mark_job_retryable(job_id, exc_type, e.error_category)
        logger.warning("Job extraction providers failed: job_id=%s", job_id)
        return True

    quota_reason = _provider_quota_reason(e)
    category = quota_reason or classify_llm_provider_error(e)
    _mark_job_retryable(job_id, exc_type, category)
    if quota_reason:
        logger.warning("Extraction quota exhausted: job_id=%s category=%s", job_id, quota_reason)
        raise ProviderQuotaExceeded(quota_reason, reset_at=getattr(e, "reset_at", None)) from None

    if category in {"invalid_auth", "unsupported_model", "endpoint_not_found", "provider_quota", "rate_limit"}:
        # Repeating this call in the batch would bypass provider-level backoff.
        logger.warning("Job extraction deferred: job_id=%s category=%s", job_id, category)
        return True

    if attempt == len(retry_intervals) - 1:
        logger.error(
            "Extraction retries exhausted: job_id=%s type=%s category=%s status=%s",
            job_id, exc_type, category, _format_http_error(e),
        )
        return True
    logger.warning(
        "Extraction attempt %d/%d failed: job_id=%s type=%s category=%s status=%s retry_in=%ds",
        attempt + 1, len(retry_intervals), job_id, exc_type, category, _format_http_error(e), wait_time,
    )
    return stop_event.wait(wait_time)


def _extract_single_job(
    ctx: AppContext,
    job_id: int,
    retry_intervals: list,
    stop_event: threading.Event,
) -> bool:
    """Extract a single job with retries. Returns True if successful."""
    job_title = None

    for attempt, wait_time in enumerate(retry_intervals):
        if stop_event.is_set():
            break

        try:
            with job_uow() as repo:
                job = repo.get_by_id(job_id)
                if job is None:
                    logger.warning("Job %s not found, may have been deleted", job_id)
                    return False
                repo.mark_extraction_in_progress(job_id)
                job_title = job.title
                ctx.job_etl_service.extract_one(repo, job)
            return True

        except Exception as e:
            if _on_extraction_error(e, job_id, job_title, attempt, retry_intervals, wait_time, stop_event):
                break

    return False


def _run_extraction_batch(
    ctx: AppContext,
    stop_event: threading.Event,
    limit: int = 200,
    *,
    job_ids: list[object] | None = None,
    description_recovery_run_id: str | None = None,
):
    """Run extraction batch with per-job transactions."""
    with job_uow() as repo:
        if job_ids:
            selected_job_ids = [
                j.id for j in repo.job_post.get_unextracted_jobs_by_ids(job_ids, limit=limit)
            ]
        elif description_recovery_run_id:
            selected_job_ids = [
                j.id for j in repo.job_post.get_unextracted_jobs_by_description_recovery_run(
                    description_recovery_run_id,
                    limit=limit,
                )
            ]
        else:
            selected_job_ids = [j.id for j in repo.get_unextracted_jobs(limit)]

    if selected_job_ids:
        logger.info("Found %d jobs needing extraction", len(selected_job_ids))
    else:
        logger.info("No jobs need extraction — all already processed")

    retry_intervals = [30, 60, 120]
    success_count = 0

    for index, job_id in enumerate(selected_job_ids):
        if stop_event.is_set():
            break

        try:
            if _extract_single_job(ctx, job_id, retry_intervals, stop_event):
                success_count += 1
        except ProviderQuotaExceeded as exc:
            exc.processed = success_count
            if exc.reset_at is not None:
                with job_uow() as repo:
                    repo.job_post.defer_extraction_until(
                        selected_job_ids[index:],
                        datetime.fromtimestamp(exc.reset_at, timezone.utc),
                    )
            raise

    logger.info(
        "Extraction batch completed: %d/%d jobs",
        success_count,
        len(selected_job_ids),
    )
    return success_count


def run_job_extraction(
    ctx: AppContext,
    stop_event: threading.Event,
    limit: int = 200,
    *,
    job_ids: list[object] | None = None,
    description_recovery_run_id: str | None = None,
) -> int:
    """
    Run job extraction - extract structured data from jobs.

    Args:
        ctx: Application context
        stop_event: Event to signal shutdown
        limit: Maximum jobs to process

    Returns:
        Number of jobs processed
    """
    return _run_extraction_batch(
        ctx,
        stop_event,
        limit,
        job_ids=job_ids,
        description_recovery_run_id=description_recovery_run_id,
    )
    

def run_resume_extraction(
    ctx: AppContext, 
    resume_file: str, 
    known_fingerprint: Optional[str] = None
) -> tuple[Optional[dict], str]:
    """
    Extract resume data from file.

    Args:
        ctx: Application context (unused - kept for API consistency)
        resume_file: Path to resume file
        known_fingerprint: Optional pre-computed fingerprint from raw file bytes.
                          If provided, skips re-computation for efficiency.

    Returns:
        Tuple of (resume_data, fingerprint)
    """
    del ctx  # Unused parameter - kept for API consistency
    logger.info("Extracting resume from %s", resume_file)

    # Use provided fingerprint OR compute from raw file bytes
    if known_fingerprint:
        fingerprint = known_fingerprint
    else:
        # Standalone usage - read file and hash raw bytes
        try:
            with open(resume_file, 'rb') as f:
                file_bytes = f.read()
            fingerprint = generate_file_fingerprint(file_bytes)
        except (FileNotFoundError, IOError, PermissionError):
            logger.exception("Failed to read resume file %s", resume_file)
            return None, ""

    # Load and parse resume with error handling
    try:
        resume_data = load_resume_with_parser(resume_file)
        if not resume_data:
            return None, fingerprint
    except (FileNotFoundError, IOError, PermissionError):
        logger.exception("Failed to read resume file %s", resume_file)
        return None, fingerprint
    except Exception:
        logger.exception("Failed to parse resume file %s", resume_file)
        return None, fingerprint

    return resume_data, fingerprint


def extract_resume(
    ctx: AppContext, 
    resume_file: str, 
    known_fingerprint: Optional[str] = None,
    force_re_extraction: bool = False,
    owner_id: str = "",
) -> tuple[bool, Optional[str]]:
    """
    Extract resume data (no embeddings).

    Args:
        ctx: Application context
        resume_file: Path to resume file
        known_fingerprint: Optional pre-computed fingerprint from raw file bytes.
                          If provided, skips re-computation for efficiency.

    Returns:
        Tuple of (extracted: bool, fingerprint: Optional[str])
    """
    logger.info(f"Extracting resume: {resume_file}")
    owner_id = owner_id or SYSTEM_OWNER_ID

    with job_uow() as repo:
        if force_re_extraction:
            extracted, fingerprint, _ = ctx.job_etl_service.process_resume(
                repo,
                resume_file,
                force_re_extraction=True,
                owner_id=owner_id,
            )
        else:
            extracted, fingerprint, _ = ctx.job_etl_service.extract_resume_stage(
                repo,
                resume_file,
                known_fingerprint,
                owner_id=owner_id,
            )

    return extracted, fingerprint
