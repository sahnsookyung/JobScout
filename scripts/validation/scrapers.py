"""Opt-in live samples. Never import jobs, touch customer data, or print provider text."""

import os
import re
from typing import Any
from urllib.parse import urlsplit

from tenacity import stop_after_attempt

from core.config_loader import JobSpyConfig, ScraperConfig, load_config_data
from core.scraper.jobspy_client import (
    JobSpyClient,
    has_required_job_fields,
    iter_scraper_sites,
    jobspy_failure_message,
)
from etl import external_seed_fetcher as seed


def _scraper_result(check: str, status: str, message: str) -> dict[str, str]:
    return {"check": check, "status": status, "message": message}


def _valid_job_link(value: object) -> bool:
    if not isinstance(value, str) or any(char.isspace() for char in value):
        return False
    try:
        url = urlsplit(value)
        return bool(
            url.scheme in {"http", "https"} and url.hostname
            and url.username is None and url.password is None
        )
    except ValueError:
        return False


def _validate_sample_jobs(check: str, jobs: list[dict[str, Any]]) -> dict[str, str]:
    if not jobs:
        return _scraper_result(check, "fail", "The live search returned no jobs. Check the filters and parser.")
    if len(jobs) > 1:
        return _scraper_result(check, "fail", "The scraper exceeded the requested one-job sample.")
    job = jobs[0]
    if not has_required_job_fields(job):
        return _scraper_result(check, "fail", "The sample lacks a usable title or company name.")
    if not _valid_job_link(job.get("job_url")):
        return _scraper_result(check, "fail", "The sample lacks a valid posting URL.")
    if job.get("description") is not None and not isinstance(job["description"], str):
        return _scraper_result(check, "fail", "The posting description has an unexpected type.")
    return _scraper_result(check, "pass", "Received one usable job. Nothing was imported.")


def _check_jobspy_site(
    check: str, scraper: ScraperConfig, settings: dict[str, Any] | None,
) -> dict[str, str]:
    if not settings or not settings.get("url"):
        return _scraper_result(check, "blocked", "JobSpy is not configured.")
    config = JobSpyConfig.model_validate(settings)
    if not config.url.strip() or not (config.api_token or "").strip():
        return _scraper_result(check, "blocked", "Configure JOBSPY_URL and JOBSPY_API_TOKEN.")
    timeout = min(scraper.request_timeout or config.request_timeout_seconds, 45)
    if min(timeout, config.job_timeout_seconds, scraper.results_wanted) < 1:
        return _scraper_result(check, "blocked", "JobSpy timeouts and the result limit must be positive.")
    sample = scraper.model_copy(update={"results_wanted": 1, "request_timeout": timeout})
    try:
        with JobSpyClient(
            base_url=config.url, api_token=config.api_token,
            request_timeout_seconds=timeout, job_timeout_seconds=min(config.job_timeout_seconds, 60),
            poll_interval_seconds=max(1, min(config.poll_interval_seconds, 10)),
        ) as client:
            # Submit only once, even on a connect timeout. Status polls are read-only.
            submit_once = JobSpyClient.submit_scrape.retry_with(stop=stop_after_attempt(1))
            task_id = submit_once(client, sample)
            if not task_id:
                return _scraper_result(check, "fail", "JobSpy did not return a task identifier.")
            jobs = client.wait_for_result(task_id, raise_on_failure=True)
    except Exception as exc:
        return _scraper_result(check, "fail", jobspy_failure_message(exc))
    return _validate_sample_jobs(check, jobs or [])


def _check_seed_site(check: str, site: str) -> dict[str, str]:
    config = seed.get_external_seed_fetcher_config()
    if config.policy_disabled_reason:
        return _scraper_result(check, "blocked", "Deployment policy disables external seed fetching.")
    if not config.enabled or not config.configured or site not in config.sources:
        return _scraper_result(check, "blocked", "This external source is disabled or not configured.")
    # Reuse normal daily and source quotas. Use the local cooldown, never a customer tenant.
    try:
        redis = seed._redis_or_error()
        if redis is None:
            return _scraper_result(check, "blocked", "Redis is required to verify the external fetch budget.")
        remaining, _ = seed._reserve_budget(redis, tenant_id=None, source=site, config=config)
    except seed.ExternalSeedFetchError:
        return _scraper_result(check, "blocked", "The external fetch budget is exhausted or unavailable.")
    if remaining is None:
        return _scraper_result(check, "blocked", "The external source is in its cooldown period.")
    try:
        result = seed.ExternalSeedFetcherClient(config).fetch_source(site, limit=1)
    except seed.ExternalSeedFetchError as exc:
        if exc.status_code == 429:
            return _scraper_result(check, "blocked", "The external worker is rate limited.")
        return _scraper_result(check, "fail", "The signed worker request or response validation failed.")
    if result.skipped_count or result.warnings:
        return _scraper_result(check, "fail", "The external parser skipped jobs or reported warnings.")
    return _validate_sample_jobs(check, [job.as_payload() for job in result.jobs])


def run(sites: list[str]) -> list[dict[str, str]]:
    """Check only explicitly selected sites. Use seed:<name> for the external worker."""
    if not sites:
        return [_scraper_result("scrapers", "blocked", "Select at least one configured site with --site.")]
    if os.getenv("DISABLE_SCRAPER", "").strip().lower() in {"1", "true", "yes", "on"}:
        return [_scraper_result("scrapers", "blocked", "Scraping is disabled by DISABLE_SCRAPER.")]
    try:
        raw = load_config_data()
        sources = list(iter_scraper_sites(ScraperConfig.model_validate(row) for row in raw.get("scrapers", [])))
    except Exception:
        return [_scraper_result("scrapers", "blocked", "Could not load scraper configuration.")]

    results: dict[str, dict[str, str]] = {}
    for position, selected in enumerate(dict.fromkeys(item.strip().lower() for item in sites), start=1):
        site = selected.removeprefix("seed:")
        source = next((row for row in sources if row.site_type == [site]), None)
        configured_mode = (source.fetch_mode or source.options.get("fetch_mode")) if source else None
        use_worker = selected.startswith("seed:") or configured_mode == "seed_website"
        if not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", site) or (
            not source and not (use_worker and site in seed.ALLOWED_SOURCES)
        ):
            key = f"scrapers.selection.{position}"
            results[key] = _scraper_result(key, "blocked", "Unknown site. Select a configured scraper.")
            continue
        mode = "seed" if use_worker else "jobspy"
        key = f"scrapers.{mode}.{site}"
        if key in results:
            continue
        try:
            if source and not source.enabled:
                results[key] = _scraper_result(key, "blocked", "This source is disabled in configuration.")
            elif use_worker:
                results[key] = _check_seed_site(key, site)
            elif source and configured_mode in (None, "jobspy_api"):
                results[key] = _check_jobspy_site(key, source, raw.get("jobspy"))
            else:
                results[key] = _scraper_result(key, "skip", "This source does not use a supported scraper.")
        except Exception:
            results[key] = _scraper_result(key, "fail", "Could not validate this source. Check its configuration.")
    return list(results.values())
