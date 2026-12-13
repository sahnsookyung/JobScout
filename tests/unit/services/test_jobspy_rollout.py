from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from core.config_loader import ScraperConfig
from core.scraper.jobspy_client import JobSpyClient
from services.orchestrator.main import _validate_enabled_jobspy_scrapers
from services.orchestrator.scrape_pipeline import ScrapePipelineService


def _service() -> ScrapePipelineService:
    return ScrapePipelineService(
        redis_url="redis://example",
        lock_ttl_seconds=60,
        retry_intervals=[1],
        extraction_limit=10,
        embedding_limit=10,
        embedding_max_batches=1,
        batch_stage_timeout_seconds=1,
        scraper_interval_hours=1,
        release_lock_lua="return 1",
        logger=Mock(),
    )


@pytest.mark.asyncio
async def test_disabled_scrapers_are_skipped_without_submission() -> None:
    disabled = ScraperConfig(
        site_type=["linkedin"],
        enabled=False,
        fetch_mode="jobspy_api",
    )
    enabled = ScraperConfig(
        site_type=["tokyodev"],
        enabled=True,
        fetch_mode="jobspy_api",
    )
    service = _service()
    service.scrape_single_scraper = AsyncMock(
        return_value={
            "scraper_id": "tokyodev",
            "jobs_scraped": 0,
            "jobs_imported": 0,
            "ingest_failed": 0,
            "ingest_errors": [],
            "error": None,
        }
    )
    ctx = SimpleNamespace(config=SimpleNamespace(scrapers=[disabled, enabled]))

    result = await service.run_all_scrapers(ctx, AsyncMock())

    assert result["results_by_scraper"][0]["skipped"] is True
    service.scrape_single_scraper.assert_awaited_once()


def test_enabled_jobspy_sources_require_url_and_token() -> None:
    scraper = ScraperConfig(
        site_type=["tokyodev"],
        enabled=True,
        fetch_mode="jobspy_api",
    )
    missing = SimpleNamespace(
        config=SimpleNamespace(scrapers=[scraper], jobspy=None)
    )
    with pytest.raises(RuntimeError, match="JOBSPY_URL and JOBSPY_API_TOKEN"):
        _validate_enabled_jobspy_scrapers(missing)

    configured = SimpleNamespace(
        config=SimpleNamespace(
            scrapers=[scraper],
            jobspy=SimpleNamespace(url="http://jobspy:8000", api_token="token"),
        )
    )
    _validate_enabled_jobspy_scrapers(configured)


@pytest.mark.asyncio
async def test_one_failed_site_does_not_discard_other_imports_or_leak_details(caplog) -> None:
    cfg = ScraperConfig(site_type=["tokyodev", "japandev"], search_term="engineer")
    redis = AsyncMock()
    with (
        JobSpyClient() as client,
        patch("services.orchestrator.scrape_pipeline.report_incident") as report,
        patch("services.orchestrator.scrape_pipeline._ingest_scraped_job") as ingest,
    ):
        client.submit_scrape = Mock(side_effect=["first", "second"])
        client._poll_status = Mock(side_effect=[
            {"status": "failed", "error": "429 for private-url", "retry_after_seconds": 8},
            {"status": "completed", "data": [{"title": "Engineer", "company_name": "Acme"}]},
        ])
        ctx = SimpleNamespace(config=SimpleNamespace(scrapers=[cfg]), jobspy_client=client)
        result = await _service().run_all_scrapers(ctx, redis)

    assert cfg.site_type == ["tokyodev", "japandev"]
    assert [call.args[0].site_type for call in client.submit_scrape.call_args_list] == [
        ["tokyodev"], ["japandev"],
    ]
    assert result["outcome"] == "partial_failure"
    assert result["total_scraped"] == result["total_jobs"] == 1
    assert result["results_by_scraper"][0]["failure_class"] == "rate_limited"
    assert "private-url" not in str(result) + caplog.text + str(redis.hset.await_args_list)
    assert [call.kwargs["mapping"]["state"] for call in redis.hset.await_args_list] == [
        "running", "failed", "running", "idle",
    ]
    ingest.assert_called_once_with(ctx, {"title": "Engineer", "company_name": "Acme"}, "japandev")
    report.assert_called_once_with("scraper", "rate_limited", provider="jobspy", retry_after_seconds=8)


@pytest.mark.asyncio
async def test_empty_success_reports_no_incident() -> None:
    client = Mock()
    client.wait_for_result.return_value = []
    cfg = ScraperConfig(site_type=["tokyodev"])
    ctx = SimpleNamespace(config=SimpleNamespace(scrapers=[cfg]), jobspy_client=client)
    with patch("services.orchestrator.scrape_pipeline.report_incident") as report:
        result = await _service().run_all_scrapers(ctx, AsyncMock())
    assert result["outcome"] == "empty"
    assert result["errors"] == []
    report.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("mixed", [False, True])
async def test_scraper_counts_only_usable_records(mixed: bool) -> None:
    valid = {"title": "Engineer", "company_name": "Acme"}
    rows = [{}, None, {"title": "   ", "company_name": "Acme"}, {"title": "Engineer"}]
    if mixed:
        rows.insert(2, valid)
    cfg = ScraperConfig(site_type=["tokyodev"])
    with (
        JobSpyClient() as client,
        patch("services.orchestrator.scrape_pipeline.report_incident") as report,
        patch("services.orchestrator.scrape_pipeline._ingest_scraped_job") as ingest,
    ):
        client.submit_scrape = Mock(return_value="task")
        client._poll_status = Mock(return_value={"status": "completed", "data": rows})
        ctx = SimpleNamespace(config=SimpleNamespace(scrapers=[cfg]), jobspy_client=client)
        result = await _service().run_all_scrapers(ctx, AsyncMock())
    assert result["total_scraped"] == len(rows)
    assert result["total_jobs"] == (1 if mixed else 0)
    assert result["outcome"] == ("partial_failure" if mixed else "failed")
    assert result["results_by_scraper"][0]["ingest_failed"] == 4
    report.assert_called_once_with("scraper", "invalid_response", provider="jobspy", retry_after_seconds=None)
    if mixed:
        ingest.assert_called_once_with(ctx, valid, "tokyodev")
    else:
        ingest.assert_not_called()
