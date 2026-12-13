"""Exercise live validation entirely through mocked transports and budgets."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests

from scripts.validation import scrapers


_JOB = {
    "title": "Private title",
    "company_name": "Private company",
    "job_url": "https://www.tokyodev.com/jobs/123",
    "source_job_id": "123",
}


@pytest.fixture
def _mock_live_scraper(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    monkeypatch.delenv("DISABLE_SCRAPER", raising=False)
    monkeypatch.setenv("JOBSCOUT_ENV", "development")
    monkeypatch.setenv("JOBSCOUT_EXTERNAL_SEED_FETCHER_URL", "https://worker.invalid/fetch")
    monkeypatch.setenv("JOBSCOUT_EXTERNAL_SEED_FETCHER_SECRET", "private-key")
    monkeypatch.setenv("JOBSCOUT_EXTERNAL_SEED_FETCHER_ENABLED", "true")
    monkeypatch.setenv("JOBSCOUT_EXTERNAL_SEED_FETCHER_SOURCES", "tokyodev")
    raw = {
        "scrapers": [
            {"site_type": ["tokyodev", "japandev"], "fetch_mode": "jobspy_api", "request_timeout": 300},
            {"site_type": ["indeed"], "enabled": False},
        ],
        "jobspy": {"url": "https://jobspy.invalid", "api_token": "private-token"},
    }
    monkeypatch.setattr(scrapers, "load_config_data", lambda: raw)
    submit = Mock(return_value=Mock(status_code=200))
    submit.return_value.json.return_value = {"task_id": "private-task"}
    poll = Mock(return_value=Mock(status_code=200))
    poll.return_value.json.return_value = {"status": "completed", "data": [_JOB]}
    monkeypatch.setattr(requests.Session, "post", submit)
    monkeypatch.setattr(requests.Session, "get", poll)
    monkeypatch.setattr(requests.Session, "send", Mock(side_effect=AssertionError("unexpected request")))
    reserve = Mock(return_value=(0, "reserved"))
    fetch = Mock(return_value=Mock(status_code=200))
    fetch.return_value.iter_content.return_value = []
    monkeypatch.setattr(scrapers.seed, "_redis_or_error", Mock(return_value=Mock()))
    monkeypatch.setattr(scrapers.seed, "_reserve_budget", reserve)
    monkeypatch.setattr(requests, "post", fetch)
    monkeypatch.setattr(scrapers.seed, "_import_jobs", Mock(side_effect=AssertionError("unexpected import")))
    return SimpleNamespace(raw=raw, submit=submit, poll=poll, reserve=reserve, fetch=fetch)


def test_live_scrape_requires_selected_enabled_site(
    _mock_live_scraper: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _mock_live_scraper
    assert scrapers.run([])[0]["status"] == "blocked"
    assert scrapers.run(["indeed"])[0]["status"] == "blocked"
    assert "private" not in str(scrapers.run(["https://private.invalid"]))
    monkeypatch.setenv("DISABLE_SCRAPER", "1")
    assert scrapers.run(["tokyodev"])[0]["status"] == "blocked"
    monkeypatch.delenv("DISABLE_SCRAPER")
    del fake.raw["jobspy"]["api_token"]
    assert scrapers.run(["tokyodev"])[0]["status"] == "blocked"
    fake.submit.assert_not_called()
    fake.fetch.assert_not_called()


def test_validation_skips_unsupported_adapters(_mock_live_scraper: SimpleNamespace) -> None:
    fake = _mock_live_scraper
    fake.raw["scrapers"].append({"site_type": ["custom"], "options": {"fetch_mode": "ats_api"}})
    assert scrapers.run(["custom"])[0]["status"] == "skip"
    fake.submit.assert_not_called()
    fake.fetch.assert_not_called()


def test_jobspy_validation_one_bounded_submit(_mock_live_scraper: SimpleNamespace) -> None:
    fake = _mock_live_scraper
    results = scrapers.run([" JapanDev ", "japandev"])
    assert len(results) == 1 and results[0]["status"] == "pass"
    assert "private" not in str(results).lower()
    fake.submit.assert_called_once()
    fake.poll.assert_called_once()
    payload = fake.submit.call_args.kwargs["json"]
    assert payload["site_type"] == ["japandev"]
    assert payload["results_wanted"] == 1
    assert payload["request_timeout"] == fake.submit.call_args.kwargs["timeout"] == 45
    assert fake.raw["scrapers"][0]["request_timeout"] == 300
    fake.fetch.assert_not_called()


@pytest.mark.parametrize("data", [
    [], None, {}, [None], [{"company_name": "private"}], [{**_JOB, "title": " "}],
    [{**_JOB, "job_url": "javascript:void(0)"}], [{**_JOB, "description": {}}], [_JOB, _JOB],
])
def test_jobspy_validation_rejects_drift_or_empty(
    _mock_live_scraper: SimpleNamespace, data: object,
) -> None:
    _mock_live_scraper.poll.return_value.json.return_value = {"status": "completed", "data": data}
    result = scrapers.run(["tokyodev"])[0]
    assert result["status"] == "fail"
    assert "private" not in str(result).lower()


def test_jobspy_validation_hides_transport_error(_mock_live_scraper: SimpleNamespace) -> None:
    fake = _mock_live_scraper
    fake.submit.side_effect = requests.ConnectTimeout("private-token")
    result = scrapers.run(["tokyodev"])[0]
    assert result["status"] == "fail"
    assert "private-token" not in str(result)
    fake.submit.assert_called_once()
    fake.poll.assert_not_called()


def test_seed_validation_reserves_budget_without_import(_mock_live_scraper: SimpleNamespace) -> None:
    fake = _mock_live_scraper
    payload = {
        "schema_version": 1, "source": "tokyodev", "jobs": [_JOB],
        "upstream_url": "https://www.tokyodev.com/jobs",
    }
    fake.fetch.return_value.iter_content.return_value = [json.dumps(payload).encode()]
    results = scrapers.run(["seed:tokyodev", "seed:tokyodev"])
    assert len(results) == 1 and results[0]["status"] == "pass"
    assert "private" not in str(results).lower()
    fake.reserve.assert_called_once()
    assert fake.reserve.call_args.kwargs["tenant_id"] is None
    fake.fetch.assert_called_once()
    assert json.loads(fake.fetch.call_args.kwargs["data"])["limit"] == 1
    assert fake.fetch.call_args.kwargs["allow_redirects"] is False
    scrapers.seed._import_jobs.assert_not_called()
    fake.submit.assert_not_called()


def test_seed_validation_rejects_drift(_mock_live_scraper: SimpleNamespace) -> None:
    _mock_live_scraper.fetch.return_value.iter_content.return_value = [b'{"schema_version": 8, "private": true}']
    result = scrapers.run(["seed:tokyodev"])[0]
    assert result["status"] == "fail"
    assert "private" not in str(result)


def test_seed_validation_blocks_on_policy_or_budget(
    _mock_live_scraper: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _mock_live_scraper
    monkeypatch.setenv("JOBSCOUT_ENV", "production")
    assert scrapers.run(["seed:tokyodev"])[0]["status"] == "blocked"
    fake.reserve.assert_not_called()
    monkeypatch.setenv("JOBSCOUT_ENV", "development")
    fake.reserve.return_value = (None, "cooldown")
    assert scrapers.run(["seed:tokyodev"])[0]["status"] == "blocked"
    monkeypatch.setattr(scrapers.seed, "_redis_or_error", lambda: None)
    assert scrapers.run(["seed:tokyodev"])[0]["status"] == "blocked"
    fake.fetch.assert_not_called()
