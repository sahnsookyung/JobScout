"""A validation only passes after a positive acknowledgement."""

import json
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from rq.job import JobStatus

from core import operational_alerts
from scripts import validate_staging
from scripts.validation import discord


@pytest.mark.parametrize("args", [
    [], ["--live", "nvidia", "--candidate", "vendor/test"], ["--live", "nvidia", "--task", "review"],
    ["--live", "nvidia", "--site", "example"], ["--live", "auth", "--task", "resume", "--candidate", "vendor/test"],
])
def test_requires_unambiguous_opt_in(args: list[str]) -> None:
    with patch.object(validate_staging, "_run_checks") as checks, pytest.raises(SystemExit) as stopped:
        validate_staging.main(args)
    assert stopped.value.code == 2
    checks.assert_not_called()


def test_explicit_model_only_probes_the_selected_role(capsys: pytest.CaptureFixture) -> None:
    result = dict(check="candidate", status="fail", message="NVIDIA request failed (unsupported_model).")
    with (
        patch("scripts.validation.nvidia.validate_candidate", return_value=result) as candidate,
        patch("scripts.validation.nvidia.run") as all_models,
        patch.object(validate_staging, "_catalog_checks") as catalog,
    ):
        code = validate_staging.main(["--live", "nvidia", "--task", "resume", "--candidate", "vendor/test", "--json"])
    assert code == 1 and json.loads(capsys.readouterr().out) == [result]
    candidate.assert_called_once_with("vendor/test", "resume")
    all_models.assert_not_called()
    catalog.assert_not_called()


def test_cli_redacts_unexpected_diagnostics(capsys: pytest.CaptureFixture) -> None:
    with patch.object(validate_staging, "_run_checks", side_effect=RuntimeError("private staging credential")):
        assert validate_staging.main(["--live", "catalog", "--json"]) == 1
    output = capsys.readouterr()
    assert "private staging" not in output.out + output.err
    assert json.loads(output.out)[0]["status"] == "fail"


def test_live_auth_requires_visible_interactive_success() -> None:
    with patch.object(validate_staging.subprocess, "run", return_value=SimpleNamespace(returncode=2)) as proc:
        assert validate_staging.main(["--live", "auth"]) == 2
    assert proc.call_args.args[0] == ["node", "web/frontend/validation/hosted-auth.mjs"]


def test_probe_blocked_outside_staging(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JOBSCOUT_ENV", "production")
    with patch.object(discord.Redis, "from_url") as connect, patch.object(operational_alerts.requests, "post") as post:
        assert validate_staging.main(["--live", "discord"]) == 2
        assert operational_alerts.operator_delivery_probe() == "disabled"
    connect.assert_not_called()
    post.assert_not_called()


@pytest.mark.parametrize("outcome,code", [("accepted", 0), ("disabled", 2), ("retry_later", 1), (None, 1)])
def test_discord_probe_requires_worker_confirmation(
    monkeypatch: pytest.MonkeyPatch, outcome: str | None, code: int,
) -> None:
    monkeypatch.setenv("JOBSCOUT_ENV", "staging")
    monkeypatch.setenv("REDIS_URL", "redis://test.invalid")
    with patch.object(discord.Redis, "from_url"), patch.object(discord, "Queue") as queue:
        job = queue.return_value.enqueue.return_value
        job.get_status.return_value = JobStatus.FINISHED
        job.return_value = Mock(return_value=outcome)
        assert validate_staging.main(["--live", "discord"]) == code
    assert queue.return_value.enqueue.call_args.args == (operational_alerts.operator_delivery_probe,)


@pytest.mark.parametrize("status,outcome", [(204, "accepted"), (403, "refused"), (429, "retry_later")])
def test_discord_test_uses_one_labeled_message_and_no_retries(
    monkeypatch: pytest.MonkeyPatch, status: int, outcome: str,
) -> None:
    monkeypatch.setenv("JOBSCOUT_ENV", "staging")
    monkeypatch.setenv("JOBSCOUT_OPS_ALERTS_ENABLED", "true")
    monkeypatch.setenv("JOBSCOUT_OPS_DISCORD_WEBHOOK_URL", "https://discord.com/api/webhooks/123/fixture")
    with (
        patch("notification.runtime_config.get_notification_runtime_config", return_value=SimpleNamespace(dry_run=False)),
        patch.object(operational_alerts.requests, "post", return_value=Mock(status_code=status, headers={})) as post,
    ):
        assert operational_alerts.operator_delivery_probe() == outcome
    post.assert_called_once()
    assert "Staging notification test" in post.call_args.kwargs["json"]["content"]
