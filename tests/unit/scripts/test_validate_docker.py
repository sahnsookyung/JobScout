"""Exercise Docker preflight, isolation and result verification without a daemon."""

import ast
import json
from pathlib import Path
import subprocess
import sys
from unittest.mock import Mock

import pytest

from scripts.validation import docker


def _fake_compose_output(project: str, leak: str = "") -> str:
    services = {
        "db-migrate": {"image": project + ":latest"},
        "mock-llm": {},
        "web-backend": {"environment": {"ETL_LLM_BASE_URL": "http://mock-llm:8090/v1"}},
        "orchestrator": {"environment": {"DISABLE_SCRAPER": "1"}},
        "notification-worker": {"environment": {leak: "private-value"} if leak else {}},
    }
    for name, service in services.items():
        service["container_name"] = project + "-" + name
    return json.dumps({"name": project, "services": services})


def _write_validation_report(path: Path, names: set[str], child: str = "") -> None:
    cases = "".join(f'<testcase name="{name}">{child}</testcase>' for name in names)
    path.write_text(f"<testsuites><testsuite>{cases}</testsuite></testsuites>", encoding="utf-8")


@pytest.fixture
def _docker_harness(monkeypatch: pytest.MonkeyPatch) -> Mock:
    options = Mock(daemon=True, leak="", timeout=False, cleanup_failure=False)

    def _command_result(
        args: list[str], root: Path, env: dict[str, str], timeout: int,
    ) -> subprocess.CompletedProcess[str]:
        if args == ["docker", "version"]:
            assert timeout <= 5
            if not options.daemon:
                raise subprocess.TimeoutExpired(args, timeout)
        if "config" in args:
            assert root != docker._ROOT
            assert args[-3:] == ["config", "--format", "json"]
            config = _fake_compose_output(env["COMPOSE_PROJECT_NAME"], options.leak)
            return subprocess.CompletedProcess(args, 0, stdout=config)
        if args[0] == sys.executable:
            assert docker._SUITE in args
            if options.timeout:
                raise subprocess.TimeoutExpired(args, timeout, stderr="private-value")
            _write_validation_report(root / "e2e.xml", docker._EXPECTED)
        if "down" in args and options.cleanup_failure:
            return subprocess.CompletedProcess(args, 1, stderr="private-value")
        return subprocess.CompletedProcess(args, 0)

    options.command = Mock(side_effect=_command_result)
    monkeypatch.setattr(docker, "_docker_command", options.command)
    monkeypatch.setattr(docker, "_e2e_snapshot", Mock())
    return options


def test_e2e_docker_daemon_failure_blocks_tests(_docker_harness: Mock) -> None:
    _docker_harness.daemon = False
    checks = docker.run()
    assert [item["status"] for item in checks] == ["blocked", "pass", "blocked"]
    assert _docker_harness.command.call_count == 2


@pytest.mark.parametrize("key", [
    "VALIDATION_ENV_CANARY", "VALIDATION_OPS_CANARY", "JOBSCOUT_OPS_DISCORD_WEBHOOK_URL", "REAL_API_KEY",
])
def test_e2e_docker_config_blocks_leaks(_docker_harness: Mock, key: str) -> None:
    _docker_harness.leak = key
    checks = docker.run()
    assert [item["status"] for item in checks] == ["pass", "fail", "blocked"]
    assert _docker_harness.command.call_count == 2
    assert "private-value" not in str(checks)


def test_e2e_docker_runs_six_tests(_docker_harness: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("DATABASE_URL", "JOBSCOUT_OPS_DISCORD_WEBHOOK_URL", "PYTEST_ADDOPTS", "NVIDIA_API_KEY"):
        monkeypatch.setenv(key, "private-value")
    checks = docker.run()
    assert [item["status"] for item in checks] == ["pass", "pass", "pass"]
    calls = _docker_harness.command.call_args_list
    env = calls[2].args[2]
    assert "private-value" not in env.values()
    assert env["JOBSCOUT_DOCKER_AUTO_CLEANUP"] == "0"
    assert env["COMPOSE_PROJECT_NAME"].startswith("jobscout-validation-")
    assert calls[2].args[0][0] == sys.executable
    assert "--junitxml=" in calls[2].args[0][-1]


def test_e2e_six_case_manifest_matches_repository() -> None:
    suite = ast.parse((docker._ROOT / docker._SUITE).read_text(encoding="utf-8"))
    names = {node.name for node in suite.body if isinstance(node, ast.FunctionDef) and node.name.startswith("test_")}
    assert names == docker._EXPECTED
    assert len(names) == 6


@pytest.mark.parametrize(("child", "exit_code", "status"), [
    ("<skipped/>", 0, "blocked"), ("<failure/>", 0, "fail"), ("<error/>", 0, "fail"), ("", 1, "fail"),
])
def test_e2e_docker_checks_actual_junit_results(
    tmp_path: Path, child: str, exit_code: int, status: str,
) -> None:
    report = tmp_path / "e2e.xml"
    assert docker._e2e_junit_result(report, 0)["status"] == "fail"
    _write_validation_report(report, set())
    assert docker._e2e_junit_result(report, 0)["status"] == "fail"
    _write_validation_report(report, docker._EXPECTED, child)
    assert docker._e2e_junit_result(report, exit_code)["status"] == status


def test_e2e_docker_timeout_cleans_only_isolated_stack(_docker_harness: Mock) -> None:
    _docker_harness.timeout = True
    checks = docker.run()
    assert checks[-1]["status"] == "fail"
    calls = _docker_harness.command.call_args_list
    project = calls[2].args[2]["COMPOSE_PROJECT_NAME"]
    teardown = calls[-2].args[0]
    assert teardown[:4] == ["docker", "compose", "-p", project]
    assert teardown[-2:] == ["down", "-v"]
    assert calls[-1].args[0] == ["docker", "image", "rm", project + ":latest"]
    assert "prune" not in str(calls) and "private-value" not in str(checks)


def test_e2e_docker_cleanup_failure_is_visible(_docker_harness: Mock) -> None:
    _docker_harness.cleanup_failure = True
    checks = docker.run()
    assert checks[-1]["status"] == "fail"
    assert "cleanup" in checks[-1]["message"] and "private-value" not in str(checks)
