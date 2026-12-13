"""Validate the committed microservices stack in a disposable, isolated project."""

import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
from uuid import uuid4
from xml.etree import ElementTree


_ROOT = Path(__file__).resolve().parents[2]
_SUITE = "tests/integration/test_microservices_resume_flow.py"
_FILES = ("docker-compose.yml", "docker-compose.microservices.yml", "docker-compose.web.yml",
          "docker-compose.e2e.yml")
_RUNTIME = "jobscout-e2e-runtime:latest"
_EXPECTED = {
    "test_resume_upload_completes_then_matching_completes",
    "test_matching_flow_triggers_email_notifications",
    "test_candidate_preferences_round_trip_updates_matching_behavior",
    "test_preference_cross_encoder_reranking_emits_detail_codes",
    "test_resume_upload_failure_becomes_terminal_not_infinite_poll",
    "test_notification_settings_round_trip_and_email_test_delivery",
}

# The existing fixture cleans its project before starting. Replace its defaults
# in the isolated pytest process only, before any fixture can run.
_RUN_SUITE = """
import os, pytest, sys
from tests.integration import test_microservices_resume_flow as suite
suite.E2E_COMPOSE_PROJECT_NAME = os.environ["COMPOSE_PROJECT_NAME"]
suite.E2E_CONTAINER_NAMES = {key: os.environ[key] for key in suite.E2E_CONTAINER_NAMES}
raise SystemExit(pytest.main(sys.argv[1:]))
"""


def _docker_result(name: str, status: str, message: str) -> dict[str, str]:
    return {"check": f"docker.{name}", "status": status, "message": message}


def _docker_environment(project: str) -> dict[str, str]:
    keep = {"PATH", "HOME", "USER", "TMPDIR", "SYSTEMROOT", "DOCKER_HOST", "DOCKER_CONTEXT",
            "DOCKER_CONFIG", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH", "XDG_RUNTIME_DIR"}
    return {
        **{key: value for key, value in os.environ.items() if key in keep},
        "COMPOSE_PROJECT_NAME": project,
        "JOBSCOUT_ENV": "test", "AUTH_MODE": "dev-bypass",
        "PYTHON_DOTENV_DISABLED": "1", "COMPOSE_DISABLE_ENV_FILE": "1",
        "JOBSCOUT_E2E_BUILD_IMAGES": "1", "JOBSCOUT_DOCKER_AUTO_CLEANUP": "0",
        "JOBSPY_API_TOKEN": "jobscout-e2e-internal-token",
        "NOTIFICATION_WORKER_METRICS_PORT": "0",
    }


def _e2e_snapshot(root: Path, env: dict[str, str]) -> None:
    """Never copy the checkout's credentials, local changes or untracked fixtures."""
    archive = root / "source.tar"
    with archive.open("wb") as out:
        subprocess.run(
            ["git", "archive", "HEAD", *_FILES, "docker-compose.base.yml", "Dockerfile",
             ".dockerignore", "README.md", "pyproject.toml", "uv.lock", "config.yaml",
             "core", "database", "migrations", "etl", "notification", "services",
             "web/backend", "web/shared", "web/frontend/Dockerfile", "tests"],
            cwd=_ROOT, env=env, check=True, stdout=out, stderr=subprocess.DEVNULL, timeout=30,
        )
    with tarfile.open(archive) as source:
        for member in source:
            if member.isfile() and not Path(member.name).name.startswith(".env"):
                source.extract(member, root, filter="data")
    archive.unlink()
    project = env["COMPOSE_PROJECT_NAME"]
    for filename in (*_FILES, "docker-compose.base.yml"):
        path = root / filename
        text = path.read_text(encoding="utf-8")
        for key in re.findall(r"\$\{([A-Z_]+_CONTAINER_NAME):", text):
            env[key] = project + "-" + key.removesuffix("_CONTAINER_NAME").lower().replace("_", "-")
        if filename == "docker-compose.e2e.yml":
            path.write_text(text.replace(_RUNTIME, f"{project}:latest"), encoding="utf-8")
    # Verify the merged configuration really resets both env_file inputs.
    (root / ".env").write_text("VALIDATION_ENV_CANARY=1\n", encoding="utf-8")
    (root / ".env.ops").write_text("VALIDATION_OPS_CANARY=1\n", encoding="utf-8")


def _docker_command(
    args: list[str], root: Path, env: dict[str, str], timeout: int,
) -> subprocess.CompletedProcess[str]:
    if args[0] == sys.executable and os.name == "posix":
        # A build can outlive pytest. Stop its private process group before
        # cleaning up the isolated project on timeout or interruption.
        with subprocess.Popen(
            args, cwd=root, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True,
        ) as child:
            try:
                return subprocess.CompletedProcess(args, child.wait(timeout=timeout))
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                raise
    return subprocess.run(
        args, cwd=root, env=env, capture_output=True, text=True, errors="replace",
        timeout=timeout, check=False,
    )


def _e2e_config_safe(output: str, project: str) -> bool:
    config = json.loads(output)
    services = config["services"]
    if config["name"] != project or services["db-migrate"]["image"] != f"{project}:latest":
        return False
    for service in services.values():
        if not service.get("container_name", "").startswith(project + "-"):
            return False
        variables = service.get("environment", {})
        if {"VALIDATION_ENV_CANARY", "VALIDATION_OPS_CANARY", "JOBSCOUT_OPS_DISCORD_WEBHOOK_URL"} & variables.keys():
            return False
        if any(value and value != "mock-key" for key, value in variables.items() if key.endswith("_API_KEY")):
            return False
    return (
        services["orchestrator"]["environment"].get("DISABLE_SCRAPER") == "1"
        and services["web-backend"]["environment"].get("ETL_LLM_BASE_URL") == "http://mock-llm:8090/v1"
        and "notification-worker" in services and "mock-llm" in services
    )


def _e2e_junit_result(path: Path, exit_code: int) -> dict[str, str]:
    try:
        cases = ElementTree.parse(path).findall(".//testcase")
    except (OSError, ElementTree.ParseError):
        return _docker_result("e2e", "fail", "The E2E run did not produce a readable JUnit report.")
    if exit_code or any(case.find("failure") is not None or case.find("error") is not None for case in cases):
        return _docker_result("e2e", "fail", "The microservices E2E run failed.")
    if len(cases) != len(_EXPECTED) or {case.get("name") for case in cases} != _EXPECTED:
        return _docker_result("e2e", "fail", "The report did not contain all six expected E2E tests.")
    if any(case.find("skipped") is not None for case in cases):
        return _docker_result("e2e", "blocked", "One or more microservices tests were skipped.")
    return _docker_result("e2e", "pass", "All six microservices tests passed against the committed snapshot.")


def _run_isolated_e2e(root: Path, env: dict[str, str], compose: list[str]) -> dict[str, str]:
    report = root / "e2e.xml"
    try:
        completed = _docker_command(
            [sys.executable, "-c", _RUN_SUITE, _SUITE, "-q", f"--junitxml={report}"],
            root, env, 2700,
        )
        return _e2e_junit_result(report, completed.returncode)
    except (OSError, subprocess.TimeoutExpired):
        return _docker_result("e2e", "fail", "The isolated E2E run could not finish in 45 minutes.")
    finally:
        # The fixture also cleans up on success. Cover interrupted runs without
        # pruning other projects or any shared image or build cache.
        _docker_command([*compose, "down", "-v"], root, env, 120).check_returncode()
        image = _docker_command(["docker", "image", "rm", env["COMPOSE_PROJECT_NAME"] + ":latest"], root, env, 30)
        if image.returncode and "No such image" not in image.stderr:
            image.check_returncode()


def run() -> list[dict[str, str]]:
    project = "jobscout-validation-" + uuid4().hex[:12]
    env = _docker_environment(project)
    try:
        available = _docker_command(["docker", "version"], _ROOT, env, 5).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        available = False
    checks = [_docker_result("daemon", "pass" if available else "blocked",
                             "Docker is responsive." if available else "Docker is unavailable or unresponsive.")]
    with TemporaryDirectory(prefix="jobscout-validation-") as temp:
        root = Path(temp)
        compose = ["docker", "compose", "-p", project]
        for name in _FILES:
            compose.extend(["-f", name])
        compose.extend(["--profile", "web"])
        try:
            _e2e_snapshot(root, env)
            result = _docker_command([*compose, "config", "--format", "json"], root, env, 15)
            safe = not result.returncode and _e2e_config_safe(result.stdout, project)
        except (OSError, subprocess.SubprocessError, tarfile.TarError, KeyError, TypeError, ValueError, AttributeError):
            safe = False
        checks.append(_docker_result(
            "compose", "pass" if safe else "fail",
            "Isolated E2E configuration verified." if safe else "Could not verify the isolated E2E configuration.",
        ))
        if not available or not safe:
            checks.append(_docker_result("e2e", "blocked", "Docker and an isolated configuration are required."))
        else:
            try:
                checks.append(_run_isolated_e2e(root, env, compose))
            except (OSError, subprocess.SubprocessError):
                checks.append(_docker_result("e2e", "fail", "Could not verify cleanup of the isolated stack."))
    return checks
