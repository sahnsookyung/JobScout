"""Local deployment defaults and startup orchestration, using no live services."""

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("stack", ["base", "web", "microservices", "test"])
def test_compose_ports_are_local(stack: str) -> None:
    path = ROOT / f"docker-compose.{stack}.yml"
    for service in yaml.safe_load(path.read_text())["services"].values():
        for published in service.get("ports", []):
            assert published.startswith("127.0.0.1:")


def test_bootstrap_only_receives_scoped_credentials() -> None:
    services = yaml.safe_load((ROOT / "docker-compose.microservices.yml").read_text())["services"]
    bootstrap = services["scorer-model-bootstrap"]
    assert "env_file" not in bootstrap
    assert "HF_TOKEN=${HF_TOKEN:-}" in bootstrap["environment"]
    for service in services.values():
        if "env_file" in service:
            assert "HF_TOKEN=" in service["environment"]

    infrastructure = yaml.safe_load((ROOT / "docker-compose.base.yml").read_text())["services"]
    assert "env_file" not in infrastructure["db-migrate"]
    assert "$${REDIS_PASSWORD}" in infrastructure["redis"]["healthcheck"]["test"][-1]


def test_scorer_image_has_its_model_dependencies() -> None:
    dockerfile = (ROOT / "services/scorer_matcher/Dockerfile").read_text()
    assert "--group fit-models" in dockerfile
    assert "--torch-backend cpu" in dockerfile
    assert dockerfile.rindex("uv sync") < dockerfile.rindex("uv pip install")


def test_dev_web_start_includes_all_overlay_definitions(tmp_path: Path) -> None:
    scripts = tmp_path / "scripts/setup_local_env"
    scripts.mkdir(parents=True)
    start = shutil.copy(ROOT / "scripts/setup_local_env/start.sh", scripts)
    for file in ROOT.glob("docker-compose*.yml"):
        shutil.copy(file, tmp_path)
    for name in ("docker", "uv", "curl"):
        stub = tmp_path / name
        stub.write_text('#!/bin/sh\necho "$0 $*" >> "$CALLS"\n')
        stub.chmod(0o700)

    calls = tmp_path / "calls"
    subprocess.run(
        ["bash", str(start), "--dev", "--web-app"],
        cwd=tmp_path,
        env={"PATH": f"{tmp_path}:/usr/bin:/bin", "CALLS": str(calls)},
        check=True,
        timeout=10,
        capture_output=True,
    )
    commands = calls.read_text()
    compose = next(line for line in commands.splitlines() if "up -d" in line)
    assert "docker-compose.microservices.yml" in compose
    assert "docker-compose.dev.yml" in compose
    assert "database.bootstrap" not in commands
