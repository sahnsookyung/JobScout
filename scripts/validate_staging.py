"""Opt-in validation. Run from the repository root with python -m scripts.validate_staging."""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
from pathlib import Path
from typing import Sequence

_ROOT = Path(__file__).resolve().parents[1]
Result = dict[str, str]


def _catalog_checks() -> list[Result]:
    from core.config_loader import load_config
    from core.llm.nvidia_catalog import discover_nvidia_models

    report = discover_nvidia_models(load_config())
    if report.status != "current":
        return [dict(check="catalog", status="blocked", message="The NVIDIA catalog could not be refreshed.")]
    results = []
    for i, entry in enumerate(report.models, 1):
        options = ", ".join(f"{opt.model} ({opt.reason})" for opt in entry.candidates)
        state = "listed" if entry.listed else "unlisted"
        enabled = "" if entry.enabled else " (disabled)"
        results.append(dict(
            check=f"catalog.{entry.task}.{i}", status="pass" if entry.listed else "warn",
            message=f"{entry.model}{enabled} is {state}. Untested candidates: {options or 'none'}.",
        ))
    return results or [dict(check="catalog", status="skip", message="No NVIDIA models configured.")]


def _interactive_auth() -> list[Result]:
    try:
        proc = subprocess.run(
            ["node", "web/frontend/validation/hosted-auth.mjs"], cwd=_ROOT,
            stdout=sys.stderr, check=False,
        )
    except OSError:
        return [dict(check="auth", status="blocked", message="Install Node and frontend dependencies.")]
    status = {0: "pass", 2: "blocked"}.get(proc.returncode, "fail")
    return [dict(check="auth", status=status, message="See the hosted browser checks above.")]


def _run_checks(args: argparse.Namespace) -> list[Result]:
    if args.live == "catalog":
        return _catalog_checks()
    if args.live == "auth":
        return _interactive_auth()
    if args.live == "discord":
        from scripts.validation import discord
        return discord.run()
    if args.live == "docker":
        from scripts.validation import docker
        return docker.run()
    if args.live == "scrapers":
        from scripts.validation import scrapers
        return scrapers.run(args.site)
    from scripts.validation import nvidia

    results = [nvidia.validate_candidate(args.candidate, args.task)] if args.candidate else nvidia.run()
    if not args.candidate and any("(unsupported_model)" in row["message"] for row in results):
        try:
            results.extend(_catalog_checks())
        except Exception:
            results.append(dict(check="catalog", status="blocked", message="Catalog recommendations unavailable."))
    return results


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--live", required=True, choices=("catalog", "nvidia", "scrapers", "discord", "auth", "docker"),
                        help="Select exactly one live check. NVIDIA consumes quota. Discord sends one staging test.")
    parser.add_argument("--site", action="append", default=[], help="Scraper site name or seed:<site>. Repeat to sample others.")
    parser.add_argument("--candidate", help="Probe this exact NVIDIA model instead of all configured models.")
    parser.add_argument("--task", choices=("review", "extraction", "resume"))
    parser.add_argument("--json", action="store_true", help="Print a machine-readable result array.")
    args = parser.parse_args(argv)
    if (args.candidate is not None or args.task) and not (
        args.live == "nvidia" and args.candidate and args.candidate.strip() and args.task
    ):
        parser.error("--candidate and --task must be supplied together with --live nvidia")
    if args.site and args.live != "scrapers":
        parser.error("--site requires --live scrapers")
    # Suppress third-party HTTP, SDK and configuration diagnostics. These
    # checks expose only explicitly bounded messages, even on a failed call.
    previous = logging.root.manager.disable
    try:
        logging.disable(logging.CRITICAL)
        results = _run_checks(args)
    except Exception:
        results = [dict(check=args.live, status="fail", message="Validation failed. Check configuration and dependencies.")]
    finally:
        logging.disable(previous)
    if args.json:
        print(json.dumps(results))
    else:
        for row in results:
            print(f'[{row["status"].upper()}] {row["check"]}  {row["message"]}')
    states = {row["status"] for row in results}
    if "fail" in states:
        return 1
    if not states or states.intersection({"blocked", "skip"}):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
