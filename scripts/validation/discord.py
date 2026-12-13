"""Explicit staging-only probe through the notification worker's normal channel."""

import os
import time

from redis import Redis
from redis.backoff import NoBackoff
from redis.retry import Retry
from rq import Queue
from rq.job import JobStatus

from core.operational_alerts import operator_delivery_probe


def _result(status: str, message: str) -> list[dict[str, str]]:
    return [dict(check="discord.delivery", status=status, message=message)]


def run() -> list[dict[str, str]]:
    """Verify one staging message and wait for the worker's HTTP acknowledgement."""
    url = os.getenv("REDIS_URL")
    if os.getenv("JOBSCOUT_ENV") != "staging" or not url:
        return _result("blocked", "Set JOBSCOUT_ENV=staging and an explicit staging REDIS_URL.")
    try:
        with Redis.from_url(
            url, socket_connect_timeout=2, socket_timeout=3, retry=Retry(NoBackoff(), 0),
        ) as redis:
            # Expire unclaimed tests before the local wait ends. Never consume other jobs.
            job = Queue("notifications", connection=redis).enqueue(
                operator_delivery_probe, ttl=30, job_timeout=20, result_ttl=120, failure_ttl=300,
            )
            deadline = time.monotonic() + 55
            while time.monotonic() < deadline:
                state = job.get_status()
                if state == JobStatus.FINISHED:
                    outcome = job.return_value(refresh=True)
                    if outcome == "accepted":
                        return _result("pass", "The notification worker received a Discord success response.")
                    if outcome in {"disabled", "unconfigured"}:
                        return _result("blocked", "Check staging worker environment, alerts, dry run and dedicated webhook.")
                    if outcome == "retry_later":
                        return _result("fail", "Discord throttled the test or could not be reached. No retry scheduled.")
                    return _result("fail", "The staging worker did not confirm Discord acceptance.")
                if state in {JobStatus.FAILED, JobStatus.STOPPED, JobStatus.CANCELED}:
                    return _result("fail", "The notification worker did not complete the delivery test.")
                time.sleep(1)
    except Exception:
        return _result("blocked", "Delivery unconfirmed. Check Redis and the notification worker before resending.")
    return _result("blocked", "No worker acknowledgement. Check the staging notification queue before retrying.")
