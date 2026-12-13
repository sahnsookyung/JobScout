"""Shared HTTP retry timing for provider, scraper and webhook requests."""

import math
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime


def parse_retry_after(value: str | None) -> float | None:
    """Read a Retry-After delay or HTTP date, bounded to one day."""
    if not isinstance(value, str) or not value.strip() or len(value) > 128:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            seconds = (retry_at - datetime.now(timezone.utc)).total_seconds()
        except (OverflowError, TypeError, ValueError):
            return None
    return min(seconds, 86400.0) if math.isfinite(seconds) and seconds > 0 else None
