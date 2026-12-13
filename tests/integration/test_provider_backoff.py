"""Provider deadlines must survive out-of-order completions from other workers."""

from uuid import uuid4

import pytest
from redis import Redis

from core.llm.provider_rate_limiter import ProviderCircuitBreaker, ProviderRateLimitExceeded


@pytest.mark.db
def test_concurrent_completions_cannot_cancel_a_provider_delay(redis_url: str) -> None:
    name = f"provider-test-{uuid4()}"
    with Redis.from_url(redis_url) as redis:
        first = ProviderCircuitBreaker(client_factory=lambda: redis, failure_threshold=1)
        other = ProviderCircuitBreaker(client_factory=lambda: redis, failure_threshold=1)
        try:
            first.defer(name, model="a", reason="rate_limit", seconds=300)
            other.record_success(name, model="a")
            other.record_failure(name, model="a")
            other.defer(name, model="a", reason="rate_limit", seconds=15)
            with pytest.raises(ProviderRateLimitExceeded) as blocked:
                first.assert_available(name, model="a")
            assert 290 <= blocked.value.retry_after_seconds <= 300
            first.assert_available(name, model="b")
        finally:
            first.reset(name, model="a")
        other.assert_available(name, model="a")
