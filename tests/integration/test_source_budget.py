"""Concurrency checks against isolated keys on a test Redis instance."""

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from redis import Redis

from etl import external_seed_fetcher as seed
from tests.unit.etl.test_external_seed_fetcher import _config


@pytest.mark.db
def test_source_budget_is_atomic_and_denied_calls_do_not_consume_global_quota(
    redis_url: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    prefix = f"test:{uuid4()}:"
    original = seed._quota_key
    monkeypatch.setattr(seed, "_quota_key", lambda *a, **kw: prefix + original(*a, **kw))
    tenant, other = uuid4(), uuid4()
    cfg = _config(max_calls_per_day=2, max_calls_per_source_per_day=1)
    keys = [
        f"external_seed_fetch:interval:{seed._tenant_key(workspace)}:{source}"
        for workspace in (tenant, other) for source in seed.ALLOWED_SOURCES
    ]
    with Redis.from_url(redis_url) as redis:
        def reserve(_: int) -> tuple[int | None, str | None]:
            return seed._reserve_budget(redis, tenant_id=tenant, source="tokyodev", config=cfg)

        try:
            with ThreadPoolExecutor(max_workers=8) as pool:
                reservations = list(pool.map(reserve, range(16)))
            assert [left for left, _ in reservations if left is not None] == [0]
            assert len({deadline for _, deadline in reservations}) == 1
            with pytest.raises(seed.ExternalSeedFetchError) as denied:
                seed._reserve_budget(redis, tenant_id=other, source="tokyodev", config=cfg)
            assert denied.value.status_code == 429
            assert 0 < denied.value.retry_after_seconds <= 86400
            assert seed._reserve_budget(redis, tenant_id=other, source="japandev", config=cfg)[0] == 0
        finally:
            redis.delete(*keys, *redis.scan_iter(match=prefix + "*"))
