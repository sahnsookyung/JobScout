"""Exercise Redis pending deliveries across serial worker restarts."""

import asyncio
import logging
import threading
from collections.abc import Iterator
from uuid import uuid4

import pytest
from redis import Redis

from core import redis_streams as streams
from core import stream_consumer
from core.stream_consumer import StreamConsumer

pytestmark = pytest.mark.redis


@pytest.fixture
def deliveries(redis_url: str, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[Redis, str]]:
    key = f"recovery-test-{uuid4()}"
    with Redis.from_url(redis_url, decode_responses=True) as client:
        monkeypatch.setattr(streams, "get_redis_client", lambda: client)
        client.xgroup_create(key, "group", id="0", mkstream=True)
        try:
            yield client, key
        finally:
            client.delete(key)


def test_backlog_distinguishes_retained_pending_and_unread_entries(
    deliveries: tuple[Redis, str],
) -> None:
    redis, key = deliveries
    for i in range(3):
        redis.xadd(key, {"task_id": f"task-{i}"})
    [(_, messages)] = redis.xreadgroup("group", "worker", {key: ">"}, count=2)
    redis.xack(key, "group", messages[0][0])
    assert streams.get_stream_backlog(key) == {
        "stream": key, "length": 3, "pending": 1, "undelivered": 1, "consumers": 1, "groups": 1,
    }


def test_recovery_skips_fresh_prefix_and_never_claims_a_second_delivery(
    deliveries: tuple[Redis, str],
) -> None:
    redis, key = deliveries
    ids = [redis.xadd(key, {"task_id": f"task-{i}"}) for i in range(4)]
    redis.xreadgroup("group", "previous", {key: ">"}, count=4)
    redis.xclaim(key, "group", "previous", 0, ids[2:], idle=65_000)
    claimed = streams._claim_stale_messages(key, "group", "new", count=1)
    assert claimed == [(ids[2], {"task_id": "task-2"})]
    pending = redis.xpending_range(key, "group", "-", "+", count=4)
    assert [row["consumer"] for row in pending] == ["previous", "previous", "new", "previous"]


def test_serial_consumer_recovers_own_abandoned_work_and_returns_on_idle_timeout(
    deliveries: tuple[Redis, str],
) -> None:
    redis, key = deliveries
    msg_id = redis.xadd(key, {"task_id": "abandoned"})
    redis.xreadgroup("group", "worker", {key: ">"})
    redis.xclaim(key, "group", "worker", 0, [msg_id], idle=65_000)
    consumer = StreamConsumer(key, "group", "worker", logging.getLogger(__name__), block_ms=10)
    assert consumer.get_one_message() == (msg_id, {"task_id": "abandoned"})
    assert redis.xack(key, "group", msg_id) == 1
    assert consumer.get_one_message() is None


def test_heartbeat_preserves_delivery_count_and_cannot_steal_reassigned_work(
    deliveries: tuple[Redis, str],
) -> None:
    redis, key = deliveries
    msg_id = redis.xadd(key, {"task_id": "slow"})
    redis.xreadgroup("group", "first", {key: ">"})
    redis.xclaim(key, "group", "first", 0, [msg_id], idle=65_000, justid=True)
    assert streams.refresh_stream_delivery(key, "group", "first", msg_id)
    assert streams._claim_stale_messages(key, "group", "second", 1) == []
    [pending] = redis.xpending_range(key, "group", "-", "+", count=1)
    assert pending["times_delivered"] == 1
    redis.xclaim(key, "group", "second", 0, [msg_id])
    assert not streams.refresh_stream_delivery(key, "group", "first", msg_id)
    assert redis.xpending_range(key, "group", "-", "+", count=1)[0]["consumer"] == "second"
    redis.xack(key, "group", msg_id)
    assert not streams.refresh_stream_delivery(key, "group", "second", msg_id)


async def test_slow_handler_renews_its_pending_delivery(
    deliveries: tuple[Redis, str], monkeypatch: pytest.MonkeyPatch,
) -> None:
    redis, key = deliveries
    msg_id = redis.xadd(key, {"task_id": "slow"})
    consumer = StreamConsumer(key, "group", "worker", logging.getLogger(__name__), block_ms=10)
    monkeypatch.setattr(stream_consumer, "STREAM_CLAIM_IDLE_MS", 60)
    stop = threading.Event()
    renewed = asyncio.Event()

    async def handle(message_id: str, message: dict) -> bool:
        redis.xclaim(key, "group", "worker", 0, [message_id], idle=65_000, justid=True)
        for _ in range(50):
            await asyncio.sleep(0.01)
            [row] = redis.xpending_range(key, "group", "-", "+", count=1)
            if row["time_since_delivered"] < 60_000:
                renewed.set()
                break
        redis.xack(key, "group", message_id)
        stop.set()
        return True

    monkeypatch.setattr(consumer, "_process_message", handle)
    await asyncio.wait_for(consumer.consume_loop(stop), timeout=2)
    assert renewed.is_set()
    assert not redis.xpending_range(key, "group", msg_id, msg_id, count=1)
