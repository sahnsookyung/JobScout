import json
import logging
import os
import threading
import time
from typing import Optional, Generator

import redis

logger = logging.getLogger(__name__)

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
STREAM_CLAIM_IDLE_MS = 60_000

# A late heartbeat must never take a message back from another consumer.
_REFRESH_DELIVERY = """
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if #pending ~= 1 or pending[1][2] ~= ARGV[2] then
    return 0
end
local ids = redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[3], 'JUSTID')
return #ids
"""


def _sanitize_log(value: object) -> str:
    """Strip newline characters to prevent log injection."""
    return str(value).replace('\n', '\\n').replace('\r', '\\r')

_connection_pool: Optional[redis.ConnectionPool] = None
_pool_lock = threading.Lock()


def _get_connection_pool() -> redis.ConnectionPool:
    global _connection_pool
    if _connection_pool is None:
        with _pool_lock:
            if _connection_pool is None:
                _connection_pool = redis.ConnectionPool.from_url(
                    REDIS_URL,
                    decode_responses=True,
                    max_connections=20,
                    socket_timeout=10.0,
                    socket_connect_timeout=5.0
                )
    return _connection_pool


def get_redis_client() -> redis.Redis:
    return redis.Redis(connection_pool=_get_connection_pool())


STREAM_EXTRACTION = "extraction:jobs"
STREAM_EXTRACTION_BATCH = "extraction:batch"
STREAM_EMBEDDINGS = "embeddings:jobs"
STREAM_EMBEDDINGS_BATCH = "embeddings:batch"
STREAM_MATCHING = "matching:jobs"

CHANNEL_EXTRACTION_DONE = "extraction:completed"
CHANNEL_EXTRACTION_BATCH_DONE = "extraction:batch:completed"
CHANNEL_EMBEDDINGS_DONE = "embeddings:completed"
CHANNEL_EMBEDDINGS_BATCH_DONE = "embeddings:batch:completed"
CHANNEL_MATCHING_DONE = "matching:completed"

STREAM_MAX_LEN = 10_000
USER_TASK_INDEX_PREFIX = "jobscout-cloud:user-tasks"
TERMINAL_TASK_STATUSES = {"completed", "failed", "cancelled"}


def validate_job_payload(payload: dict, required_fields: list[str]) -> tuple[bool, str]:
    for field in required_fields:
        if field not in payload:
            return False, f"Missing required field: {field}"
    return True, ""


def enqueue_job(stream: str, payload: dict, *, concurrency_task_id: Optional[str] = None) -> str:
    """Enqueue work; an explicit continuation may reuse its active parent lease."""
    valid, error = validate_job_payload(payload, ["task_id"])
    if not valid:
        raise ValueError(f"Invalid job payload: {error}")
    if concurrency_task_id is not None and (
        not concurrency_task_id or payload.get("parent_task_id") != concurrency_task_id
    ):
        raise ValueError("Continuation concurrency_task_id must match parent_task_id")

    try:
        serialized = {k: json.dumps(v) for k, v in payload.items()}
    except TypeError as e:
        raise ValueError(f"Payload contains non-JSON-serializable value: {e}")

    client = get_redis_client()
    concurrency_state = "disabled"
    slot_task_id = concurrency_task_id or payload["task_id"]
    owner_id = payload.get("owner_id")
    if owner_id is not None:
        from core.public_concurrency import acquire_public_task_slot

        slot_options = {"require_existing": True} if concurrency_task_id is not None else {}
        concurrency_state = acquire_public_task_slot(
            client,
            task_id=slot_task_id,
            owner_id=owner_id,
            **slot_options,
        )

    try:
        msg_id = client.xadd(stream, serialized, maxlen=STREAM_MAX_LEN, approximate=True)
        if owner_id is not None:
            index_key = f"{USER_TASK_INDEX_PREFIX}:{owner_id}"
            try:
                client.sadd(index_key, str(payload["task_id"]))
            except Exception:
                client.xdel(stream, msg_id)
                raise
        logger.info(f"📤 Enqueued job to {stream}: msg_id={msg_id}, task_id={payload.get('task_id')}")
    except Exception as exc:
        if concurrency_state in {"acquired", "transferred"}:
            from core.public_concurrency import release_public_task_slot

            try:
                release_public_task_slot(client, slot_task_id)
            except Exception:
                logger.exception(
                    "Could not release public task slot after enqueue failure for %s",
                    payload["task_id"],
                )
        if isinstance(exc, (redis.ConnectionError, redis.TimeoutError)):
            logger.exception("❌ Redis error enqueuing job to %s", stream)
        raise

    return msg_id


def refresh_stream_delivery(stream: str, group: str, consumer: str, msg_id: str) -> bool:
    """Refresh an active delivery without incrementing its attempt counter."""
    return bool(get_redis_client().eval(_REFRESH_DELIVERY, 1, stream, group, consumer, msg_id))


def _claim_stale_messages(
    stream: str, group: str, consumer: str, count: int = 10, *, recover_own: bool = False,
) -> list[tuple[str, dict]]:
    """Claim at most count idle deliveries, including abandoned work on serial consumers."""
    client = get_redis_client()
    claimed = []

    try:
        # Filter on Redis so fresh low IDs cannot hide idle entries behind them.
        pending_details = client.xpending_range(
            stream, group,
            min="-", max="+",
            count=count if recover_own else count * 2,
            idle=STREAM_CLAIM_IDLE_MS,
        )

        for p in pending_details:
            if _is_claimable(p, consumer, recover_own=recover_own):
                claimed.extend(_try_xclaim(client, stream, group, consumer, p))
                if len(claimed) >= count:
                    break

    except Exception as e:
        logger.warning("Error claiming stale messages: %s", e)

    return claimed


def _is_claimable(p: dict, consumer: str, *, recover_own: bool = False) -> bool:
    """Only serial consumers can safely recover their own abandoned deliveries."""
    return (recover_own or p.get("consumer") != consumer) and p.get("time_since_delivered", 0) >= STREAM_CLAIM_IDLE_MS


def _try_xclaim(client, stream: str, group: str, consumer: str, p: dict) -> list[tuple]:
    """Attempt to claim a single pending message. Returns an empty list on failure."""
    msg_id = p["message_id"]
    consumer_name = p.get("consumer")

    try:
        claimed_msgs = client.xclaim(
            stream, group, consumer,
            min_idle_time=STREAM_CLAIM_IDLE_MS,  # guards against racing another consumer
            message_ids=[msg_id]
        )

        result = []
        for msg in claimed_msgs:
            if isinstance(msg, tuple) and len(msg) == 2:
                result.append(msg)
                logger.info("Claimed stale message %s from consumer %s", msg[0], consumer_name)
            else:
                result.append((msg_id, msg))  # unexpected xclaim return shape, reconstruct tuple

        return result

    except Exception as e:
        logger.debug("Could not claim message %s: %s", msg_id, e)
        return []


def _deserialize_message(msg: dict) -> dict:
    """Deserialize message values from JSON strings."""
    deserialized = {}
    for k, v in msg.items():
        try:
            deserialized[k] = json.loads(v)
        except (json.JSONDecodeError, TypeError):
            deserialized[k] = v
    return deserialized


def _is_running(shutdown_event: Optional[threading.Event]) -> bool:
    """Check whether the stream loop should keep running."""
    return shutdown_event is None or not shutdown_event.is_set()


def _yield_claimed_messages(
    stream: str, group: str, consumer: str, count: int, *, recover_own: bool = False,
) -> Generator[tuple[str, dict], None, None]:
    """Yield any stale pending messages claimable from dead consumers."""
    try:
        for msg_id, msg in _claim_stale_messages(stream, group, consumer, count, recover_own=recover_own):
            logger.info("🔄 Claimed stale message %s from %s", msg_id, stream)
            yield msg_id, _deserialize_message(msg)
    except Exception:
        logger.exception("❌ Error claiming stale messages")


def _yield_new_messages(
    messages: list, stream: str
) -> Generator[tuple[str, dict], None, None]:
    """Yield deserialized messages from an xreadgroup result."""
    for _stream_name, msgs in messages:
        for msg_id, msg in msgs:
            logger.debug("📨 Read new message %s from %s", msg_id, stream)
            yield msg_id, _deserialize_message(msg)


def _read_stream_loop(
    client,
    stream: str,
    group: str,
    consumer: str,
    count: int,
    block: Optional[int],
    shutdown_event: Optional[threading.Event],
    read_pending: bool,
    recover_own: bool = False,
    return_on_timeout: bool = False,
) -> Generator[tuple[str, dict], None, None]:
    """Main loop for reading messages from a Redis stream."""
    while _is_running(shutdown_event):                              # +1
        if read_pending:                                            # +2 (+1 nest)
            yield from _yield_claimed_messages(stream, group, consumer, count, recover_own=recover_own)

        try:
            logger.debug("⏳ Reading from stream %s (blocking for %sms)...", stream, block)
            messages = client.xreadgroup(
                group, consumer, {stream: ">"}, count=count, block=block
            )

            if not messages:                                        # +2 (+1 nest)
                logger.debug("⏰ No messages from %s (timeout after %sms)", stream, block)
                if return_on_timeout:
                    return
                if block is None:                                   # +3 (+2 nest)
                    time.sleep(0.1)  # prevent CPU spin in non-blocking mode
                continue

            yield from _yield_new_messages(messages, stream)

        except redis.ConnectionError:                              # +2 (+1 nest)
            logger.exception("❌ Connection error reading from %s", stream)
            time.sleep(1)
            if return_on_timeout:
                return
        except redis.TimeoutError:                                  # +2 (+1 nest)
            logger.exception("⚠️ Timeout reading from %s", stream)
            time.sleep(1)
            if return_on_timeout:
                return
        except Exception:                                           # +2 (+1 nest)
            logger.exception("❌ Fatal error reading from %s", stream)
            raise


def read_stream(
    stream: str,
    group: str,
    consumer: str,
    count: int = 10,
    block: Optional[int] = 5000,  # Default 5s timeout for graceful shutdown
    shutdown_event: Optional[threading.Event] = None,
    read_pending: bool = True,
    *,
    recover_own: bool = False,
    return_on_timeout: bool = False,
) -> Generator[tuple[str, dict], None, None]:
    """Read messages from a Redis stream consumer group.

    Args:
        stream: Stream name
        group: Consumer group name
        consumer: Consumer name
        count: Max messages to read per iteration
        block: Milliseconds to block waiting for messages (default 5000)
        shutdown_event: Optional event to signal shutdown
        read_pending: If True, read pending messages first before new ones
        recover_own: Only enable for a consumer processing one message at a time
        return_on_timeout: Return control to the caller after one idle poll

    Yields:
        Tuples of (message_id, message_data)
    """
    client = get_redis_client()

    try:
        client.xgroup_create(stream, group, id="0", mkstream=True)
        logger.info("✅ Created/verified consumer group %s for stream %s", group, stream)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            logger.exception("❌ Failed to create consumer group")
            raise
        logger.debug("ℹ️ Consumer group %s already exists for stream %s", group, stream)

    yield from _read_stream_loop(
        client, stream, group, consumer, count, block, shutdown_event, read_pending,
        recover_own=recover_own, return_on_timeout=return_on_timeout,
    )


def ack_message(stream: str, group: str, msg_id: str) -> bool:
    client = get_redis_client()
    result = client.xack(stream, group, msg_id)
    if result == 0:
        logger.warning(f"⚠️ Message {msg_id} was not acknowledged (already acked or not found) in {stream}")
    else:
        logger.debug(f"✅ Acknowledged message {msg_id} in {stream}")
    return result > 0


def publish_completion(
    channel: str,
    payload: dict,
    *,
    warn_on_no_subscribers: bool = True,
) -> int:
    valid, error = validate_job_payload(payload, ["task_id", "status"])
    if not valid:
        raise ValueError(f"Invalid completion payload: {error}")

    client = get_redis_client()
    msg = json.dumps(payload)
    result = client.publish(channel, msg)
    if result == 0:
        if warn_on_no_subscribers:
            logger.warning(
                f"⚠️ No subscribers received completion event on {channel}: "
                f"task_id={payload.get('task_id')}, status={payload.get('status')}"
            )
        else:
            logger.info(
                f"Completion event on {channel} had no subscriber, as expected: "
                f"task_id={payload.get('task_id')}, status={payload.get('status')}"
            )
    else:
        logger.info(f"📢 Published to {channel}: task_id={payload.get('task_id')}, status={payload.get('status')} (subscribers: {result})")
    return result


def subscribe(channels: list[str]) -> redis.client.PubSub:
    client = get_redis_client()
    pubsub = client.pubsub()
    pubsub.subscribe(*channels)
    logger.info(f"Subscribed to channels: {channels}")
    return pubsub


def listen_for_messages(
    pubsub: redis.client.PubSub,
    shutdown_event: Optional[threading.Event] = None
) -> Generator[dict, None, None]:
    """Listen for messages on pubsub with optional shutdown support.

    Args:
        pubsub: Redis pubsub instance
        shutdown_event: Optional event to signal shutdown

    Yields:
        Decoded message data dicts
    """
    while shutdown_event is None or not shutdown_event.is_set():
        try:
            message = pubsub.get_message(timeout=1.0, ignore_subscribe_messages=True)
            if message is None:
                continue
            if message["type"] == "message":
                try:
                    data = json.loads(message["data"])
                    yield data
                except json.JSONDecodeError:
                    logger.exception("Failed to decode message")
        except redis.ConnectionError:
            logger.exception("Connection error in pubsub listener")
            pubsub.close()
            return  # Exit generator; caller should handle reconnection


def create_consumer_group(stream: str, group: str) -> None:
    client = get_redis_client()
    try:
        client.xgroup_create(stream, group, id="0", mkstream=True)
        logger.info(f"Created consumer group {group} for stream {stream}")
    except redis.ResponseError as e:
        if "BUSYGROUP" in str(e):
            logger.info(f"Consumer group {group} already exists for stream {stream}")
        else:
            raise


def get_stream_info(stream: str) -> dict:
    client = get_redis_client()
    try:
        return client.xinfo_stream(stream)
    except redis.ResponseError as e:
        # Only return {} for "stream not found" errors
        if "no such key" in str(e).lower() or "err no such key" in str(e).lower():
            return {}
        # Re-raise other errors (permission issues, misconfiguration, etc.)
        raise


def get_stream_backlog(stream: str) -> dict:
    """Report retained entries and outstanding deliveries across consumer groups."""
    client = get_redis_client()
    try:
        info = client.xinfo_stream(stream)
        groups = client.xinfo_groups(stream)
        # Acknowledgements leave entries in the stream. Redis reports delivery
        # state per group and can return null lag after a trim or cursor reset.
        lags = [group.get("lag") for group in groups]
        return {
            "stream": stream,
            "length": info.get("length", 0),
            "pending": sum(group["pending"] for group in groups),
            "undelivered": None if None in lags else sum(lags),
            "consumers": sum(group["consumers"] for group in groups),
            "groups": len(groups),
        }
    except redis.ResponseError as e:
        if "no such key" in str(e).lower() or "err no such key" in str(e).lower():
            return {"stream": stream, "length": 0, "pending": 0, "undelivered": 0, "consumers": 0, "groups": 0}
        raise


def get_all_stream_backlogs() -> dict:
    """Get backlog stats for all pipeline streams.
    
    Returns:
        Dict mapping stream names to their backlog stats
    """
    return {
        "extraction": get_stream_backlog(STREAM_EXTRACTION),
        "extraction_batch": get_stream_backlog(STREAM_EXTRACTION_BATCH),
        "embeddings": get_stream_backlog(STREAM_EMBEDDINGS),
        "embeddings_batch": get_stream_backlog(STREAM_EMBEDDINGS_BATCH),
        "matching": get_stream_backlog(STREAM_MATCHING),
    }


def log_stream_backlogs() -> None:
    """Log current backlog for all pipeline streams.
    
    Useful for periodic health checks or debugging.
    """
    backlogs = get_all_stream_backlogs()
    for stream_name, stats in backlogs.items():
        logger.info(
            "📊 Stream backlog: %s - retained=%d, pending=%d, undelivered=%s, registered consumers=%d, groups=%d",
            stream_name,
            stats.get("length", 0),
            stats.get("pending", 0),
            stats.get("undelivered"),
            stats.get("consumers", 0),
            stats.get("groups", 0),
        )


def stream_exists(stream: str) -> bool:
    return bool(get_stream_info(stream))


def get_task_state(task_id: str) -> Optional[dict]:
    client = get_redis_client()
    key = f"task:{task_id}:state"
    data = client.get(key)
    if data:
        try:
            return json.loads(data)
        except json.JSONDecodeError:
            logger.warning("Failed to decode task state for %s, returning None", _sanitize_log(task_id))
            return None
    return None


def set_task_state(task_id: str, state: dict, ttl: int = 3600) -> None:
    client = get_redis_client()
    key = f"task:{task_id}:state"
    try:
        serialized = json.dumps(state)
    except TypeError as e:
        raise ValueError(f"State contains non-JSON-serializable value: {e}")
    client.setex(key, ttl, serialized)
    if str(state.get("status") or "").lower() in TERMINAL_TASK_STATUSES:
        from core.public_concurrency import release_public_task_slot

        try:
            release_public_task_slot(client, task_id)
        except Exception:
            logger.exception("Could not release public task slot for terminal task %s", task_id)


def delete_task_state(task_id: str) -> None:
    client = get_redis_client()
    key = f"task:{task_id}:state"
    client.delete(key)

def is_task_cancellation_requested(task_id: str) -> bool:
    client = get_redis_client()
    key = f"task:{task_id}:cancel_requested"
    return bool(client.get(key))

def set_task_cancellation_requested(task_id: str, ttl: int = 3600) -> None:
    client = get_redis_client()
    key = f"task:{task_id}:cancel_requested"
    client.setex(key, ttl, "1")

def clear_task_cancellation_requested(task_id: str) -> None:
    client = get_redis_client()
    key = f"task:{task_id}:cancel_requested"
    client.delete(key)
