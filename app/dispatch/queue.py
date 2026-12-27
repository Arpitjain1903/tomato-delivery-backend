import logging
from collections.abc import Sequence

from redis.asyncio import Redis

logger = logging.getLogger(__name__)

DISPATCH_QUEUE_KEY = "dispatch:queue"
DISPATCH_QUEUED_KEY = "dispatch:queued"

# Atomic dedup + push in a single Redis round trip (priority=1 pushes right/front for BRPOP).
_ENQUEUE_LUA = """
if redis.call('SADD', KEYS[1], ARGV[1]) == 1 then
    if ARGV[2] == '1' then
        redis.call('RPUSH', KEYS[2], ARGV[1])
    else
        redis.call('LPUSH', KEYS[2], ARGV[1])
    end
    return 1
end
return 0
"""


def cooldown_key(order_id: str) -> str:
    return f"dispatch:cooldown:{order_id}"


async def set_order_cooldown(redis: Redis, order_id: str, seconds: int) -> None:
    """Temporarily pause re-queuing an order when no riders are available/free."""
    if seconds > 0:
        await redis.set(cooldown_key(order_id), "1", ex=seconds)


async def filter_not_in_cooldown(redis: Redis, order_ids: Sequence[str]) -> list[str]:
    """Filter out order IDs currently in retry cooldown using ONE Redis MGET call."""
    if not order_ids:
        return []
    keys = [cooldown_key(oid) for oid in order_ids]
    values = await redis.mget(keys)
    return [oid for oid, val in zip(order_ids, values) if val is None]


async def enqueue_order_for_dispatch(
    redis: Redis,
    order_id: str,
    priority: bool = False,
) -> bool:
    """Push an order ID to the Redis dispatch queue at most once while queued.

    Uses `dispatch:queued` for deduplication.
    `priority=True` pushes to the right end (front for BRPOP) so fresh READY orders
    and newly-expired retries are never starved behind old stuck orders.
    Always called AFTER DB commit.
    """
    added = await redis.eval(
        _ENQUEUE_LUA,
        2,
        DISPATCH_QUEUED_KEY,
        DISPATCH_QUEUE_KEY,
        order_id,
        "1" if priority else "0",
    )
    if added:
        logger.info("dispatch.queued order_id=%s priority=%s", order_id, priority)
        return True
    return False


async def enqueue_orders_batch(
    redis: Redis,
    order_ids: Sequence[str],
    priority: bool = False,
) -> int:
    """Batch-enqueue multiple order IDs with Redis deduplication (2 round trips total)."""
    if not order_ids:
        return 0

    unique_ids = list(dict.fromkeys(order_ids))
    async with redis.pipeline(transaction=False) as pipe:
        for oid in unique_ids:
            pipe.sadd(DISPATCH_QUEUED_KEY, oid)
        results = await pipe.execute()

    new_ids = [oid for oid, added in zip(unique_ids, results) if added]
    if new_ids:
        if priority:
            await redis.rpush(DISPATCH_QUEUE_KEY, *new_ids)
        else:
            await redis.lpush(DISPATCH_QUEUE_KEY, *new_ids)
        logger.info("dispatch.queued_batch count=%d priority=%s", len(new_ids), priority)
    return len(new_ids)


async def dequeue_order_for_dispatch(redis: Redis, timeout: int = 1) -> str | None:
    """Pop the next order ID from the Redis dispatch queue and clear its dedup flag."""
    item = await redis.brpop(DISPATCH_QUEUE_KEY, timeout=timeout)
    if item is None:
        return None
    _key, order_id = item
    await redis.srem(DISPATCH_QUEUED_KEY, order_id)
    return order_id
