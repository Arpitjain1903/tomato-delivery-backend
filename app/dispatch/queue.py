import logging
from collections.abc import Sequence

from redis.asyncio import Redis

logger = logging.getLogger(__name__)

DISPATCH_QUEUE_KEY = "dispatch:queue"
DISPATCH_QUEUED_KEY = "dispatch:queued"


async def enqueue_order_for_dispatch(redis: Redis, order_id: str) -> bool:
    """Push an order ID to the Redis dispatch queue at most once while queued.

    Uses companion set `dispatch:queued` so the 1s sweeper never floods the queue
    with thousands of duplicate entries for the same waiting READY order.
    Always called AFTER DB commit.
    """
    added = await redis.sadd(DISPATCH_QUEUED_KEY, order_id)
    if added:
        await redis.lpush(DISPATCH_QUEUE_KEY, order_id)
        logger.info("dispatch.queued order_id=%s", order_id)
        return True
    return False


async def enqueue_orders_batch(redis: Redis, order_ids: Sequence[str]) -> int:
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
        await redis.lpush(DISPATCH_QUEUE_KEY, *new_ids)
        logger.info("dispatch.queued_batch count=%d", len(new_ids))
    return len(new_ids)


async def dequeue_order_for_dispatch(redis: Redis, timeout: int = 1) -> str | None:
    """Pop the next order ID from the Redis dispatch queue and clear its dedup flag."""
    item = await redis.brpop(DISPATCH_QUEUE_KEY, timeout=timeout)
    if item is None:
        return None
    _key, order_id = item
    await redis.srem(DISPATCH_QUEUED_KEY, order_id)
    return order_id
