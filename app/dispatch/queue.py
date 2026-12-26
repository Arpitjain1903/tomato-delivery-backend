import logging

from redis.asyncio import Redis

logger = logging.getLogger(__name__)

DISPATCH_QUEUE_KEY = "dispatch:queue"


async def enqueue_order_for_dispatch(redis: Redis, order_id: str) -> None:
    """Push an order ID to the Redis dispatch queue (always called AFTER DB commit)."""
    await redis.lpush(DISPATCH_QUEUE_KEY, order_id)
    logger.info("dispatch.queued order_id=%s", order_id)


async def dequeue_order_for_dispatch(redis: Redis, timeout: int = 1) -> str | None:
    """Pop the next order ID from the Redis dispatch queue with a short blocking timeout."""
    item = await redis.brpop(DISPATCH_QUEUE_KEY, timeout=timeout)
    if item is None:
        return None
    _key, order_id = item
    return order_id
