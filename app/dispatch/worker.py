import asyncio
import logging

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.db import AsyncSessionLocal
from app.core.redis import get_redis
from app.dispatch.queue import dequeue_order_for_dispatch
from app.dispatch.service import create_offer_for_order

logger = logging.getLogger(__name__)


async def process_one_dispatch_item(
    session_factory: async_sessionmaker[AsyncSession],
    redis: Redis,
    timeout: int = 1,
) -> str | None:
    """Dequeue one READY order ID and attempt to create an offer."""
    order_id = await dequeue_order_for_dispatch(redis, timeout=timeout)
    if order_id is None:
        return None
    async with session_factory() as db:
        await create_offer_for_order(db=db, redis=redis, order_id=order_id)
    return order_id


async def dispatch_worker_loop(
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    redis: Redis | None = None,
) -> None:
    """Long-running asyncio task that consumes READY orders from Redis queue."""
    sf = session_factory or AsyncSessionLocal
    client = redis or get_redis()
    logger.info("dispatch.worker.started")
    try:
        while True:
            try:
                await process_one_dispatch_item(sf, client, timeout=1)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("dispatch.worker.error")
                await asyncio.sleep(0.5)
    except asyncio.CancelledError:
        logger.info("dispatch.worker.stopped")
        raise
