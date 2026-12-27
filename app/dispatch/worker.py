import asyncio
import logging

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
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


async def _single_consumer(
    worker_idx: int,
    sf: async_sessionmaker[AsyncSession],
    client: Redis,
) -> None:
    while True:
        try:
            await process_one_dispatch_item(sf, client, timeout=1)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("dispatch.worker.error worker=%d", worker_idx)
            await asyncio.sleep(0.5)


async def dispatch_worker_loop(
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    redis: Redis | None = None,
    concurrency: int | None = None,
) -> None:
    """Bounded concurrent dispatch worker pool consuming READY orders from Redis queue.

    Every order still locks `orders FOR UPDATE`, checks live offers, reserves capacity
    atomically (`load < capacity`), and is guarded by `uq_offers_one_live_per_order`.
    """
    sf = session_factory or AsyncSessionLocal
    client = redis or get_redis()
    n = max(1, concurrency if concurrency is not None else settings.dispatch_worker_concurrency)
    logger.info("dispatch.worker.started concurrency=%d", n)
    tasks = [
        asyncio.create_task(_single_consumer(i, sf, client), name=f"dispatch-worker-{i}")
        for i in range(n)
    ]
    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        logger.info("dispatch.worker.stopped")
        raise
