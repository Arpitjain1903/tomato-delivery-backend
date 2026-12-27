import asyncio
import logging

from redis.asyncio import Redis
from sqlalchemy import and_, exists, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.db import AsyncSessionLocal
from app.core.redis import get_redis
from app.dispatch.models import Offer, OfferStatus
from app.dispatch.queue import enqueue_orders_batch
from app.dispatch.service import expire_offers_batch
from app.orders.models import Order, OrderStatus
from app.riders.location import cleanup_offline_riders

logger = logging.getLogger(__name__)


async def sweep_once(
    session_factory: async_sessionmaker[AsyncSession],
    redis: Redis,
    batch_size: int | None = None,
) -> dict[str, int]:
    """Run one batched sweeper pass:
    1. Batch-expire timed-out PENDING offers in one transaction (strict lock order),
       release rider capacity once, and enqueue affected orders without duplicates.
    2. Clean up offline riders (>60s silent) from Redis GEO & last_seen.
    3. Re-queue READY orders with no rider and no live offer using Redis deduplication
       (covers crashes, lost queue messages, and temporary no-rider states without flooding).
    """
    limit = batch_size if batch_size is not None else settings.dispatch_sweeper_batch_size
    expired_count = 0
    requeued_count = 0
    requeue_ids: list[str] = []

    # 1. Batch-expire timed-out offers (single DB transaction per batch)
    async with session_factory() as db:
        expired_count, expired_requeue_ids = await expire_offers_batch(db, limit=limit)

    if expired_requeue_ids:
        requeue_ids.extend(expired_requeue_ids)

    # 2. Clean up offline riders from Redis
    offline_cleaned = await cleanup_offline_riders(
        redis=redis,
        offline_after_seconds=settings.rider_offline_after_seconds,
    )

    # 3. Find stuck READY orders (no rider, no live offer) and batch-enqueue with dedup
    live_offer_exists = exists(
        select(1).where(
            and_(
                Offer.order_id == Order.id,
                Offer.status.in_([OfferStatus.PENDING.value, OfferStatus.ACCEPTED.value]),
            )
        )
    )
    async with session_factory() as db:
        stuck_order_ids = (
            await db.execute(
                select(Order.id)
                .where(
                    Order.status == OrderStatus.READY.value,
                    Order.rider_id.is_(None),
                    ~live_offer_exists,
                )
                .limit(limit * 5)
            )
        ).scalars().all()

    if stuck_order_ids:
        requeue_ids.extend(stuck_order_ids)

    if requeue_ids:
        requeued_count = await enqueue_orders_batch(redis, requeue_ids)

    return {
        "expired": expired_count,
        "offline_cleaned": offline_cleaned,
        "requeued": requeued_count,
    }


async def dispatch_sweeper_loop(
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    redis: Redis | None = None,
) -> None:
    """Long-running asyncio task running sweep_once every second."""
    sf = session_factory or AsyncSessionLocal
    client = redis or get_redis()
    interval = settings.dispatch_sweeper_interval_seconds
    logger.info("dispatch.sweeper.started interval=%.2fs", interval)
    try:
        while True:
            try:
                await sweep_once(sf, client)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("dispatch.sweeper.error")
            await asyncio.sleep(interval)
    except asyncio.CancelledError:
        logger.info("dispatch.sweeper.stopped")
        raise
