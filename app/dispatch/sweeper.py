import asyncio
import logging

from redis.asyncio import Redis
from sqlalchemy import and_, exists, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.db import AsyncSessionLocal
from app.core.redis import get_redis
from app.dispatch.models import Offer, OfferStatus
from app.dispatch.queue import enqueue_order_for_dispatch
from app.dispatch.service import expire_one_offer
from app.orders.models import Order, OrderStatus
from app.riders.location import cleanup_offline_riders

logger = logging.getLogger(__name__)


async def sweep_once(
    session_factory: async_sessionmaker[AsyncSession],
    redis: Redis,
) -> dict[str, int]:
    """Run one sweeper pass:
    1. Expire timed-out PENDING offers, release capacity once, and re-queue the order.
    2. Clean up offline riders (>60s silent) from Redis GEO & last_seen.
    3. Re-queue READY orders with no rider and no live offer (crash/lost-msg/retry recovery).
    """
    expired_count = 0
    requeued_count = 0
    requeued_ids: set[str] = set()

    # 1. Expire timed-out offers
    async with session_factory() as db:
        expired_rows = (
            await db.execute(
                select(Offer.id, Offer.order_id).where(
                    Offer.status == OfferStatus.PENDING.value,
                    Offer.expires_at <= text("clock_timestamp()"),
                )
            )
        ).all()

    for offer_id, order_id in expired_rows:
        async with session_factory() as db:
            should_requeue = await expire_one_offer(db, offer_id=offer_id, order_id=order_id)
        if should_requeue:
            expired_count += 1
            await enqueue_order_for_dispatch(redis, order_id)
            requeued_ids.add(order_id)
            requeued_count += 1

    # 2. Clean up offline riders from Redis
    offline_cleaned = await cleanup_offline_riders(
        redis=redis,
        offline_after_seconds=settings.rider_offline_after_seconds,
    )

    # 3. Re-queue READY orders that have no assigned rider and no live offer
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
                select(Order.id).where(
                    Order.status == OrderStatus.READY.value,
                    Order.rider_id.is_(None),
                    ~live_offer_exists,
                )
            )
        ).scalars().all()

    for order_id in stuck_order_ids:
        if order_id not in requeued_ids:
            await enqueue_order_for_dispatch(redis, order_id)
            requeued_count += 1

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
