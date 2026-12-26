import logging
from collections.abc import Awaitable, Callable
from datetime import datetime
from uuid import uuid4

from redis.asyncio import Redis
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.models import Restaurant, Rider
from app.core.config import settings
from app.core.errors import ConflictError, ForbiddenError, NotFoundError
from app.dispatch.models import Offer, OfferStatus
from app.orders.models import Order, OrderStatus
from app.riders.location import find_nearby_online_riders

logger = logging.getLogger(__name__)

# Optional post-commit hook fired when a rider accepts an offer (used by Phase 6 tracking).
OrderAssignedHook = Callable[[Redis, Order, float, float], Awaitable[None]]
_order_assigned_hooks: list[OrderAssignedHook] = []


def register_order_assigned_hook(hook: OrderAssignedHook) -> None:
    if hook not in _order_assigned_hooks:
        _order_assigned_hooks.append(hook)


async def _db_clock_now(db: AsyncSession) -> datetime:
    return (await db.execute(text("SELECT clock_timestamp()"))).scalar_one()


async def _prioritize_candidates(
    db: AsyncSession,
    order_id: str,
    nearby: list[tuple[str, float]],
) -> list[tuple[str, float]]:
    """Order untried nearby riders (nearest first) ahead of previously tried riders.

    Previously tried riders are ordered by oldest attempt first so every other
    candidate is tried before re-offering to a rider who missed the order.
    """
    if not nearby:
        return []

    rows = (
        await db.execute(
            select(Offer.rider_id, func.max(Offer.created_at))
            .where(Offer.order_id == order_id)
            .group_by(Offer.rider_id)
        )
    ).all()
    last_attempt: dict[str, datetime] = {rid: ts for rid, ts in rows}

    untried = [(rid, dist) for rid, dist in nearby if rid not in last_attempt]
    tried = [(rid, dist) for rid, dist in nearby if rid in last_attempt]
    tried.sort(key=lambda item: (last_attempt[item[0]], item[1]))
    return untried + tried


async def create_offer_for_order(
    db: AsyncSession,
    redis: Redis,
    order_id: str,
    radius_km: float | None = None,
    ttl_seconds: int | None = None,
) -> Offer | None:
    """Attempt to create ONE live PENDING offer for a READY order.

    Single-transaction protocol (strict lock order: order -> offer -> rider):
    - Lock order, verify READY, unassigned, and no live PENDING/ACCEPTED offer.
    - Reserve capacity atomically: UPDATE riders SET load=load+1 WHERE id=? AND load<capacity.
    - Insert offer with expires_at computed from Postgres clock_timestamp().
    - Partial unique index uq_offers_one_live_per_order backs up uniqueness at the DB layer.
    """
    ttl = ttl_seconds if ttl_seconds is not None else settings.dispatch_offer_ttl_seconds

    # Read restaurant coords & quick status check before calling Redis GEOSEARCH
    row = (
        await db.execute(
            select(Order.status, Order.rider_id, Restaurant.lat, Restaurant.lng)
            .join(Restaurant, Restaurant.id == Order.restaurant_id)
            .where(Order.id == order_id)
        )
    ).first()
    if row is None:
        return None
    order_status, assigned_rider_id, rest_lat, rest_lng = row
    if order_status != OrderStatus.READY.value or assigned_rider_id is not None:
        return None

    nearby = await find_nearby_online_riders(
        redis=redis,
        lat=rest_lat,
        lng=rest_lng,
        radius_km=radius_km,
        offline_after_seconds=settings.rider_offline_after_seconds,
    )
    if not nearby:
        logger.info("dispatch.no_riders order_id=%s", order_id)
        return None

    candidates = await _prioritize_candidates(db, order_id, nearby)

    for rider_id, dist_km in candidates:
        try:
            # Lock order row first
            order = (
                await db.execute(select(Order).where(Order.id == order_id).with_for_update())
            ).scalar_one_or_none()
            if order is None or order.status != OrderStatus.READY.value or order.rider_id is not None:
                await db.rollback()
                return None

            live_offer_id = (
                await db.execute(
                    select(Offer.id).where(
                        Offer.order_id == order_id,
                        Offer.status.in_([OfferStatus.PENDING.value, OfferStatus.ACCEPTED.value]),
                    )
                )
            ).scalar_one_or_none()
            if live_offer_id is not None:
                await db.rollback()
                return None

            # Atomic capacity reservation (never exceeds capacity under any race)
            reserved_id = (
                await db.execute(
                    update(Rider)
                    .where(Rider.id == rider_id, Rider.load < Rider.capacity)
                    .values(load=Rider.load + 1)
                    .returning(Rider.id)
                )
            ).scalar_one_or_none()
            if reserved_id is None:
                await db.rollback()
                continue

            expires_at = (
                await db.execute(
                    text("SELECT clock_timestamp() + make_interval(secs => :ttl)"),
                    {"ttl": float(ttl)},
                )
            ).scalar_one()

            offer = Offer(
                id=str(uuid4()),
                order_id=order_id,
                rider_id=rider_id,
                status=OfferStatus.PENDING.value,
                expires_at=expires_at,
                capacity_released=False,
            )
            db.add(offer)
            await db.commit()
            await db.refresh(offer)
            logger.info(
                "offer.created order_id=%s offer_id=%s rider_id=%s dist_km=%.3f expires_at=%s",
                order_id,
                offer.id,
                rider_id,
                dist_km,
                offer.expires_at.isoformat(),
            )
            return offer
        except IntegrityError:
            # Another worker created a live offer for this order concurrently.
            await db.rollback()
            return None

    logger.info("dispatch.all_riders_busy order_id=%s tried=%d", order_id, len(candidates))
    return None


async def list_live_offers_for_rider(db: AsyncSession, rider_id: str) -> list[dict[str, str]]:
    """Return live PENDING offers for rider_id using DB clock_timestamp()."""
    rows = (
        await db.execute(
            select(Offer.id, Offer.order_id)
            .where(
                Offer.rider_id == rider_id,
                Offer.status == OfferStatus.PENDING.value,
                Offer.expires_at > text("clock_timestamp()"),
            )
            .order_by(Offer.created_at.asc())
        )
    ).all()
    return [{"offer_id": offer_id, "order_id": order_id} for offer_id, order_id in rows]


async def accept_offer(
    db: AsyncSession,
    rider_id: str,
    offer_id: str,
    redis: Redis | None = None,
) -> dict[str, str]:
    """Accept an offer atomically with strict lock order: order -> offer -> rider."""
    # Unlocked lookup just to discover order_id so we always lock order first.
    meta = (
        await db.execute(select(Offer.order_id, Offer.rider_id).where(Offer.id == offer_id))
    ).first()
    if meta is None:
        raise NotFoundError("Offer not found", code="OFFER_NOT_FOUND")
    order_id, offer_rider_id = meta
    if offer_rider_id != rider_id:
        raise ForbiddenError("This offer belongs to another rider", code="NOT_OFFER_RIDER")

    # Strict lock order: order -> offer -> rider
    order = (
        await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    ).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order not found", code="ORDER_NOT_FOUND")

    offer = (
        await db.execute(select(Offer).where(Offer.id == offer_id).with_for_update())
    ).scalar_one_or_none()
    if offer is None:
        raise NotFoundError("Offer not found", code="OFFER_NOT_FOUND")

    rider = (
        await db.execute(select(Rider).where(Rider.id == rider_id).with_for_update())
    ).scalar_one_or_none()
    if rider is None:
        raise NotFoundError("Rider not found", code="RIDER_NOT_FOUND")

    # Winner repeating accept returns 200 idempotently.
    if offer.status == OfferStatus.ACCEPTED.value and order.rider_id == rider_id:
        return {"offer_id": offer.id, "order_id": order.id, "status": "ACCEPTED"}

    db_now = await _db_clock_now(db)

    offer_status = offer.status
    if offer_status != OfferStatus.PENDING.value:
        await db.rollback()
        raise ConflictError(
            f"Offer is no longer pending (current status: {offer_status})",
            code="OFFER_NOT_AVAILABLE",
        )

    if offer.expires_at <= db_now:
        # Expire & release capacity exactly once right now inside the same transaction.
        offer.status = OfferStatus.EXPIRED.value
        offer.responded_at = db_now
        if not offer.capacity_released:
            rider.load = max(0, rider.load - 1)
            offer.capacity_released = True
        await db.commit()
        logger.info(
            "offer.expired order_id=%s offer_id=%s rider_id=%s reason=late_accept",
            order_id,
            offer_id,
            rider_id,
        )
        raise ConflictError("Offer has expired", code="OFFER_EXPIRED")

    if order.status != OrderStatus.READY.value or order.rider_id is not None:
        offer.status = OfferStatus.CANCELLED.value
        offer.responded_at = db_now
        if not offer.capacity_released:
            rider.load = max(0, rider.load - 1)
            offer.capacity_released = True
        await db.commit()
        raise ConflictError("Order is no longer available for assignment", code="OFFER_NOT_AVAILABLE")

    offer.status = OfferStatus.ACCEPTED.value
    offer.responded_at = db_now
    order.rider_id = rider_id
    rest_row = (
        await db.execute(select(Restaurant.lat, Restaurant.lng).where(Restaurant.id == order.restaurant_id))
    ).first()
    rider_load = rider.load
    rider_capacity = rider.capacity
    await db.commit()

    logger.info(
        "offer.accepted order_id=%s offer_id=%s rider_id=%s rider_load=%d/%d",
        order_id,
        offer_id,
        rider_id,
        rider_load,
        rider_capacity,
    )
    if redis is not None and rest_row is not None and _order_assigned_hooks:
        for hook in _order_assigned_hooks:
            await hook(redis, order, rest_row[0], rest_row[1])
    return {"offer_id": offer_id, "order_id": order_id, "status": "ACCEPTED"}


async def release_order_capacity(db: AsyncSession, order: Order) -> None:
    """Release reserved rider capacity exactly once on order cancel or delivery.

    Called inside update_order_status transaction where `order` is already FOR UPDATE locked.
    Maintains strict lock order: order (already locked) -> offer -> rider.
    """
    offers = (
        await db.execute(
            select(Offer)
            .where(
                Offer.order_id == order.id,
                Offer.status.in_([OfferStatus.PENDING.value, OfferStatus.ACCEPTED.value]),
            )
            .with_for_update()
        )
    ).scalars().all()
    if not offers:
        return

    db_now = await _db_clock_now(db)
    for offer in offers:
        if offer.status == OfferStatus.PENDING.value:
            offer.status = OfferStatus.CANCELLED.value
            offer.responded_at = db_now
        if not offer.capacity_released:
            rider = (
                await db.execute(select(Rider).where(Rider.id == offer.rider_id).with_for_update())
            ).scalar_one_or_none()
            if rider is not None and rider.load > 0:
                rider.load -= 1
            offer.capacity_released = True
            logger.info(
                "offer.released order_id=%s offer_id=%s rider_id=%s order_status=%s",
                order.id,
                offer.id,
                offer.rider_id,
                order.status,
            )


async def expire_one_offer(db: AsyncSession, offer_id: str, order_id: str) -> bool:
    """Expire a single PENDING offer if past clock_timestamp() and release capacity once.

    Returns True if this call expired the offer.
    """
    order = (
        await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    ).scalar_one_or_none()
    offer = (
        await db.execute(select(Offer).where(Offer.id == offer_id).with_for_update())
    ).scalar_one_or_none()
    if offer is None or offer.status != OfferStatus.PENDING.value:
        await db.rollback()
        return False

    db_now = await _db_clock_now(db)
    if offer.expires_at > db_now:
        await db.rollback()
        return False

    rider = (
        await db.execute(select(Rider).where(Rider.id == offer.rider_id).with_for_update())
    ).scalar_one_or_none()

    rider_id = offer.rider_id
    offer.status = OfferStatus.EXPIRED.value
    offer.responded_at = db_now
    if not offer.capacity_released:
        if rider is not None and rider.load > 0:
            rider.load -= 1
        offer.capacity_released = True

    should_requeue = order is not None and order.status == OrderStatus.READY.value and order.rider_id is None
    await db.commit()
    logger.info(
        "offer.expired order_id=%s offer_id=%s rider_id=%s requeue=%s",
        order_id,
        offer_id,
        rider_id,
        should_requeue,
    )
    return should_requeue
