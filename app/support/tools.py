from datetime import datetime, timezone
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.models import Restaurant, User, UserRole
from app.orders.models import Order, OrderStatus
from app.riders.location import find_nearby_online_riders, get_rider_location
from app.tracking.eta import compute_eta_minutes


def _scope_filter(stmt, user: User):
    if user.role == UserRole.ADMIN.value:
        return stmt
    if user.role == UserRole.CUSTOMER.value:
        return stmt.where(Order.customer_id == user.id)
    if user.role == UserRole.RESTAURANT.value:
        return stmt.where(Order.restaurant_id == user.id)
    if user.role == UserRole.RIDER.value:
        return stmt.where(Order.rider_id == user.id)
    return stmt.where(False)


async def _load_scoped_order(
    db: AsyncSession, user: User, order_id: str
) -> tuple[Order, float, float] | None:
    stmt = (
        select(Order, Restaurant.lat, Restaurant.lng)
        .join(Restaurant, Restaurant.id == Order.restaurant_id)
        .where(Order.id == order_id)
    )
    stmt = _scope_filter(stmt, user)
    row = (await db.execute(stmt)).first()
    if row is None:
        return None
    return row[0], float(row[1]), float(row[2])


async def tool_list_my_recent_orders(
    db: AsyncSession,
    user: User,
    limit: int = 5,
) -> dict[str, Any]:
    """Return the asking user's most recent orders."""
    stmt = _scope_filter(select(Order).order_by(Order.created_at.desc()).limit(max(1, min(limit, 10))), user)
    orders = (await db.execute(stmt)).scalars().all()
    return {
        "orders": [
            {
                "order_id": o.id,
                "status": o.status,
                "total": float(o.total),
                "paid": o.paid_at is not None,
                "created_at": o.created_at.isoformat() if o.created_at else None,
            }
            for o in orders
        ]
    }


async def tool_get_order_status(
    db: AsyncSession,
    redis: Redis,
    user: User,
    order_id: str,
) -> dict[str, Any]:
    """Fetch verified real-time order state and ETA scoped to the asking user."""
    loaded = await _load_scoped_order(db, user, order_id)
    if loaded is None:
        return {"found": False, "order_id": order_id, "reason": "Order not found or not accessible"}

    order, rest_lat, rest_lng = loaded
    rider_loc = await get_rider_location(redis, order.rider_id) if order.rider_id else None
    eta = compute_eta_minutes(
        status=order.status,
        rider_location=rider_loc,
        restaurant_lat=rest_lat,
        restaurant_lng=rest_lng,
        drop_lat=order.drop_lat,
        drop_lng=order.drop_lng,
    )
    return {
        "found": True,
        "order_id": order.id,
        "status": order.status,
        "total": float(order.total),
        "paid": order.paid_at is not None,
        "rider_assigned": order.rider_id is not None,
        "rider_online": rider_loc is not None,
        "eta_minutes": eta,
        "created_at": order.created_at.isoformat() if order.created_at else None,
        "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
        "ready_at": order.ready_at.isoformat() if order.ready_at else None,
        "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
        "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
        "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
    }


async def tool_classify_delay_reason(
    db: AsyncSession,
    redis: Redis,
    user: User,
    order_id: str,
) -> dict[str, Any]:
    """Classify operational delay reason strictly from real DB timestamps and Redis state."""
    loaded = await _load_scoped_order(db, user, order_id)
    if loaded is None:
        return {"found": False, "order_id": order_id, "reason_code": "NOT_FOUND"}

    order, rest_lat, rest_lng = loaded
    now = datetime.now(timezone.utc)
    status = order.status

    if status == OrderStatus.DELIVERED.value:
        return {"found": True, "order_id": order.id, "reason_code": "DELIVERED", "explanation": "Order has already been delivered."}
    if status == OrderStatus.CANCELLED.value:
        return {"found": True, "order_id": order.id, "reason_code": "CANCELLED", "explanation": "Order was cancelled."}

    if status == OrderStatus.PLACED.value:
        if order.paid_at is None:
            return {
                "found": True,
                "order_id": order.id,
                "reason_code": "PAYMENT_DELAY",
                "explanation": "Payment has not been confirmed yet, so the restaurant cannot accept the order.",
            }
        wait_min = (now - order.paid_at).total_seconds() / 60.0
        if wait_min >= 5.0:
            return {
                "found": True,
                "order_id": order.id,
                "reason_code": "RESTAURANT_DELAY",
                "explanation": f"Order was paid {wait_min:.1f} minutes ago and is waiting for restaurant acceptance.",
            }
        return {"found": True, "order_id": order.id, "reason_code": "ON_TRACK", "explanation": "Payment confirmed; awaiting restaurant acceptance."}

    if status == OrderStatus.ACCEPTED.value:
        base = order.accepted_at or order.created_at
        prep_min = (now - base).total_seconds() / 60.0 if base else 0.0
        if prep_min >= 15.0:
            return {
                "found": True,
                "order_id": order.id,
                "reason_code": "RESTAURANT_DELAY",
                "explanation": f"Restaurant has been preparing this order for {prep_min:.1f} minutes.",
            }
        return {"found": True, "order_id": order.id, "reason_code": "ON_TRACK", "explanation": "Restaurant is preparing your order."}

    if status == OrderStatus.READY.value:
        if order.rider_id is None:
            nearby = await find_nearby_online_riders(redis, lat=rest_lat, lng=rest_lng)
            return {
                "found": True,
                "order_id": order.id,
                "reason_code": "RIDER_SHORTAGE",
                "nearby_online_riders": len(nearby),
                "explanation": (
                    f"Order is ready and waiting for a rider to accept "
                    f"({len(nearby)} online rider(s) nearby)."
                ),
            }
        return {
            "found": True,
            "order_id": order.id,
            "reason_code": "PICKUP_PENDING",
            "explanation": "A rider is assigned and heading to the restaurant to pick up the order.",
        }

    if status == OrderStatus.PICKED_UP.value:
        transit_min = (now - order.picked_up_at).total_seconds() / 60.0 if order.picked_up_at else 0.0
        if transit_min >= 25.0:
            return {
                "found": True,
                "order_id": order.id,
                "reason_code": "TRAFFIC_OR_TRANSIT_DELAY",
                "explanation": f"Order has been in transit for {transit_min:.1f} minutes.",
            }
        return {"found": True, "order_id": order.id, "reason_code": "ON_TRACK", "explanation": "Rider has picked up the order and is on the way."}

    return {"found": True, "order_id": order.id, "reason_code": "UNKNOWN", "explanation": f"Current order status is {status}."}
