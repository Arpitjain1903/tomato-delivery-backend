import json
from collections.abc import AsyncGenerator

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.auth.models import Restaurant, User, UserRole
from app.auth.security import get_current_user
from app.core.db import AsyncSessionLocal
from app.core.errors import ForbiddenError, NotFoundError
from app.core.redis import get_redis
from app.orders.models import Order, OrderStatus
from app.riders.location import get_rider_location
from app.tracking.events import (
    build_tracking_payload,
    cache_order_tracking_meta,
    format_sse_event,
    track_channel,
)

router = APIRouter(prefix="/api/orders", tags=["tracking"])

DEFAULT_HEARTBEAT_SECONDS = 15.0


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    return AsyncSessionLocal


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: str,
    request: Request,
    user: User = Depends(get_current_user),
    redis: Redis = Depends(get_redis),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> StreamingResponse:
    """Stream real-time order status, rider GPS location, and ETA via SSE.

    Only the order's customer or an admin may subscribe.
    Opens a short DB session to authorize and fetch the snapshot, closes it
    BEFORE the SSE stream starts, and never holds a DB connection open.
    """
    # Short DB session strictly for auth + initial snapshot; released immediately.
    async with session_factory() as db:
        row = (
            await db.execute(
                select(Order, Restaurant.lat, Restaurant.lng)
                .join(Restaurant, Restaurant.id == Order.restaurant_id)
                .where(Order.id == order_id)
            )
        ).first()
        if row is None:
            raise NotFoundError("Order not found", code="ORDER_NOT_FOUND")

        order, rest_lat, rest_lng = row
        if user.role != UserRole.ADMIN.value and order.customer_id != user.id:
            raise ForbiddenError(
                "Only the order's customer or an admin may track this order",
                code="TRACKING_ACCESS_DENIED",
            )

        status_val = order.status
        rider_id = order.rider_id
        drop_lat = order.drop_lat
        drop_lng = order.drop_lng
    # <-- DB connection is already returned to the pool here!

    channel = track_channel(order_id)
    pubsub = redis.pubsub()
    await pubsub.subscribe(channel)

    await cache_order_tracking_meta(
        redis=redis,
        order_id=order_id,
        status=status_val,
        restaurant_lat=rest_lat,
        restaurant_lng=rest_lng,
        drop_lat=drop_lat,
        drop_lng=drop_lng,
        rider_id=rider_id,
    )
    rider_loc = await get_rider_location(redis, rider_id) if rider_id else None
    snapshot = await build_tracking_payload(
        order_id=order_id,
        status=status_val,
        rider_id=rider_id,
        rider_location=rider_loc,
        restaurant_lat=rest_lat,
        restaurant_lng=rest_lng,
        drop_lat=drop_lat,
        drop_lng=drop_lng,
    )

    heartbeat_seconds = DEFAULT_HEARTBEAT_SECONDS

    async def event_stream() -> AsyncGenerator[str, None]:
        try:
            yield format_sse_event("snapshot", snapshot)
            if snapshot["status"] in {OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value}:
                return

            while True:
                if await request.is_disconnected():
                    break
                msg = await pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=heartbeat_seconds,
                )
                if msg is None:
                    yield ": heartbeat\n\n"
                    continue
                if msg.get("type") != "message":
                    continue
                raw = msg.get("data", "{}")
                try:
                    data = json.loads(raw) if isinstance(raw, str) else raw
                except json.JSONDecodeError:
                    continue
                yield format_sse_event("update", data)
                if data.get("status") in {OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value}:
                    break
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
