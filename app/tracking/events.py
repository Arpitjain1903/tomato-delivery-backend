import json
import logging
import time
from typing import Any

from redis.asyncio import Redis

from app.orders.models import Order, OrderStatus
from app.riders.location import get_rider_location
from app.tracking.eta import compute_eta_minutes

logger = logging.getLogger(__name__)

ORDER_META_TTL_SECONDS = 86400  # 24h


def track_channel(order_id: str) -> str:
    return f"order:{order_id}:track"


def order_meta_key(order_id: str) -> str:
    return f"order:meta:{order_id}"


def rider_active_orders_key(rider_id: str) -> str:
    return f"rider:active_orders:{rider_id}"


def format_sse_event(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"


async def cache_order_tracking_meta(
    redis: Redis,
    order_id: str,
    status: str,
    restaurant_lat: float,
    restaurant_lng: float,
    drop_lat: float,
    drop_lng: float,
    rider_id: str | None,
) -> None:
    """Store lightweight order tracking metadata in Redis so GPS pings need zero Postgres reads."""
    meta_k = order_meta_key(order_id)
    mapping: dict[str, str] = {
        "order_id": order_id,
        "status": status,
        "restaurant_lat": str(restaurant_lat),
        "restaurant_lng": str(restaurant_lng),
        "drop_lat": str(drop_lat),
        "drop_lng": str(drop_lng),
        "rider_id": rider_id or "",
    }
    async with redis.pipeline(transaction=True) as pipe:
        pipe.hset(meta_k, mapping=mapping)
        pipe.expire(meta_k, ORDER_META_TTL_SECONDS)
        if rider_id:
            if status in {OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value}:
                pipe.srem(rider_active_orders_key(rider_id), order_id)
            else:
                pipe.sadd(rider_active_orders_key(rider_id), order_id)
                pipe.expire(rider_active_orders_key(rider_id), ORDER_META_TTL_SECONDS)
        await pipe.execute()


async def build_tracking_payload(
    order_id: str,
    status: str,
    rider_id: str | None,
    rider_location: dict[str, float] | None,
    restaurant_lat: float,
    restaurant_lng: float,
    drop_lat: float,
    drop_lng: float,
    timestamp: float | None = None,
) -> dict[str, Any]:
    eta_minutes = compute_eta_minutes(
        status=status,
        rider_location=rider_location,
        restaurant_lat=restaurant_lat,
        restaurant_lng=restaurant_lng,
        drop_lat=drop_lat,
        drop_lng=drop_lng,
    )
    return {
        "order_id": order_id,
        "status": status,
        "rider_id": rider_id,
        "rider_location": (
            {"lat": rider_location["lat"], "lng": rider_location["lng"]}
            if rider_location is not None
            else None
        ),
        "eta_minutes": eta_minutes,
        "timestamp": timestamp if timestamp is not None else time.time(),
    }


async def publish_order_status_event(redis: Redis, order: Order) -> None:
    """Publish status change event via Redis pub/sub (registered as post-commit order hook)."""
    meta = await redis.hgetall(order_meta_key(order.id))
    rest_lat = float(meta["restaurant_lat"]) if meta.get("restaurant_lat") else order.drop_lat
    rest_lng = float(meta["restaurant_lng"]) if meta.get("restaurant_lng") else order.drop_lng

    rider_loc = await get_rider_location(redis, order.rider_id) if order.rider_id else None
    payload = await build_tracking_payload(
        order_id=order.id,
        status=order.status,
        rider_id=order.rider_id,
        rider_location=rider_loc,
        restaurant_lat=rest_lat,
        restaurant_lng=rest_lng,
        drop_lat=order.drop_lat,
        drop_lng=order.drop_lng,
    )

    # Batch metadata update + pub/sub publish into a single Redis pipeline.
    meta_k = order_meta_key(order.id)
    mapping: dict[str, str] = {
        "order_id": order.id,
        "status": order.status,
        "restaurant_lat": str(rest_lat),
        "restaurant_lng": str(rest_lng),
        "drop_lat": str(order.drop_lat),
        "drop_lng": str(order.drop_lng),
        "rider_id": order.rider_id or "",
    }
    async with redis.pipeline(transaction=False) as pipe:
        pipe.hset(meta_k, mapping=mapping)
        pipe.expire(meta_k, ORDER_META_TTL_SECONDS)
        if order.rider_id:
            if order.status in {OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value}:
                pipe.srem(rider_active_orders_key(order.rider_id), order.id)
            else:
                pipe.sadd(rider_active_orders_key(order.rider_id), order.id)
                pipe.expire(rider_active_orders_key(order.rider_id), ORDER_META_TTL_SECONDS)
        pipe.publish(track_channel(order.id), json.dumps(payload, separators=(",", ":")))
        await pipe.execute()


async def publish_rider_location_event(
    redis: Redis,
    rider_id: str,
    lat: float,
    lng: float,
    timestamp: float,
) -> None:
    """Fan out a rider GPS ping to all active orders assigned to that rider via Redis pub/sub.

    Performs zero PostgreSQL queries.
    """
    active_orders = await redis.smembers(rider_active_orders_key(rider_id))
    if not active_orders:
        return

    rider_loc = {"lat": lat, "lng": lng, "updated_at": timestamp}
    for order_id in active_orders:
        meta = await redis.hgetall(order_meta_key(order_id))
        if not meta:
            continue
        status = meta.get("status", "")
        if status in {OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value}:
            await redis.srem(rider_active_orders_key(rider_id), order_id)
            continue

        rest_lat = float(meta["restaurant_lat"])
        rest_lng = float(meta["restaurant_lng"])
        drop_lat = float(meta["drop_lat"])
        drop_lng = float(meta["drop_lng"])

        payload = await build_tracking_payload(
            order_id=order_id,
            status=status,
            rider_id=rider_id,
            rider_location=rider_loc,
            restaurant_lat=rest_lat,
            restaurant_lng=rest_lng,
            drop_lat=drop_lat,
            drop_lng=drop_lng,
            timestamp=timestamp,
        )
        await redis.publish(track_channel(order_id), json.dumps(payload, separators=(",", ":")))
