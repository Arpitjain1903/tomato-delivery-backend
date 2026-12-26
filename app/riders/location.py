import time
from collections.abc import Awaitable, Callable

from redis.asyncio import Redis

from app.core.config import settings

RIDERS_GEO_KEY = "riders:geo"
RIDERS_LAST_SEEN_KEY = "riders:last_seen"

# Phase 6 (tracking) hooks into live location pings without touching Postgres.
LocationUpdateHook = Callable[[Redis, str, float, float, float], Awaitable[None]]
_location_update_hooks: list[LocationUpdateHook] = []


def register_location_update_hook(hook: LocationUpdateHook) -> None:
    if hook not in _location_update_hooks:
        _location_update_hooks.append(hook)


async def update_rider_location(
    redis: Redis,
    rider_id: str,
    lat: float,
    lng: float,
    timestamp: float | None = None,
) -> float:
    """Write rider GPS coordinates to Redis GEO and freshness sorted set in one pipeline.

    Note: Redis GEOADD expects (longitude, latitude, member) ordering.
    No PostgreSQL write occurs on location pings.
    """
    ts = timestamp if timestamp is not None else time.time()
    async with redis.pipeline(transaction=True) as pipe:
        pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, rider_id))
        pipe.zadd(RIDERS_LAST_SEEN_KEY, {rider_id: ts})
        await pipe.execute()

    for hook in _location_update_hooks:
        await hook(redis, rider_id, lat, lng, ts)

    return ts


async def is_rider_online(
    redis: Redis,
    rider_id: str,
    offline_after_seconds: int | None = None,
    now: float | None = None,
) -> bool:
    ttl = offline_after_seconds if offline_after_seconds is not None else settings.rider_offline_after_seconds
    current = now if now is not None else time.time()
    last_seen = await redis.zscore(RIDERS_LAST_SEEN_KEY, rider_id)
    if last_seen is None:
        return False
    return (current - float(last_seen)) < ttl


async def get_rider_location(
    redis: Redis,
    rider_id: str,
    offline_after_seconds: int | None = None,
    now: float | None = None,
) -> dict[str, float] | None:
    """Return rider {lat, lng, updated_at} if online, else None."""
    ttl = offline_after_seconds if offline_after_seconds is not None else settings.rider_offline_after_seconds
    current = now if now is not None else time.time()
    last_seen = await redis.zscore(RIDERS_LAST_SEEN_KEY, rider_id)
    if last_seen is None or (current - float(last_seen)) >= ttl:
        return None
    pos = await redis.geopos(RIDERS_GEO_KEY, rider_id)
    if not pos or pos[0] is None:
        return None
    lng, lat = pos[0]
    return {"lat": float(lat), "lng": float(lng), "updated_at": float(last_seen)}


async def find_nearby_online_riders(
    redis: Redis,
    lat: float,
    lng: float,
    radius_km: float | None = None,
    offline_after_seconds: int | None = None,
    limit: int = 50,
    now: float | None = None,
) -> list[tuple[str, float]]:
    """Return nearest online riders within radius_km as [(rider_id, dist_km), ...].

    Verifies last_seen immediately so riders silent for >= offline_after_seconds
    are excluded even before the periodic cleanup job removes them.
    """
    radius = radius_km if radius_km is not None else settings.dispatch_radius_km
    ttl = offline_after_seconds if offline_after_seconds is not None else settings.rider_offline_after_seconds
    current = now if now is not None else time.time()
    cutoff = current - ttl

    hits = await redis.geosearch(
        RIDERS_GEO_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius,
        unit="km",
        sort="ASC",
        count=limit,
        withdist=True,
    )
    if not hits:
        return []

    rider_ids = [item[0] for item in hits]
    async with redis.pipeline(transaction=False) as pipe:
        for rid in rider_ids:
            pipe.zscore(RIDERS_LAST_SEEN_KEY, rid)
        scores = await pipe.execute()

    online: list[tuple[str, float]] = []
    for (rid, dist), last_seen in zip(hits, scores):
        if last_seen is not None and float(last_seen) >= cutoff:
            online.append((rid, float(dist)))
    return online


async def cleanup_offline_riders(
    redis: Redis,
    offline_after_seconds: int | None = None,
    now: float | None = None,
) -> int:
    """Remove riders silent for >= offline_after_seconds from last_seen and GEO index."""
    ttl = offline_after_seconds if offline_after_seconds is not None else settings.rider_offline_after_seconds
    current = now if now is not None else time.time()
    cutoff = current - ttl

    stale_riders = await redis.zrangebyscore(RIDERS_LAST_SEEN_KEY, "-inf", f"({cutoff}")
    if not stale_riders:
        return 0

    async with redis.pipeline(transaction=True) as pipe:
        pipe.zrem(RIDERS_LAST_SEEN_KEY, *stale_riders)
        pipe.zrem(RIDERS_GEO_KEY, *stale_riders)  # GEO sets are stored as sorted sets in Redis
        await pipe.execute()
    return len(stale_riders)
