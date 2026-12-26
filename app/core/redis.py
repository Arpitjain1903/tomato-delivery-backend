from redis.asyncio import Redis

from app.core.config import settings

_redis_client: Redis | None = None


def init_redis(redis_url: str | None = None) -> Redis:
    """Initialize the global async Redis client (idempotent)."""
    global _redis_client
    if _redis_client is None:
        _redis_client = Redis.from_url(
            redis_url or settings.redis_url,
            decode_responses=True,
            health_check_interval=30,
        )
    return _redis_client


def get_redis() -> Redis:
    """FastAPI dependency returning the shared async Redis client."""
    if _redis_client is None:
        return init_redis()
    return _redis_client


async def check_redis_health() -> tuple[bool, str | None]:
    """Verify Redis connectivity with PING."""
    try:
        client = get_redis()
        await client.ping()
        return True, None
    except Exception as exc:  # pragma: no cover - verified via mock in unit tests
        return False, str(exc)


async def close_redis() -> None:
    """Close the global async Redis client cleanly on shutdown."""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None
