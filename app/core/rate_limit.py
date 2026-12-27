import logging
import time

import jwt
from fastapi import Depends, Request, Response
from redis.asyncio import Redis

from app.core.config import settings
from app.core.errors import RateLimitedError
from app.core.redis import get_redis

logger = logging.getLogger(__name__)

# Atomic fixed-window counter: increments and ensures TTL is set on first hit.
_RATE_LIMIT_LUA = """
local current = redis.call('INCR', KEYS[1])
if current == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return {current, redis.call('TTL', KEYS[1])}
"""

_EXEMPT_PREFIXES = (
    "/api/eval",
    "/api/payments/webhook",
    "/health",
    "/docs",
    "/redoc",
    "/openapi.json",
)


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


def _extract_subject_if_valid(request: Request) -> str | None:
    auth = request.headers.get("authorization", "")
    if not auth.lower().startswith("bearer "):
        return None
    token = auth[7:].strip()
    if not token:
        return None
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub"]},
        )
        sub = payload.get("sub")
        return str(sub) if sub else None
    except jwt.InvalidTokenError:
        return None


def _rule_for_path(path: str) -> tuple[str, int]:
    if path.startswith("/api/support/"):
        return "support", settings.rate_limit_support_per_min
    if path in ("/api/auth/login", "/api/auth/register"):
        return "auth", settings.rate_limit_auth_per_min
    return "api", settings.rate_limit_per_user_per_min


async def enforce_rate_limit(
    request: Request,
    response: Response,
    redis: Redis = Depends(get_redis),
) -> None:
    """Enforce Redis-backed per-actor (JWT sub) / per-IP fixed-window rate limits.

    - Exempts /health, /docs, /api/eval/*, and /api/payments/webhook.
    - Keys authenticated calls by JWT `sub` so 100 riders behind one evaluator IP
      never starve each other.
    - Fails open if Redis is temporarily unavailable.
    """
    if not settings.rate_limit_enabled:
        return

    path = request.url.path
    if path == "/" or any(path.startswith(prefix) for prefix in _EXEMPT_PREFIXES):
        return

    bucket, limit = _rule_for_path(path)
    window_seconds = 60
    subject = _extract_subject_if_valid(request)
    identity = f"u:{subject}" if subject else f"ip:{_client_ip(request)}"
    window_id = int(time.time() // window_seconds)
    redis_key = f"rl:{bucket}:{identity}:{window_id}"

    try:
        count_raw, ttl_raw = await redis.eval(_RATE_LIMIT_LUA, 1, redis_key, window_seconds)
        count = int(count_raw)
        ttl = max(1, int(ttl_raw))
    except Exception as exc:
        logger.warning("rate_limit.fail_open error=%s", type(exc).__name__)
        return

    remaining = max(0, limit - count)
    response.headers["X-RateLimit-Limit"] = str(limit)
    response.headers["X-RateLimit-Remaining"] = str(remaining)

    if count > limit:
        raise RateLimitedError(
            message=f"Rate limit exceeded for {bucket} endpoint ({limit}/min)",
            code="RATE_LIMITED",
            details={
                "bucket": bucket,
                "limit": limit,
                "window_seconds": window_seconds,
                "retry_after_seconds": ttl,
            },
            retry_after=ttl,
        )
