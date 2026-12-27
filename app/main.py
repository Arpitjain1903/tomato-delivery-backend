import asyncio
import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator, Callable, Coroutine, Any

from fastapi import Depends, FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.auth.router import router as auth_router
from app.core.config import settings
from app.core.db import check_db_health, dispose_db
from app.core.errors import register_exception_handlers
from app.core.rate_limit import enforce_rate_limit
from app.core.redis import check_redis_health, close_redis, init_redis
from app.dispatch.queue import enqueue_order_for_dispatch
from app.dispatch.router import router as dispatch_router
from app.dispatch.service import register_order_assigned_hook, release_order_capacity
from app.dispatch.sweeper import dispatch_sweeper_loop
from app.dispatch.worker import dispatch_worker_loop
from app.eval.router import router as eval_router
from app.orders.router import router as orders_router
from app.payments.router import router as payments_router
from app.orders.service import (
    register_order_ready_hook,
    register_order_release_hook,
    register_order_status_hook,
)
from app.riders.location import get_rider_location, register_location_update_hook
from app.riders.router import router as riders_router
from app.support.router import router as support_router
from app.tracking.events import (
    build_tracking_payload,
    cache_order_tracking_meta,
    publish_order_status_event,
    publish_rider_location_event,
    track_channel,
)
from app.tracking.router import router as tracking_router

logger = logging.getLogger(__name__)

# In-process queue-driven dispatch worker and 1s sweeper tasks (gated by RUN_WORKER).
WorkerFactory = Callable[[], Coroutine[Any, Any, None]]
WORKER_FACTORIES: list[WorkerFactory] = [dispatch_worker_loop, dispatch_sweeper_loop]


async def _on_order_assigned(redis, order, rest_lat: float, rest_lng: float) -> None:
    import json

    await cache_order_tracking_meta(
        redis=redis,
        order_id=order.id,
        status=order.status,
        restaurant_lat=rest_lat,
        restaurant_lng=rest_lng,
        drop_lat=order.drop_lat,
        drop_lng=order.drop_lng,
        rider_id=order.rider_id,
    )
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
    await redis.publish(track_channel(order.id), json.dumps(payload, separators=(",", ":")))


async def _on_order_ready_priority(redis, order_id: str) -> None:
    await enqueue_order_for_dispatch(redis, order_id, priority=True)


register_order_ready_hook(_on_order_ready_priority)
register_order_release_hook(release_order_capacity)
register_order_status_hook(publish_order_status_event)
register_location_update_hook(publish_rider_location_event)
register_order_assigned_hook(_on_order_assigned)


async def start_background_workers(app: FastAPI) -> list[asyncio.Task[Any]]:
    """Start registered asyncio background workers when RUN_WORKER=true."""
    tasks: list[asyncio.Task[Any]] = []
    if not settings.run_worker:
        logger.info("RUN_WORKER=false; skipping in-process dispatch worker and sweeper")
        app.state.background_tasks = tasks
        return tasks

    for factory in WORKER_FACTORIES:
        task = asyncio.create_task(factory(), name=getattr(factory, "__name__", "worker"))
        tasks.append(task)

    logger.info("RUN_WORKER=true; started %d background worker task(s)", len(tasks))
    app.state.background_tasks = tasks
    return tasks


async def stop_background_workers(tasks: list[asyncio.Task[Any]]) -> None:
    """Cancel and await background worker tasks cleanly on shutdown."""
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    init_redis()
    tasks = await start_background_workers(app)
    try:
        yield
    finally:
        await stop_background_workers(tasks)
        await close_redis()
        await dispose_db()


def create_app() -> FastAPI:
    app = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        description=(
            "Real-time food delivery backend for 50,000 orders/day with "
            "concurrency-safe async dispatch, Redis GEO tracking, SSE updates, "
            "signed payment webhooks, and grounded AI support."
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        dependencies=[Depends(enforce_rate_limit)],
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    register_exception_handlers(app)

    app.include_router(auth_router)
    app.include_router(eval_router)
    app.include_router(orders_router)
    app.include_router(riders_router)
    app.include_router(dispatch_router)
    app.include_router(tracking_router)
    app.include_router(payments_router)
    app.include_router(support_router)

    @app.get("/", tags=["system"])
    async def root() -> dict[str, str]:
        return {
            "service": settings.app_name,
            "version": settings.app_version,
            "docs": "/docs",
        }

    @app.get("/health", tags=["system"])
    async def health() -> JSONResponse:
        db_ok, db_error = await check_db_health()
        redis_ok, redis_error = await check_redis_health()

        overall_ok = db_ok and redis_ok
        payload = {
            "status": "ok" if overall_ok else "degraded",
            "checks": {
                "database": {"ok": db_ok, "error": db_error},
                "redis": {"ok": redis_ok, "error": redis_error},
            },
        }
        return JSONResponse(status_code=200 if overall_ok else 503, content=payload)

    return app


app = create_app()
