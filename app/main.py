from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.core.config import settings
from app.core.db import check_db_health, dispose_db
from app.core.errors import register_exception_handlers
from app.core.redis import check_redis_health, close_redis, init_redis


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
    init_redis()
    try:
        yield
    finally:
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
