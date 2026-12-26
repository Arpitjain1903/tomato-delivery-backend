from collections.abc import AsyncGenerator

import httpx
import pytest
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import settings
from app.core.db import get_db
from app.core.redis import get_redis
from app.main import create_app
from app.tracking.router import get_session_factory


def _require_test_urls() -> tuple[str, str]:
    if not settings.async_test_database_url:
        raise RuntimeError("TEST_DATABASE_URL must be set in .env for integration tests")
    if not settings.test_redis_url:
        raise RuntimeError("TEST_REDIS_URL must be set in .env for integration tests")
    return settings.async_test_database_url, settings.test_redis_url


@pytest.fixture
async def test_engine():
    db_url, _ = _require_test_urls()
    # Function-scoped pool: reuses TLS connections to hosted Postgres within a test
    # while disposing cleanly at teardown to prevent cross-loop reuse errors.
    engine = create_async_engine(
        db_url,
        pool_size=15,
        max_overflow=10,
        pool_pre_ping=True,
        connect_args={"timeout": 15, "command_timeout": 15},
    )
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
async def test_session_factory(test_engine):
    return async_sessionmaker(
        bind=test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )


@pytest.fixture
async def clean_db(test_engine) -> AsyncGenerator[None, None]:
    async with test_engine.begin() as conn:
        tables = (
            await conn.execute(
                text(
                    "SELECT tablename FROM pg_tables "
                    "WHERE schemaname = 'public' AND tablename != 'alembic_version'"
                )
            )
        ).scalars().all()
        if tables:
            joined = ", ".join(f'"{t}"' for t in tables)
            await conn.execute(text(f"TRUNCATE TABLE {joined} CASCADE"))
    yield


@pytest.fixture
async def test_redis() -> AsyncGenerator[Redis, None]:
    _, redis_url = _require_test_urls()
    client = Redis.from_url(redis_url, decode_responses=True)
    try:
        yield client
    finally:
        await client.aclose()


@pytest.fixture
async def app_with_db(test_session_factory, test_redis, clean_db):
    app = create_app()

    async def override_get_db():
        async with test_session_factory() as session:
            yield session

    def override_get_redis():
        return test_redis

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_redis] = override_get_redis
    app.dependency_overrides[get_session_factory] = lambda: test_session_factory
    yield app
    app.dependency_overrides.clear()


@pytest.fixture
async def api_client(app_with_db) -> AsyncGenerator[httpx.AsyncClient, None]:
    transport = httpx.ASGITransport(app=app_with_db, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
async def db_session(test_session_factory, clean_db) -> AsyncGenerator[AsyncSession, None]:
    async with test_session_factory() as session:
        yield session
