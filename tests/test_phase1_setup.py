from unittest.mock import AsyncMock, patch

import httpx
import pytest

from app.core.config import Settings, normalize_async_database_url
from app.core.errors import ConflictError
from app.main import create_app, start_background_workers, stop_background_workers


@pytest.fixture
def app():
    test_app = create_app()

    @test_app.get("/_test/conflict")
    async def raise_conflict():
        raise ConflictError(
            message="Order already assigned",
            code="ORDER_ALREADY_ASSIGNED",
            details={"order_id": "ord_123"},
        )

    @test_app.get("/_test/validation/{item_id}")
    async def validate_item(item_id: int):
        return {"item_id": item_id}

    @test_app.get("/_test/boom")
    async def raise_boom():
        raise RuntimeError("secret-db-password-leak")

    return test_app


@pytest.fixture
async def client(app):
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


async def test_root_and_openapi_docs(client):
    root_res = await client.get("/")
    assert root_res.status_code == 200
    assert root_res.json()["service"] == "Tomato"
    assert root_res.json()["docs"] == "/docs"

    docs_res = await client.get("/docs")
    assert docs_res.status_code == 200
    assert "swagger" in docs_res.text.lower()

    openapi_res = await client.get("/openapi.json")
    assert openapi_res.status_code == 200
    assert openapi_res.json()["info"]["title"] == "Tomato"


async def test_health_ok(client):
    with (
        patch("app.main.check_db_health", new=AsyncMock(return_value=(True, None))),
        patch("app.main.check_redis_health", new=AsyncMock(return_value=(True, None))),
    ):
        res = await client.get("/health")
    assert res.status_code == 200
    body = res.json()
    assert body["status"] == "ok"
    assert body["checks"]["database"]["ok"] is True
    assert body["checks"]["redis"]["ok"] is True


async def test_health_degraded(client):
    with (
        patch("app.main.check_db_health", new=AsyncMock(return_value=(False, "db down"))),
        patch("app.main.check_redis_health", new=AsyncMock(return_value=(True, None))),
    ):
        res = await client.get("/health")
    assert res.status_code == 503
    body = res.json()
    assert body["status"] == "degraded"
    assert body["checks"]["database"] == {"ok": False, "error": "db down"}
    assert body["checks"]["redis"] == {"ok": True, "error": None}


async def test_error_format_404(client):
    res = await client.get("/does-not-exist")
    assert res.status_code == 404
    body = res.json()
    assert set(body.keys()) == {"error"}
    assert set(body["error"].keys()) == {"code", "message", "details"}
    assert body["error"]["code"] == "NOT_FOUND"


async def test_error_format_app_error(client):
    res = await client.get("/_test/conflict")
    assert res.status_code == 409
    assert res.json() == {
        "error": {
            "code": "ORDER_ALREADY_ASSIGNED",
            "message": "Order already assigned",
            "details": {"order_id": "ord_123"},
        }
    }


async def test_error_format_validation_error(client):
    res = await client.get("/_test/validation/not-an-int")
    assert res.status_code == 422
    body = res.json()
    assert body["error"]["code"] == "VALIDATION_ERROR"
    assert isinstance(body["error"]["details"], list)
    assert body["error"]["details"][0]["field"] == "path.item_id"


async def test_error_format_internal_error_hides_details(client):
    res = await client.get("/_test/boom")
    assert res.status_code == 500
    body = res.json()
    assert body == {
        "error": {
            "code": "INTERNAL_ERROR",
            "message": "An unexpected internal error occurred",
            "details": None,
        }
    }
    assert "secret-db-password-leak" not in res.text


def test_settings_env_override(monkeypatch):
    monkeypatch.setenv("EVAL_ENABLED", "true")
    monkeypatch.setenv("RUN_WORKER", "false")
    monkeypatch.setenv("PAYMENT_WEBHOOK_SECRET", "whsec_custom_test")
    monkeypatch.setenv("DISPATCH_RADIUS_KM", "8.5")
    monkeypatch.setenv("TEST_DATABASE_URL", "postgres://u:p@host:5432/tomato_test?sslmode=require")
    cfg = Settings(_env_file=None)
    assert cfg.eval_enabled is True
    assert cfg.run_worker is False
    assert cfg.payment_webhook_secret == "whsec_custom_test"
    assert cfg.dispatch_radius_km == 8.5
    assert cfg.rider_offline_after_seconds == 60
    assert cfg.dispatch_offer_ttl_seconds == 30
    assert cfg.async_test_database_url == "postgresql+asyncpg://u:p@host:5432/tomato_test?ssl=require"


def test_normalize_async_database_url():
    assert (
        normalize_async_database_url("postgres://user:pass@dpg-123.render.com/tomato")
        == "postgresql+asyncpg://user:pass@dpg-123.render.com/tomato"
    )
    assert (
        normalize_async_database_url(
            "postgresql://user:pass@ep-cool.neon.tech/tomato?sslmode=require&channel_binding=require"
        )
        == "postgresql+asyncpg://user:pass@ep-cool.neon.tech/tomato?ssl=require"
    )
    assert (
        normalize_async_database_url("postgresql+asyncpg://u:p@localhost:5432/tomato")
        == "postgresql+asyncpg://u:p@localhost:5432/tomato"
    )


async def test_run_worker_toggle(app, monkeypatch):
    import asyncio
    from app import main as app_main

    started = False

    async def dummy_worker():
        nonlocal started
        started = True
        await asyncio.sleep(10)

    monkeypatch.setattr(app_main, "WORKER_FACTORIES", [dummy_worker])

    # Disabled: nothing starts
    monkeypatch.setattr(app_main.settings, "run_worker", False)
    tasks = await start_background_workers(app)
    assert tasks == []
    assert started is False

    # Enabled: task starts and cancels cleanly on shutdown
    monkeypatch.setattr(app_main.settings, "run_worker", True)
    tasks = await start_background_workers(app)
    assert len(tasks) == 1
    await asyncio.sleep(0.05)
    assert started is True
    await stop_background_workers(tasks)
    assert tasks[0].cancelled() or tasks[0].done()
