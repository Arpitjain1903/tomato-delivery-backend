import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy import select, update

from app.auth.models import Restaurant, User, UserRole
from app.auth.security import create_access_token, hash_password
from app.core.config import settings
from app.orders.models import Order
from app.riders.location import RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY, update_rider_location
from app.tracking import router as tracking_router
from app.tracking.eta import compute_eta_minutes, haversine_km
from app.tracking.events import (
    cache_order_tracking_meta,
    order_meta_key,
    rider_active_orders_key,
    track_channel,
)


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_eta_haversine_includes_pickup_leg_before_picked_up():
    # Restaurant at (28.6139, 77.2090), rider 1.5km north, drop 2km south
    rest_lat, rest_lng = 28.6139, 77.2090
    rider_loc = {"lat": 28.6274, "lng": 77.2090}
    drop_lat, drop_lng = 28.5959, 77.2090

    pickup_leg = haversine_km(rider_loc["lat"], rider_loc["lng"], rest_lat, rest_lng)
    drop_leg = haversine_km(rest_lat, rest_lng, drop_lat, drop_lng)
    assert 1.4 < pickup_leg < 1.6
    assert 1.9 < drop_leg < 2.1

    eta_ready = compute_eta_minutes(
        "READY", rider_loc, rest_lat, rest_lng, drop_lat, drop_lng, avg_speed_kmh=30.0
    )
    eta_picked = compute_eta_minutes(
        "PICKED_UP", rider_loc, rest_lat, rest_lng, drop_lat, drop_lng, avg_speed_kmh=30.0
    )
    assert eta_ready is not None and eta_picked is not None
    # READY includes pickup leg + drop leg; PICKED_UP is rider -> drop (different distance)
    expected_ready = round(((pickup_leg + drop_leg) / 30.0) * 60.0, 1)
    expected_picked = round(
        (haversine_km(rider_loc["lat"], rider_loc["lng"], drop_lat, drop_lng) / 30.0) * 60.0, 1
    )
    assert eta_ready == expected_ready
    assert eta_picked == expected_picked
    assert compute_eta_minutes("DELIVERED", rider_loc, rest_lat, rest_lng, drop_lat, drop_lng) == 0.0
    assert compute_eta_minutes("CANCELLED", rider_loc, rest_lat, rest_lng, drop_lat, drop_lng) is None


async def test_sse_tracking_auth_snapshot_live_ping_and_no_held_db_conn(
    api_client, app_with_db, db_session, test_session_factory, test_redis, monkeypatch
):
    await test_redis.delete(RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY)
    monkeypatch.setattr(settings, "eval_enabled", True)

    actors = (
        await api_client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 28.6139, "lng": 77.2090},
                "rider_capacity": 2,
            },
        )
    ).json()
    cust1, cust2 = actors["customers"][0], actors["customers"][1]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    rest_row = (
        await db_session.execute(select(Restaurant).where(Restaurant.id == rest["id"]))
    ).scalar_one()

    # Create admin
    admin_id = str(uuid4())
    db_session.add(
        User(
            id=admin_id,
            email=f"admin-{admin_id[:8]}@tomato.local",
            password_hash=hash_password("adminpass123"),
            role=UserRole.ADMIN.value,
            full_name="Track Admin",
        )
    )
    await db_session.commit()
    admin_tok = create_access_token(admin_id, UserRole.ADMIN.value)

    # Place order, mark paid, READY, assign rider
    created = await api_client.post(
        "/api/orders",
        headers={**_auth(cust1["token"]), "Idempotency-Key": "track-1"},
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Paneer", "qty": 1, "price": 250.00}],
            "drop": {"lat": rest_row.lat + 0.02, "lng": rest_row.lng},
        },
    )
    order_id = created.json()["id"]

    await db_session.execute(
        update(Order)
        .where(Order.id == order_id)
        .values(paid_at=datetime.now(timezone.utc), rider_id=rider["id"], status="READY")
    )
    await db_session.commit()
    await update_rider_location(test_redis, rider["id"], lat=rest_row.lat + 0.01, lng=rest_row.lng)

    # Another customer gets 403
    denied = await api_client.get(f"/api/orders/{order_id}/track", headers=_auth(cust2["token"]))
    assert denied.status_code == 403
    assert denied.json()["error"]["code"] == "TRACKING_ACCESS_DENIED"

    # Track active open DB sessions to prove ZERO DB connections stay open during SSE stream
    open_sessions = 0

    class CountingSessionFactory:
        @asynccontextmanager
        async def __call__(self):
            nonlocal open_sessions
            open_sessions += 1
            try:
                async with test_session_factory() as s:
                    yield s
            finally:
                open_sessions -= 1

    factory_wrapper = CountingSessionFactory()
    app_with_db.dependency_overrides[tracking_router.get_session_factory] = lambda: factory_wrapper
    monkeypatch.setattr(tracking_router, "DEFAULT_HEARTBEAT_SECONDS", 15.0)

    # Real Redis pub/sub subscriber verifies events emitted by POST /api/riders/:id/location
    # and verifies DB session count == 0 once response streaming begins.
    pubsub = test_redis.pubsub()
    await pubsub.subscribe(track_channel(order_id))
    await cache_order_tracking_meta(
        test_redis,
        order_id=order_id,
        status="READY",
        restaurant_lat=rest_row.lat,
        restaurant_lng=rest_row.lng,
        drop_lat=rest_row.lat + 0.02,
        drop_lng=rest_row.lng,
        rider_id=rider["id"],
    )

    try:
        # Rider sends a live GPS ping -> triggers Redis pub/sub update
        ping = await api_client.post(
            f"/api/riders/{rider['id']}/location",
            headers=_auth(rider["token"]),
            json={"lat": rest_row.lat + 0.005, "lng": rest_row.lng},
        )
        assert ping.status_code == 200

        # Receive published location event from Redis pub/sub
        received = None
        for _ in range(10):
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
            if msg and msg.get("type") == "message":
                received = json.loads(msg["data"])
                break
        assert received is not None
        assert received["order_id"] == order_id
        assert received["status"] == "READY"
        assert received["rider_location"]["lat"] == round(rest_row.lat + 0.005, 6) or abs(
            received["rider_location"]["lat"] - (rest_row.lat + 0.005)
        ) < 1e-5
        assert received["eta_minutes"] is not None and received["eta_minutes"] > 0

        # Verify DB session is NOT held open during SSE snapshot + event streaming (admin check)
        await db_session.execute(
            update(Order).where(Order.id == order_id).values(status="DELIVERED")
        )
        await db_session.commit()

        async with api_client.stream(
            "GET", f"/api/orders/{order_id}/track", headers=_auth(admin_tok)
        ) as stream:
            assert stream.status_code == 200
            assert stream.headers["content-type"].startswith("text/event-stream")
            assert open_sessions == 0  # DB connection already released!
            body = await stream.aread()
            text_body = body.decode("utf-8")
            assert "event: snapshot" in text_body
            assert '"status":"DELIVERED"' in text_body
            assert '"eta_minutes":0.0' in text_body
    finally:
        await pubsub.unsubscribe(track_channel(order_id))
        await pubsub.aclose()
        await test_redis.delete(
            RIDERS_GEO_KEY,
            RIDERS_LAST_SEEN_KEY,
            order_meta_key(order_id),
            rider_active_orders_key(rider["id"]),
        )
