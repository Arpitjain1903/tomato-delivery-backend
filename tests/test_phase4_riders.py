import time

from app.core.config import settings
from app.riders.location import (
    RIDERS_GEO_KEY,
    RIDERS_LAST_SEEN_KEY,
    cleanup_offline_riders,
    find_nearby_online_riders,
    get_rider_location,
    update_rider_location,
)


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def test_location_update_auth_validation_and_redis_geo(api_client, test_redis, monkeypatch):
    await test_redis.delete(RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY)
    monkeypatch.setattr(settings, "eval_enabled", True)

    res = await api_client.post(
        "/api/eval/actors",
        json={"riders": 2, "restaurants": 0, "customers": 1, "near": {"lat": 28.6139, "lng": 77.2090}},
    )
    actors = res.json()
    r1 = actors["riders"][0]
    r2 = actors["riders"][1]
    cust = actors["customers"][0]

    # Wrong rider -> 403
    wrong = await api_client.post(
        f"/api/riders/{r1['id']}/location",
        headers=_auth(r2["token"]),
        json={"lat": 28.6139, "lng": 77.2090},
    )
    assert wrong.status_code == 403

    # Customer -> 403
    as_cust = await api_client.post(
        f"/api/riders/{r1['id']}/location",
        headers=_auth(cust["token"]),
        json={"lat": 28.6139, "lng": 77.2090},
    )
    assert as_cust.status_code == 403

    # Invalid lat/lng -> 422
    bad_lat = await api_client.post(
        f"/api/riders/{r1['id']}/location",
        headers=_auth(r1["token"]),
        json={"lat": 95.0, "lng": 77.2090},
    )
    assert bad_lat.status_code == 422

    # Valid updates for r1 (near) and r2 (farther)
    ok1 = await api_client.post(
        f"/api/riders/{r1['id']}/location",
        headers=_auth(r1["token"]),
        json={"lat": 28.6140, "lng": 77.2091},
    )
    ok2 = await api_client.post(
        f"/api/riders/{r2['id']}/location",
        headers=_auth(r2["token"]),
        json={"lat": 28.6300, "lng": 77.2090},
    )
    assert ok1.status_code == 200
    assert ok2.status_code == 200

    # Nearest-first ordering
    nearby = await find_nearby_online_riders(test_redis, lat=28.6139, lng=77.2090, radius_km=5.0)
    assert [rid for rid, _ in nearby] == [r1["id"], r2["id"]]
    assert nearby[0][1] < nearby[1][1]

    loc = await get_rider_location(test_redis, r1["id"])
    assert loc is not None
    assert abs(loc["lat"] - 28.6140) < 1e-4
    assert abs(loc["lng"] - 77.2091) < 1e-4

    await test_redis.delete(RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY)


async def test_silent_rider_excluded_and_cleaned_up(test_redis):
    await test_redis.delete(RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY)
    now = time.time()

    await update_rider_location(test_redis, "rider-fresh", lat=28.6140, lng=77.2090, timestamp=now - 10)
    await update_rider_location(test_redis, "rider-silent", lat=28.6139, lng=77.2090, timestamp=now - 65)

    # Even before cleanup runs, silent rider MUST be excluded immediately
    nearby = await find_nearby_online_riders(
        test_redis, lat=28.6139, lng=77.2090, radius_km=5.0, offline_after_seconds=60, now=now
    )
    assert [rid for rid, _ in nearby] == ["rider-fresh"]

    # Periodic cleanup removes silent rider from both sorted set and GEO set
    removed = await cleanup_offline_riders(test_redis, offline_after_seconds=60, now=now)
    assert removed == 1
    assert await test_redis.zscore(RIDERS_LAST_SEEN_KEY, "rider-silent") is None
    assert await test_redis.geopos(RIDERS_GEO_KEY, "rider-silent") == [None]
    assert await test_redis.zscore(RIDERS_LAST_SEEN_KEY, "rider-fresh") is not None

    await test_redis.delete(RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY)
