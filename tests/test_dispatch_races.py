import asyncio
from datetime import datetime, timezone
from uuid import uuid4

import pytest
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import IntegrityError

from app.auth.models import Restaurant, Rider
from app.core.config import settings
from app.dispatch.models import Offer, OfferStatus
from app.dispatch.queue import DISPATCH_QUEUED_KEY, DISPATCH_QUEUE_KEY
from app.dispatch.service import accept_offer, create_offer_for_order
from app.dispatch.sweeper import sweep_once
from app.dispatch.worker import process_one_dispatch_item
from app.orders.models import Order
from app.riders.location import RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY, update_rider_location


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def _cleanup_redis(redis) -> None:
    await redis.delete(RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY, DISPATCH_QUEUE_KEY, DISPATCH_QUEUED_KEY)


async def _setup_scenario(
    api_client,
    db_session,
    redis,
    monkeypatch,
    riders_count: int = 3,
    rider_capacity: int = 2,
    orders_count: int = 1,
):
    await _cleanup_redis(redis)
    monkeypatch.setattr(settings, "eval_enabled", True)
    res = await api_client.post(
        "/api/eval/actors",
        json={
            "riders": riders_count,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 28.6139, "lng": 77.2090},
            "rider_capacity": rider_capacity,
        },
    )
    assert res.status_code == 200, res.text
    actors = res.json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    riders = actors["riders"]

    rest_row = (
        await db_session.execute(select(Restaurant).where(Restaurant.id == rest["id"]))
    ).scalar_one()

    # Create orders concurrently to avoid exhausting the 60s rider TTL over remote DB latency.
    async def create_one(i: int) -> str:
        created = await api_client.post(
            "/api/orders",
            headers={**_auth(cust["token"]), "Idempotency-Key": f"disp-{uuid4().hex[:8]}-{i}"},
            json={
                "restaurant_id": rest["id"],
                "items": [{"name": "Thali", "qty": 1, "price": 200.00}],
                "drop": {"lat": rest_row.lat + 0.01, "lng": rest_row.lng + 0.01},
            },
        )
        assert created.status_code == 201, created.text
        return created.json()["id"]

    order_ids = list(await asyncio.gather(*[create_one(i) for i in range(orders_count)]))

    # Mark orders paid directly (Phase 7 webhook does this in prod)
    await db_session.execute(
        update(Order).where(Order.id.in_(order_ids)).values(paid_at=datetime.now(timezone.utc))
    )
    await db_session.commit()

    # Ping riders right before READY so they are fresh (<60s last_seen) when dispatch runs
    for idx, rider in enumerate(riders):
        lat = rest_row.lat + (idx + 1) * 0.001
        lng = rest_row.lng
        await update_rider_location(redis, rider["id"], lat=lat, lng=lng)

    # Move orders PLACED -> ACCEPTED -> READY (which pushes order_id onto Redis queue AFTER commit)
    async def make_ready(oid: str) -> None:
        a = await api_client.post(
            f"/api/orders/{oid}/status", headers=_auth(rest["token"]), json={"status": "ACCEPTED"}
        )
        assert a.status_code == 200, a.text
        r = await api_client.post(
            f"/api/orders/{oid}/status", headers=_auth(rest["token"]), json={"status": "READY"}
        )
        assert r.status_code == 200, r.text

    await asyncio.gather(*[make_ready(oid) for oid in order_ids])

    return {
        "restaurant": rest,
        "customer": cust,
        "riders": riders,
        "order_ids": order_ids,
    }


async def test_ready_order_queues_and_worker_offers_nearest_rider(
    api_client, db_session, test_session_factory, test_redis, monkeypatch
):
    sc = await _setup_scenario(
        api_client, db_session, test_redis, monkeypatch, riders_count=3, rider_capacity=2, orders_count=1
    )
    order_id = sc["order_ids"][0]
    nearest_rider = sc["riders"][0]

    # HTTP READY transition MUST NOT have created an offer inline
    offers_before = (
        await db_session.execute(select(func.count(Offer.id)).where(Offer.order_id == order_id))
    ).scalar_one()
    assert offers_before == 0

    # Queue holds the order ID
    assert await test_redis.llen(DISPATCH_QUEUE_KEY) == 1

    # Worker consumes queue and offers to nearest rider
    processed = await process_one_dispatch_item(test_session_factory, test_redis, timeout=1)
    assert processed == order_id

    # Exact contract for GET /api/riders/:id/offers
    res = await api_client.get(
        f"/api/riders/{nearest_rider['id']}/offers",
        headers=_auth(nearest_rider["token"]),
    )
    assert res.status_code == 200
    body = res.json()
    assert list(body.keys()) == ["offers"]
    assert len(body["offers"]) == 1
    assert set(body["offers"][0].keys()) == {"offer_id", "order_id"}
    assert body["offers"][0]["order_id"] == order_id

    # Other riders have no offers
    other = await api_client.get(
        f"/api/riders/{sc['riders'][1]['id']}/offers",
        headers=_auth(sc["riders"][1]["token"]),
    )
    assert other.json() == {"offers": []}

    # Nearest rider load reserved atomically (0 -> 1)
    rider_row = (
        await db_session.execute(select(Rider).where(Rider.id == nearest_rider["id"]))
    ).scalar_one()
    assert rider_row.load == 1

    await _cleanup_redis(test_redis)


async def test_partial_unique_index_blocks_two_live_offers(
    api_client, db_session, test_session_factory, test_redis, monkeypatch
):
    sc = await _setup_scenario(
        api_client, db_session, test_redis, monkeypatch, riders_count=2, rider_capacity=2, orders_count=1
    )
    order_id = sc["order_ids"][0]
    await process_one_dispatch_item(test_session_factory, test_redis, timeout=1)

    expires_at = (
        await db_session.execute(text("SELECT clock_timestamp() + interval '30 seconds'"))
    ).scalar_one()
    db_session.add(
        Offer(
            id=str(uuid4()),
            order_id=order_id,
            rider_id=sc["riders"][1]["id"],
            status=OfferStatus.PENDING.value,
            expires_at=expires_at,
            capacity_released=False,
        )
    )
    with pytest.raises(IntegrityError):
        await db_session.commit()
    await db_session.rollback()
    await _cleanup_redis(test_redis)


@pytest.mark.parametrize("round_num", [1, 2, 3])
async def test_20_parallel_accepts_give_one_winner_and_idempotent_repeat(
    api_client, db_session, test_session_factory, test_redis, monkeypatch, round_num
):
    sc = await _setup_scenario(
        api_client, db_session, test_redis, monkeypatch, riders_count=4, rider_capacity=2, orders_count=1
    )
    order_id = sc["order_ids"][0]
    # Also simulate 20 parallel offer creation calls racing on the same READY order!
    async def race_create():
        async with test_session_factory() as s:
            return await create_offer_for_order(s, test_redis, order_id)

    created_offers = await asyncio.gather(*[race_create() for _ in range(10)])
    live_created = [o for o in created_offers if o is not None]
    assert len(live_created) == 1
    winning_offer = live_created[0]

    # Race 20 parallel accept requests: winning rider + 19 competing rider attempts
    async def race_accept(idx: int):
        rider = sc["riders"][0] if idx == 0 else sc["riders"][idx % len(sc["riders"])]
        return await api_client.post(
            f"/api/riders/{rider['id']}/offers/{winning_offer.id}/accept",
            headers=_auth(rider["token"]),
        )

    responses = await asyncio.gather(*[race_accept(i) for i in range(20)])
    status_counts = {}
    for r in responses:
        status_counts[r.status_code] = status_counts.get(r.status_code, 0) + 1

    # Exactly the owning rider gets 200 (idempotent repeats OK), all other riders get 403
    assert 200 in status_counts, status_counts
    assert status_counts.get(403, 0) > 0, status_counts
    assert set(status_counts.keys()).issubset({200, 403})

    # Order has exactly ONE assigned rider, and that rider's load is exactly 1
    order_row = (await db_session.execute(select(Order).where(Order.id == order_id))).scalar_one()
    assert order_row.rider_id == winning_offer.rider_id

    rider_row = (
        await db_session.execute(select(Rider).where(Rider.id == winning_offer.rider_id))
    ).scalar_one()
    assert rider_row.load == 1

    total_live = (
        await db_session.execute(
            select(func.count(Offer.id)).where(
                Offer.order_id == order_id,
                Offer.status.in_([OfferStatus.PENDING.value, OfferStatus.ACCEPTED.value]),
            )
        )
    ).scalar_one()
    assert total_live == 1
    await _cleanup_redis(test_redis)


@pytest.mark.parametrize("round_num", [1, 2])
async def test_many_ready_orders_never_exceed_rider_capacity(
    api_client, db_session, test_session_factory, test_redis, monkeypatch, round_num
):
    # 3 riders x capacity 2 = 6 total slots; 10 READY orders dispatched in parallel!
    sc = await _setup_scenario(
        api_client, db_session, test_redis, monkeypatch, riders_count=3, rider_capacity=2, orders_count=10
    )

    async def dispatch_one(oid: str):
        async with test_session_factory() as s:
            return await create_offer_for_order(s, test_redis, oid)

    results = await asyncio.gather(*[dispatch_one(oid) for oid in sc["order_ids"]])
    created = [o for o in results if o is not None]
    assert len(created) == 6  # Exactly total fleet capacity!

    riders_db = (
        await db_session.execute(
            select(Rider).where(Rider.id.in_([r["id"] for r in sc["riders"]]))
        )
    ).scalars().all()
    assert all(0 <= r.load <= r.capacity for r in riders_db)
    assert sum(r.load for r in riders_db) == 6
    await _cleanup_redis(test_redis)


async def test_expired_offer_cannot_be_accepted_and_releases_capacity(
    api_client, db_session, test_session_factory, test_redis, monkeypatch
):
    sc = await _setup_scenario(
        api_client, db_session, test_redis, monkeypatch, riders_count=2, rider_capacity=1, orders_count=1
    )
    order_id = sc["order_ids"][0]
    await process_one_dispatch_item(test_session_factory, test_redis, timeout=1)

    offer = (await db_session.execute(select(Offer).where(Offer.order_id == order_id))).scalar_one()
    r0 = sc["riders"][0]

    # Force offer expiry in DB clock time
    await db_session.execute(
        update(Offer)
        .where(Offer.id == offer.id)
        .values(expires_at=text("clock_timestamp() - interval '5 seconds'"))
    )
    await db_session.commit()

    # Live offers list must exclude expired offer
    live = await api_client.get(f"/api/riders/{r0['id']}/offers", headers=_auth(r0["token"]))
    assert live.json() == {"offers": []}

    # Late accept returns 409 OFFER_EXPIRED
    late = await api_client.post(
        f"/api/riders/{r0['id']}/offers/{offer.id}/accept",
        headers=_auth(r0["token"]),
    )
    assert late.status_code == 409
    assert late.json()["error"]["code"] == "OFFER_EXPIRED"

    # Capacity released back to 0 and order still unassigned
    await db_session.refresh(offer)
    r0_db = (await db_session.execute(select(Rider).where(Rider.id == r0["id"]))).scalar_one()
    order_db = (await db_session.execute(select(Order).where(Order.id == order_id))).scalar_one()
    assert r0_db.load == 0
    assert order_db.rider_id is None
    assert offer.status == OfferStatus.EXPIRED.value
    assert offer.capacity_released is True

    await _cleanup_redis(test_redis)


async def test_timed_out_offer_sweeps_and_moves_to_next_rider(
    api_client, db_session, test_session_factory, test_redis, monkeypatch
):
    sc = await _setup_scenario(
        api_client, db_session, test_redis, monkeypatch, riders_count=2, rider_capacity=2, orders_count=1
    )
    order_id = sc["order_ids"][0]
    r0, r1 = sc["riders"][0], sc["riders"][1]

    # 1. Worker offers to nearest rider r0
    await process_one_dispatch_item(test_session_factory, test_redis, timeout=1)
    first_offer = (
        await db_session.execute(select(Offer).where(Offer.order_id == order_id))
    ).scalar_one()
    assert first_offer.rider_id == r0["id"]

    # 2. Force timeout on first offer
    await db_session.execute(
        update(Offer)
        .where(Offer.id == first_offer.id)
        .values(expires_at=text("clock_timestamp() - interval '2 seconds'"))
    )
    await db_session.commit()

    # 3. Sweeper expires first offer, releases r0 capacity, and re-queues the order
    summary = await sweep_once(test_session_factory, test_redis)
    assert summary["expired"] == 1
    assert summary["requeued"] >= 1

    r0_db = (await db_session.execute(select(Rider).where(Rider.id == r0["id"]))).scalar_one()
    assert r0_db.load == 0

    # 4. Worker pops re-queued order and MUST offer to r1 (untried) before retrying r0!
    await process_one_dispatch_item(test_session_factory, test_redis, timeout=1)
    second_offer = (
        await db_session.execute(
            select(Offer).where(Offer.order_id == order_id, Offer.status == OfferStatus.PENDING.value)
        )
    ).scalar_one()
    assert second_offer.rider_id == r1["id"]

    r1_db = (await db_session.execute(select(Rider).where(Rider.id == r1["id"]))).scalar_one()
    assert r1_db.load == 1

    # 5. If sweeper runs with a READY order having no live offer, it re-queues automatically (crash recovery)
    await _cleanup_redis(test_redis)
    await update_rider_location(test_redis, r1["id"], lat=28.615, lng=77.209)
    await db_session.execute(
        update(Offer)
        .where(Offer.id == second_offer.id)
        .values(expires_at=text("clock_timestamp() - interval '2 seconds'"))
    )
    await db_session.commit()
    summary2 = await sweep_once(test_session_factory, test_redis)
    assert summary2["expired"] == 1
    assert await test_redis.llen(DISPATCH_QUEUE_KEY) == 1

    # Running sweeper again MUST NOT duplicate the already-queued READY order ID
    summary3 = await sweep_once(test_session_factory, test_redis)
    assert summary3["requeued"] == 0
    assert await test_redis.llen(DISPATCH_QUEUE_KEY) == 1

    await _cleanup_redis(test_redis)


async def test_cancel_and_delivery_release_capacity_exactly_once(
    api_client, db_session, test_session_factory, test_redis, monkeypatch
):
    sc = await _setup_scenario(
        api_client, db_session, test_redis, monkeypatch, riders_count=2, rider_capacity=2, orders_count=2
    )
    o_cancel, o_deliver = sc["order_ids"]
    rest_tok = sc["restaurant"]["token"]

    # Dispatch both orders
    await process_one_dispatch_item(test_session_factory, test_redis, timeout=1)
    await process_one_dispatch_item(test_session_factory, test_redis, timeout=1)

    offers = (
        await db_session.execute(
            select(Offer).where(Offer.order_id.in_([o_cancel, o_deliver]))
        )
    ).scalars().all()
    offer_by_order = {o.order_id: o for o in offers}
    rider_tok_by_id = {r["id"]: r["token"] for r in sc["riders"]}

    r_cancel = offer_by_order[o_cancel].rider_id
    r_deliver = offer_by_order[o_deliver].rider_id

    # Cancel o_cancel while PENDING offer holds capacity -> releases slot once
    c_res = await api_client.post(
        f"/api/orders/{o_cancel}/status",
        headers=_auth(rest_tok),
        json={"status": "CANCELLED"},
    )
    assert c_res.status_code == 200, c_res.text

    # Trying to accept the cancelled order's offer fails with 409
    bad_acc = await api_client.post(
        f"/api/riders/{r_cancel}/offers/{offer_by_order[o_cancel].id}/accept",
        headers=_auth(rider_tok_by_id[r_cancel]),
    )
    assert bad_acc.status_code == 409

    # Accept, pick up, and deliver o_deliver -> releases slot once
    acc_res = await api_client.post(
        f"/api/riders/{r_deliver}/offers/{offer_by_order[o_deliver].id}/accept",
        headers=_auth(rider_tok_by_id[r_deliver]),
    )
    assert acc_res.status_code == 200, acc_res.text

    pick_res = await api_client.post(
        f"/api/orders/{o_deliver}/status",
        headers=_auth(rider_tok_by_id[r_deliver]),
        json={"status": "PICKED_UP"},
    )
    assert pick_res.status_code == 200, pick_res.text

    del_res = await api_client.post(
        f"/api/orders/{o_deliver}/status",
        headers=_auth(rider_tok_by_id[r_deliver]),
        json={"status": "DELIVERED"},
    )
    assert del_res.status_code == 200, del_res.text

    # All riders are back to load == 0 (no leak, no double release below 0)
    riders_db = (
        await db_session.execute(
            select(Rider).where(Rider.id.in_([r["id"] for r in sc["riders"]]))
        )
    ).scalars().all()
    assert all(r.load == 0 for r in riders_db)

    await _cleanup_redis(test_redis)
