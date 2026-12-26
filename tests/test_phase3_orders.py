import asyncio
from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy import func, select, update

from app.auth.models import User, UserRole
from app.auth.security import create_access_token, hash_password
from app.core.config import settings
from app.orders.models import Order, OrderStatus


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def _seed_actors(api_client, monkeypatch, riders=1, restaurants=1, customers=2):
    monkeypatch.setattr(settings, "eval_enabled", True)
    res = await api_client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": {"lat": 28.6139, "lng": 77.2090},
            "rider_capacity": 2,
        },
    )
    assert res.status_code == 200, res.text
    return res.json()


async def _create_admin(db_session) -> tuple[str, str]:
    admin_id = str(uuid4())
    db_session.add(
        User(
            id=admin_id,
            email=f"admin-{admin_id[:8]}@tomato.local",
            password_hash=hash_password("adminpass123"),
            role=UserRole.ADMIN.value,
            full_name="Admin User",
        )
    )
    await db_session.commit()
    return admin_id, create_access_token(admin_id, UserRole.ADMIN.value)


async def test_create_order_computes_total_and_rejects_injected_fields(api_client, monkeypatch):
    actors = await _seed_actors(api_client, monkeypatch, customers=1, restaurants=1, riders=0)
    cust_tok = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]

    # Missing Idempotency-Key -> 400
    missing_key = await api_client.post(
        "/api/orders",
        headers=_auth(cust_tok),
        json={
            "restaurant_id": rest_id,
            "items": [{"name": "Pizza", "qty": 2, "price": 125.50}],
            "drop": {"lat": 28.62, "lng": 77.21},
        },
    )
    assert missing_key.status_code == 400
    assert missing_key.json()["error"]["code"] == "IDEMPOTENCY_KEY_REQUIRED"

    # Injecting paid_at or total is rejected
    inject = await api_client.post(
        "/api/orders",
        headers={**_auth(cust_tok), "Idempotency-Key": "inject-1"},
        json={
            "restaurant_id": rest_id,
            "items": [{"name": "Pizza", "qty": 1, "price": 100.00}],
            "drop": {"lat": 28.62, "lng": 77.21},
            "total": 1.00,
            "paid_at": "2026-01-01T00:00:00Z",
        },
    )
    assert inject.status_code == 422

    # Valid order computes total on server
    ok = await api_client.post(
        "/api/orders",
        headers={**_auth(cust_tok), "Idempotency-Key": "key-1"},
        json={
            "restaurant_id": rest_id,
            "items": [
                {"name": "Margherita", "qty": 2, "price": 199.95},
                {"name": "Cola", "qty": 1, "price": 50.10},
            ],
            "drop": {"lat": 28.62, "lng": 77.21},
        },
    )
    assert ok.status_code == 201, ok.text
    body = ok.json()
    assert body["id"]
    assert body["status"] == "PLACED"
    assert body["total"] == 450.0
    assert body["paid_at"] is None


async def test_idempotency_same_body_replays_and_diff_body_conflicts(api_client, monkeypatch):
    actors = await _seed_actors(api_client, monkeypatch, customers=1, restaurants=1, riders=0)
    cust_tok = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]

    payload = {
        "restaurant_id": rest_id,
        "items": [{"name": "Burger", "qty": 1, "price": 150.00}],
        "drop": {"lat": 28.62, "lng": 77.21},
    }
    r1 = await api_client.post("/api/orders", headers={**_auth(cust_tok), "Idempotency-Key": "idem-1"}, json=payload)
    r2 = await api_client.post("/api/orders", headers={**_auth(cust_tok), "Idempotency-Key": "idem-1"}, json=payload)
    assert r1.status_code == 201
    assert r2.status_code == 200
    assert r1.json()["id"] == r2.json()["id"]

    diff_payload = {
        "restaurant_id": rest_id,
        "items": [{"name": "Burger", "qty": 2, "price": 150.00}],
        "drop": {"lat": 28.62, "lng": 77.21},
    }
    r3 = await api_client.post(
        "/api/orders", headers={**_auth(cust_tok), "Idempotency-Key": "idem-1"}, json=diff_payload
    )
    assert r3.status_code == 409
    assert r3.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


async def test_20_parallel_creates_same_idempotency_key_give_one_order(
    api_client, db_session, monkeypatch
):
    actors = await _seed_actors(api_client, monkeypatch, customers=1, restaurants=1, riders=0)
    cust_tok = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    payload = {
        "restaurant_id": rest_id,
        "items": [{"name": "Biryani", "qty": 1, "price": 280.00}],
        "drop": {"lat": 28.62, "lng": 77.21},
    }

    async def send_one():
        return await api_client.post(
            "/api/orders",
            headers={**_auth(cust_tok), "Idempotency-Key": "parallel-key-20"},
            json=payload,
        )

    responses = await asyncio.gather(*[send_one() for _ in range(20)])
    statuses = [r.status_code for r in responses]
    assert all(s in (200, 201) for s in statuses), statuses
    order_ids = {r.json()["id"] for r in responses}
    assert len(order_ids) == 1

    count = (await db_session.execute(select(func.count(Order.id)))).scalar_one()
    assert count == 1


async def test_order_state_machine_and_illegal_transitions(api_client, db_session, monkeypatch):
    actors = await _seed_actors(api_client, monkeypatch, customers=2, restaurants=1, riders=2)
    cust_tok = actors["customers"][0]["token"]
    other_cust_tok = actors["customers"][1]["token"]
    rest_id = actors["restaurants"][0]["id"]
    rest_tok = actors["restaurants"][0]["token"]
    rider_id = actors["riders"][0]["id"]
    rider_tok = actors["riders"][0]["token"]
    other_rider_tok = actors["riders"][1]["token"]

    res = await api_client.post(
        "/api/orders",
        headers={**_auth(cust_tok), "Idempotency-Key": "sm-1"},
        json={
            "restaurant_id": rest_id,
            "items": [{"name": "Pasta", "qty": 1, "price": 300.00}],
            "drop": {"lat": 28.62, "lng": 77.21},
        },
    )
    order_id = res.json()["id"]

    # Another customer cannot read the order
    denied = await api_client.get(f"/api/orders/{order_id}", headers=_auth(other_cust_tok))
    assert denied.status_code == 403

    # Cannot skip PLACED -> READY
    skip = await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(rest_tok), json={"status": "READY"}
    )
    assert skip.status_code == 409

    # Cannot ACCEPT before paid_at is set
    unpaid = await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(rest_tok), json={"status": "ACCEPTED"}
    )
    assert unpaid.status_code == 409
    assert unpaid.json()["error"]["code"] == "ORDER_NOT_PAID"

    # Simulate payment webhook setting paid_at directly in DB
    await db_session.execute(
        update(Order).where(Order.id == order_id).values(paid_at=datetime.now(timezone.utc))
    )
    await db_session.commit()

    # Restaurant accepts and marks READY
    acc = await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(rest_tok), json={"status": "ACCEPTED"}
    )
    assert acc.status_code == 200
    assert acc.json()["status"] == "ACCEPTED"

    ready = await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(rest_tok), json={"status": "READY"}
    )
    assert ready.status_code == 200
    assert ready.json()["status"] == "READY"

    # Customer cannot cancel once READY
    late_cust_cancel = await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(cust_tok), json={"status": "CANCELLED"}
    )
    assert late_cust_cancel.status_code == 409

    # Simulate rider assignment directly in DB (Phase 5 dispatch handles this in prod)
    await db_session.execute(update(Order).where(Order.id == order_id).values(rider_id=rider_id))
    await db_session.commit()

    # Unassigned rider cannot mark PICKED_UP
    wrong_rider = await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(other_rider_tok), json={"status": "PICKED_UP"}
    )
    assert wrong_rider.status_code == 409

    # Assigned rider picks up
    picked = await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(rider_tok), json={"status": "PICKED_UP"}
    )
    assert picked.status_code == 200
    assert picked.json()["status"] == "PICKED_UP"

    # Restaurant cannot cancel once PICKED_UP
    late_rest_cancel = await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(rest_tok), json={"status": "CANCELLED"}
    )
    assert late_rest_cancel.status_code == 409

    # Assigned rider delivers
    delivered = await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(rider_tok), json={"status": "DELIVERED"}
    )
    assert delivered.status_code == 200
    assert delivered.json()["status"] == "DELIVERED"

    # Admin cannot cancel after DELIVERED
    _, admin_tok = await _create_admin(db_session)
    admin_cancel = await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(admin_tok), json={"status": "CANCELLED"}
    )
    assert admin_cancel.status_code == 409


async def test_cancellation_rules_allowed_paths(api_client, db_session, monkeypatch):
    actors = await _seed_actors(api_client, monkeypatch, customers=1, restaurants=1, riders=1)
    cust_tok = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    rest_tok = actors["restaurants"][0]["token"]
    rider_id = actors["riders"][0]["id"]
    rider_tok = actors["riders"][0]["token"]
    _, admin_tok = await _create_admin(db_session)

    async def place(key: str) -> str:
        r = await api_client.post(
            "/api/orders",
            headers={**_auth(cust_tok), "Idempotency-Key": key},
            json={
                "restaurant_id": rest_id,
                "items": [{"name": "Dosa", "qty": 1, "price": 120.00}],
                "drop": {"lat": 28.62, "lng": 77.21},
            },
        )
        return r.json()["id"]

    # 1. Customer cancels while PLACED
    o1 = await place("cancel-cust")
    c1 = await api_client.post(f"/api/orders/{o1}/status", headers=_auth(cust_tok), json={"status": "CANCELLED"})
    assert c1.status_code == 200 and c1.json()["status"] == "CANCELLED"

    # 2. Restaurant cancels while READY
    o2 = await place("cancel-rest")
    await db_session.execute(
        update(Order).where(Order.id == o2).values(paid_at=datetime.now(timezone.utc))
    )
    await db_session.commit()
    await api_client.post(f"/api/orders/{o2}/status", headers=_auth(rest_tok), json={"status": "ACCEPTED"})
    await api_client.post(f"/api/orders/{o2}/status", headers=_auth(rest_tok), json={"status": "READY"})
    c2 = await api_client.post(f"/api/orders/{o2}/status", headers=_auth(rest_tok), json={"status": "CANCELLED"})
    assert c2.status_code == 200 and c2.json()["status"] == "CANCELLED"

    # 3. Admin cancels while PICKED_UP
    o3 = await place("cancel-admin")
    await db_session.execute(
        update(Order).where(Order.id == o3).values(paid_at=datetime.now(timezone.utc), rider_id=rider_id)
    )
    await db_session.commit()
    await api_client.post(f"/api/orders/{o3}/status", headers=_auth(rest_tok), json={"status": "ACCEPTED"})
    await api_client.post(f"/api/orders/{o3}/status", headers=_auth(rest_tok), json={"status": "READY"})
    await api_client.post(f"/api/orders/{o3}/status", headers=_auth(rider_tok), json={"status": "PICKED_UP"})
    c3 = await api_client.post(f"/api/orders/{o3}/status", headers=_auth(admin_tok), json={"status": "CANCELLED"})
    assert c3.status_code == 200 and c3.json()["status"] == "CANCELLED"
