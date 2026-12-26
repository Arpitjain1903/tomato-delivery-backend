import asyncio
import json
import time
from uuid import uuid4

from sqlalchemy import func, select

from app.core.config import settings
from app.orders.models import Order
from app.payments.models import PaymentEvent
from app.payments.signature import sign_webhook_payload


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def _create_placed_order(api_client, monkeypatch) -> tuple[str, float, str]:
    monkeypatch.setattr(settings, "eval_enabled", True)
    actors = (
        await api_client.post(
            "/api/eval/actors",
            json={
                "riders": 0,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 28.6139, "lng": 77.2090},
            },
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    created = await api_client.post(
        "/api/orders",
        headers={**_auth(cust["token"]), "Idempotency-Key": f"pay-{uuid4().hex[:8]}"},
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Dal Makhani", "qty": 1, "price": 249.50}],
            "drop": {"lat": 28.62, "lng": 77.21},
        },
    )
    assert created.status_code == 201
    body = created.json()
    return body["id"], body["total"], rest["token"]


async def test_payment_webhook_valid_forged_old_wrong_amount_and_replay(
    api_client, db_session, monkeypatch
):
    secret = settings.payment_webhook_secret
    order_id, total, rest_tok = await _create_placed_order(api_client, monkeypatch)
    now = int(time.time())

    # 1. Forged signature -> 401, paid_at stays None
    valid_body = json.dumps(
        {
            "id": f"evt_{uuid4().hex[:8]}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": total},
        }
    ).encode("utf-8")
    forged_sig = sign_webhook_payload("wrong_secret", now, valid_body)
    forged = await api_client.post(
        "/api/payments/webhook",
        content=valid_body,
        headers={"Content-Type": "application/json", "X-Signature": forged_sig},
    )
    assert forged.status_code == 401
    assert forged.json()["error"]["code"] == "INVALID_SIGNATURE"

    # 2. Old timestamp (> 5 min) -> 401
    old_sig = sign_webhook_payload(secret, now - 360, valid_body)
    old = await api_client.post(
        "/api/payments/webhook",
        content=valid_body,
        headers={"Content-Type": "application/json", "X-Signature": old_sig},
    )
    assert old.status_code == 401
    assert old.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_EXPIRED"

    # 3. Wrong amount -> 400 AMOUNT_MISMATCH, paid_at stays None
    wrong_amt_body = json.dumps(
        {
            "id": f"evt_{uuid4().hex[:8]}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 1.00},
        }
    ).encode("utf-8")
    wrong_amt_sig = sign_webhook_payload(secret, now, wrong_amt_body)
    wrong_amt = await api_client.post(
        "/api/payments/webhook",
        content=wrong_amt_body,
        headers={"Content-Type": "application/json", "X-Signature": wrong_amt_sig},
    )
    assert wrong_amt.status_code == 400
    assert wrong_amt.json()["error"]["code"] == "AMOUNT_MISMATCH"

    order_unpaid = (await db_session.execute(select(Order).where(Order.id == order_id))).scalar_one()
    assert order_unpaid.paid_at is None

    # 4. Valid signed webhook -> 200, sets paid_at, allows restaurant ACCEPTED
    ok_sig = sign_webhook_payload(secret, now, valid_body)
    ok = await api_client.post(
        "/api/payments/webhook",
        content=valid_body,
        headers={"Content-Type": "application/json", "X-Signature": ok_sig},
    )
    assert ok.status_code == 200, ok.text
    assert ok.json()["duplicate"] is False
    assert ok.json()["paid"] is True

    await db_session.refresh(order_unpaid)
    first_paid_at = order_unpaid.paid_at
    assert first_paid_at is not None

    acc = await api_client.post(
        f"/api/orders/{order_id}/status",
        headers=_auth(rest_tok),
        json={"status": "ACCEPTED"},
    )
    assert acc.status_code == 200
    assert acc.json()["status"] == "ACCEPTED"

    # 5. Replayed webhook (sequential + 5 parallel replays) -> duplicate=True, paid_at unchanged, 1 event row
    replays = await asyncio.gather(
        *[
            api_client.post(
                "/api/payments/webhook",
                content=valid_body,
                headers={"Content-Type": "application/json", "X-Signature": ok_sig},
            )
            for _ in range(5)
        ]
    )
    assert all(r.status_code == 200 and r.json()["duplicate"] is True for r in replays)

    await db_session.refresh(order_unpaid)
    assert order_unpaid.paid_at == first_paid_at
    evt_count = (
        await db_session.execute(
            select(func.count(PaymentEvent.id)).where(PaymentEvent.order_id == order_id)
        )
    ).scalar_one()
    assert evt_count == 1
