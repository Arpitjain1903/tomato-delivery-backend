import json
import time
from uuid import uuid4

from app.core.config import settings
from app.payments.signature import sign_webhook_payload


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def test_support_ask_grounded_scoped_and_delay_classified(
    api_client, monkeypatch
):
    monkeypatch.setattr(settings, "eval_enabled", True)
    # Exercise factual fallback deterministically when LLM key is absent
    monkeypatch.setattr(settings, "llm_api_key", "")

    actors = (
        await api_client.post(
            "/api/eval/actors",
            json={
                "riders": 0,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 28.6139, "lng": 77.2090},
            },
        )
    ).json()
    cust1, cust2 = actors["customers"][0], actors["customers"][1]
    rest = actors["restaurants"][0]

    # Create unpaid order for cust1
    created = await api_client.post(
        "/api/orders",
        headers={**_auth(cust1["token"]), "Idempotency-Key": f"sup-{uuid4().hex[:8]}"},
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Noodles", "qty": 1, "price": 180.00}],
            "drop": {"lat": 28.62, "lng": 77.21},
        },
    )
    order_id = created.json()["id"]
    total = created.json()["total"]

    # 1. Unpaid order -> PAYMENT_DELAY grounded in real DB state
    ask_unpaid = await api_client.post(
        "/api/support/ask",
        headers=_auth(cust1["token"]),
        json={"question": "Why is my order late?", "order_id": order_id},
    )
    assert ask_unpaid.status_code == 200, ask_unpaid.text
    b1 = ask_unpaid.json()
    assert b1["order_id"] == order_id
    assert b1["order_status"] == "PLACED"
    assert b1["delay_reason"] == "PAYMENT_DELAY"
    assert "PLACED" in b1["answer"]
    assert b1["used_llm"] is False

    # 2. Another customer CANNOT read or infer status for cust1's order
    ask_other = await api_client.post(
        "/api/support/ask",
        headers=_auth(cust2["token"]),
        json={"question": "Where is this order?", "order_id": order_id},
    )
    assert ask_other.status_code == 200
    b_other = ask_other.json()
    assert b_other["order_id"] is None
    assert b_other["order_status"] is None
    assert "PLACED" not in b_other["answer"]

    # 3. Pay, accept, mark READY with no rider -> RIDER_SHORTAGE
    pay_body = json.dumps(
        {
            "id": f"evt_{uuid4().hex[:8]}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": total},
        }
    ).encode("utf-8")
    sig = sign_webhook_payload(settings.payment_webhook_secret, int(time.time()), pay_body)
    pay_res = await api_client.post(
        "/api/payments/webhook",
        content=pay_body,
        headers={"Content-Type": "application/json", "X-Signature": sig},
    )
    assert pay_res.status_code == 200

    await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(rest["token"]), json={"status": "ACCEPTED"}
    )
    await api_client.post(
        f"/api/orders/{order_id}/status", headers=_auth(rest["token"]), json={"status": "READY"}
    )

    # Omit order_id -> resolves cust1's latest order via list_my_recent_orders tool
    ask_ready = await api_client.post(
        "/api/support/ask",
        headers=_auth(cust1["token"]),
        json={"question": "Where is my order?"},
    )
    assert ask_ready.status_code == 200
    b_ready = ask_ready.json()
    assert b_ready["order_id"] == order_id
    assert b_ready["order_status"] == "READY"
    assert b_ready["delay_reason"] == "RIDER_SHORTAGE"
    assert "READY" in b_ready["answer"]
    assert "get_order_status" in b_ready["tool_calls"]
    assert "classify_delay_reason" in b_ready["tool_calls"]
