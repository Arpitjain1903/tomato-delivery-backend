import time

from app.core.config import settings


async def _cleanup_rl_keys(redis) -> None:
    keys = [k async for k in redis.scan_iter("rl:*")]
    if keys:
        await redis.delete(*keys)


async def test_rate_limit_blocks_excess_and_exempts_eval_and_health(
    api_client, test_redis, monkeypatch
):
    await _cleanup_rl_keys(test_redis)
    monkeypatch.setattr(settings, "rate_limit_enabled", True)
    monkeypatch.setattr(settings, "eval_enabled", True)
    monkeypatch.setattr(settings, "rate_limit_support_per_min", 2)
    monkeypatch.setattr(settings, "rate_limit_auth_per_min", 2)

    try:
        # 1. /api/eval/actors is EXEMPT even under tight limits
        for _ in range(4):
            r = await api_client.post(
                "/api/eval/actors",
                json={"riders": 0, "restaurants": 0, "customers": 1, "near": {"lat": 28.61, "lng": 77.21}},
            )
            assert r.status_code == 200
        cust_tok = r.json()["customers"][0]["token"]

        # 2. /api/support/ask allows 2/min then returns 429 with standard error format & Retry-After
        headers = {"Authorization": f"Bearer {cust_tok}"}
        s1 = await api_client.post("/api/support/ask", headers=headers, json={"question": "Where is my order?"})
        s2 = await api_client.post("/api/support/ask", headers=headers, json={"question": "Where is my order?"})
        s3 = await api_client.post("/api/support/ask", headers=headers, json={"question": "Where is my order?"})
        assert s1.status_code == 200
        assert s2.status_code == 200
        assert s1.headers.get("x-ratelimit-limit") == "2"
        assert s2.headers.get("x-ratelimit-remaining") == "0"
        assert s3.status_code == 429
        assert s3.headers.get("retry-after") is not None
        assert s3.json()["error"]["code"] == "RATE_LIMITED"

        # 3. /api/payments/webhook is EXEMPT (never dropped by rate limiter)
        for _ in range(4):
            w = await api_client.post(
                "/api/payments/webhook",
                content=b"{}",
                headers={"Content-Type": "application/json", "X-Signature": f"t={int(time.time())},v1={'0'*64}"},
            )
            # Signature fails with 401 — NOT 429!
            assert w.status_code == 401

        # 4. Separate customer behind same IP gets their own independent bucket (keyed by JWT sub)
        other_tok = (
            await api_client.post(
                "/api/eval/actors",
                json={"riders": 0, "restaurants": 0, "customers": 1, "near": {"lat": 28.61, "lng": 77.21}},
            )
        ).json()["customers"][0]["token"]
        so = await api_client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {other_tok}"},
            json={"question": "Where is my order?"},
        )
        assert so.status_code == 200
    finally:
        await _cleanup_rl_keys(test_redis)
