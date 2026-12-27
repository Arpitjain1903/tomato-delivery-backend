"""Tomato load & concurrency simulator.

Drives N moving riders and M orders over T seconds through the REAL HTTP API
(with the async dispatch worker + 1s sweeper running) and signed payment webhooks.

Usage:
    python scripts/simulator.py --base-url http://127.0.0.1:8000 --riders 100 --orders 300 --duration 120

Reports:
    - Double assignments (invariant: must be 0)
    - Capacity violations (invariant: must be 0)
    - Unassigned / delivered order counts
    - Order creation, webhook, READY, and assignment latencies (p50 / p95 / max)
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import statistics
import time
from collections import Counter, defaultdict
from uuid import uuid4

import httpx

CITY_CENTER = (28.6139, 77.2090)


def sign_webhook(secret: str, raw_body: bytes) -> str:
    ts = int(time.time())
    digest = hmac.new(
        secret.encode("utf-8"), f"{ts}.".encode("utf-8") + raw_body, hashlib.sha256
    ).hexdigest()
    return f"t={ts},v1={digest}"


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((p / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def fmt_lat(label: str, samples_ms: list[float]) -> str:
    if not samples_ms:
        return f"  {label:<22} n=0"
    return (
        f"  {label:<22} n={len(samples_ms):<4} "
        f"p50={pct(samples_ms, 50):.0f}ms  "
        f"p95={pct(samples_ms, 95):.0f}ms  "
        f"max={max(samples_ms):.0f}ms  "
        f"avg={statistics.mean(samples_ms):.0f}ms"
    )


async def run_simulation(
    base_url: str,
    riders_count: int,
    restaurants_count: int,
    customers_count: int,
    orders_count: int,
    duration_seconds: float,
    rider_capacity: int,
    webhook_secret: str,
    ping_interval: float,
    poll_interval: float,
    drain_seconds: float,
) -> int:
    lat_create: list[float] = []
    lat_webhook: list[float] = []
    lat_ready: list[float] = []
    lat_assign: list[float] = []
    lat_ping: list[float] = []
    lat_poll: list[float] = []

    ready_at_by_order: dict[str, float] = {}
    order_winners: dict[str, set[str]] = defaultdict(set)
    rider_inflight: dict[str, set[str]] = defaultdict(set)
    rider_max_seen: dict[str, int] = defaultdict(int)
    delivered_orders: set[str] = set()
    all_order_ids: list[str] = []
    created_order_set: set[str] = set()
    errors: list[str] = []
    status_codes: Counter[int] = Counter()

    stop_event = asyncio.Event()
    limits = httpx.Limits(max_connections=150, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=base_url, timeout=60.0, limits=limits) as client:
        print(
            f"[sim] Seeding actors: riders={riders_count} restaurants={restaurants_count} "
            f"customers={customers_count} capacity={rider_capacity}"
        )
        seed_res = await client.post(
            "/api/eval/actors",
            json={
                "riders": riders_count,
                "restaurants": restaurants_count,
                "customers": customers_count,
                "near": {"lat": CITY_CENTER[0], "lng": CITY_CENTER[1]},
                "rider_capacity": rider_capacity,
            },
        )
        seed_res.raise_for_status()
        actors = seed_res.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        # Seed initial rider locations so riders are online before orders become READY
        rider_pos: dict[str, list[float]] = {
            r["id"]: [
                CITY_CENTER[0] + random.uniform(-0.008, 0.008),
                CITY_CENTER[1] + random.uniform(-0.008, 0.008),
            ]
            for r in riders
        }

        async def ping_location(rider: dict) -> None:
            pos = rider_pos[rider["id"]]
            pos[0] = max(-89.0, min(89.0, pos[0] + random.uniform(-0.0004, 0.0004)))
            pos[1] = max(-179.0, min(179.0, pos[1] + random.uniform(-0.0004, 0.0004)))
            try:
                tp = time.monotonic()
                pr = await client.post(
                    f"/api/riders/{rider['id']}/location",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                    json={"lat": round(pos[0], 6), "lng": round(pos[1], 6)},
                )
                lat_ping.append((time.monotonic() - tp) * 1000.0)
                status_codes[pr.status_code] += 1
            except Exception as exc:
                errors.append(f"ping:{type(exc).__name__}")

        await asyncio.gather(*[ping_location(r) for r in riders])

        async def rider_ping_loop(rider: dict) -> None:
            # Decoupled from offer polling so slow polls never let a rider drift offline (>60s).
            await asyncio.sleep(random.uniform(0, ping_interval))
            while not stop_event.is_set():
                await ping_location(rider)
                await asyncio.sleep(ping_interval)

        async def rider_offer_loop(rider: dict) -> None:
            rid = rider["id"]
            headers = {"Authorization": f"Bearer {rider['token']}"}
            await asyncio.sleep(random.uniform(0, poll_interval))

            while not stop_event.is_set():
                try:
                    tpoll = time.monotonic()
                    offers_res = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                    lat_poll.append((time.monotonic() - tpoll) * 1000.0)
                    status_codes[offers_res.status_code] += 1
                    if offers_res.status_code == 200:
                        for offer in offers_res.json().get("offers", []):
                            oid = offer["order_id"]
                            off_id = offer["offer_id"]
                            acc = await client.post(
                                f"/api/riders/{rid}/offers/{off_id}/accept",
                                headers=headers,
                            )
                            status_codes[acc.status_code] += 1
                            if acc.status_code == 200:
                                order_winners[oid].add(rid)
                                rider_inflight[rid].add(oid)
                                rider_max_seen[rid] = max(
                                    rider_max_seen[rid], len(rider_inflight[rid])
                                )
                                if oid in ready_at_by_order:
                                    lat_assign.append((time.monotonic() - ready_at_by_order[oid]) * 1000.0)
                                # Simulate pickup & delivery quickly
                                p_res = await client.post(
                                    f"/api/orders/{oid}/status",
                                    headers=headers,
                                    json={"status": "PICKED_UP"},
                                )
                                status_codes[p_res.status_code] += 1
                                await asyncio.sleep(random.uniform(0.2, 0.8))
                                d_res = await client.post(
                                    f"/api/orders/{oid}/status",
                                    headers=headers,
                                    json={"status": "DELIVERED"},
                                )
                                status_codes[d_res.status_code] += 1
                                if d_res.status_code == 200:
                                    delivered_orders.add(oid)
                                    rider_inflight[rid].discard(oid)
                except Exception as exc:
                    errors.append(f"rider_loop:{type(exc).__name__}")

                await asyncio.sleep(poll_interval)

        rider_tasks = [
            asyncio.create_task(rider_ping_loop(r)) for r in riders
        ] + [
            asyncio.create_task(rider_offer_loop(r)) for r in riders
        ]

        async def submit_order(idx: int, delay: float) -> None:
            if delay > 0:
                await asyncio.sleep(delay)
            cust = customers[idx % len(customers)]
            rest = restaurants[idx % len(restaurants)]
            c_headers = {
                "Authorization": f"Bearer {cust['token']}",
                "Idempotency-Key": f"sim-{uuid4().hex[:10]}-{idx}",
            }
            r_headers = {"Authorization": f"Bearer {rest['token']}"}

            try:
                t0 = time.monotonic()
                c_res = await client.post(
                    "/api/orders",
                    headers=c_headers,
                    json={
                        "restaurant_id": rest["id"],
                        "items": [{"name": "Combo Meal", "qty": 1, "price": 250.00}],
                        "drop": {
                            "lat": round(CITY_CENTER[0] + random.uniform(-0.015, 0.015), 6),
                            "lng": round(CITY_CENTER[1] + random.uniform(-0.015, 0.015), 6),
                        },
                    },
                )
                lat_create.append((time.monotonic() - t0) * 1000.0)
                if c_res.status_code not in (200, 201):
                    errors.append(f"order_create:{c_res.status_code}")
                    return
                order = c_res.json()
                oid = order["id"]
                total = order["total"]
                all_order_ids.append(oid)
                created_order_set.add(oid)

                pay_body = json.dumps(
                    {
                        "id": f"sim_evt_{uuid4().hex[:12]}",
                        "type": "payment.succeeded",
                        "data": {"order_id": oid, "amount": total},
                    }
                ).encode("utf-8")
                sig = sign_webhook(webhook_secret, pay_body)
                t1 = time.monotonic()
                w_res = await client.post(
                    "/api/payments/webhook",
                    content=pay_body,
                    headers={"Content-Type": "application/json", "X-Signature": sig},
                )
                lat_webhook.append((time.monotonic() - t1) * 1000.0)
                if w_res.status_code != 200:
                    errors.append(f"webhook:{w_res.status_code}")
                    return

                acc_r = await client.post(
                    f"/api/orders/{oid}/status", headers=r_headers, json={"status": "ACCEPTED"}
                )
                status_codes[acc_r.status_code] += 1
                if acc_r.status_code != 200:
                    errors.append(f"accept_order:{acc_r.status_code}")
                    return

                t2 = time.monotonic()
                ready_res = await client.post(
                    f"/api/orders/{oid}/status", headers=r_headers, json={"status": "READY"}
                )
                lat_ready.append((time.monotonic() - t2) * 1000.0)
                status_codes[ready_res.status_code] += 1
                if ready_res.status_code == 200:
                    ready_at_by_order[oid] = time.monotonic()
                else:
                    errors.append(f"ready:{ready_res.status_code}")
            except Exception as exc:
                errors.append(f"submit:{type(exc).__name__}")

        print(
            f"[sim] Submitting {orders_count} orders over {duration_seconds:.1f}s "
            f"(drain {drain_seconds:.1f}s)..."
        )
        start_time = time.monotonic()
        order_tasks = [
            asyncio.create_task(
                submit_order(i, (i / max(1, orders_count)) * duration_seconds)
            )
            for i in range(orders_count)
        ]
        await asyncio.gather(*order_tasks)
        await asyncio.sleep(drain_seconds)
        stop_event.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)
        elapsed = time.monotonic() - start_time

        # Final audit (scoped strictly to orders created by this simulator run)
        double_assignments = [
            oid for oid, ws in order_winners.items() if oid in created_order_set and len(ws) > 1
        ]
        capacity_violations = [
            (rid, load) for rid, load in rider_max_seen.items() if load > rider_capacity
        ]
        assigned_in_run = [oid for oid in all_order_ids if oid in order_winners]
        delivered_in_run = [oid for oid in all_order_ids if oid in delivered_orders]
        unassigned = [oid for oid in all_order_ids if oid not in order_winners]

        print("\n=== Tomato Simulator Report ===")
        print(f"Elapsed:              {elapsed:.1f}s")
        print(f"Orders created:       {len(all_order_ids)} / {orders_count}")
        print(f"Orders assigned:      {len(assigned_in_run)}")
        print(f"Orders delivered:     {len(delivered_in_run)}")
        print(f"Unassigned orders:    {len(unassigned)}")
        print(f"Double assignments:   {len(double_assignments)}")
        print(f"Capacity violations:  {len(capacity_violations)}")
        print(f"HTTP/client errors:   {len(errors)}")
        if errors:
            sample = ", ".join(errors[:10])
            print(f"  sample errors:      {sample}")
        print("\nStatus codes:        ", dict(sorted(status_codes.items())))
        print("\nLatencies:")
        print(fmt_lat("order_create", lat_create))
        print(fmt_lat("payment_webhook", lat_webhook))
        print(fmt_lat("mark_ready", lat_ready))
        print(fmt_lat("location_ping", lat_ping))
        print(fmt_lat("offer_poll", lat_poll))
        print(fmt_lat("ready_to_assign", lat_assign))

        return 0 if (not double_assignments and not capacity_violations) else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato 100-rider / 300-order simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--customers", type=int, default=50)
    parser.add_argument("--orders", type=int, default=300)
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--ping-interval", type=float, default=5.0)
    parser.add_argument("--poll-interval", type=float, default=2.0)
    parser.add_argument("--drain", type=float, default=45.0)
    args = parser.parse_args()

    raise SystemExit(
        asyncio.run(
            run_simulation(
                base_url=args.base_url.rstrip("/"),
                riders_count=args.riders,
                restaurants_count=args.restaurants,
                customers_count=args.customers,
                orders_count=args.orders,
                duration_seconds=args.duration,
                rider_capacity=args.capacity,
                webhook_secret=args.webhook_secret,
                ping_interval=args.ping_interval,
                poll_interval=args.poll_interval,
                drain_seconds=args.drain,
            )
        )
    )


if __name__ == "__main__":
    main()
