# Tomato — Real-Time Food Delivery Backend

Production-style backend for **Tomato** (50,000 orders/day in one city): order state machine with idempotency, Redis GEO rider tracking, concurrency-safe async dispatch worker + 1s sweeper, live SSE tracking with dynamic haversine ETA, HMAC-SHA256 payment webhooks, and grounded AI support.

OpenAPI Swagger UI is available at **`/docs`**. Detailed system diagram, ER data model, dispatch sequence, and trade-offs are documented in **[ARCHITECTURE.md](ARCHITECTURE.md)**.

---

## Architecture

One deployable FastAPI web service with clean modules and in-process `asyncio` background tasks (dispatch worker + 1s sweeper, gated by `RUN_WORKER=true`). Dispatch is **always queue-driven** via Redis — never run inside an HTTP request.

```mermaid
flowchart LR
    Client["Customer / Restaurant / Rider / Admin"] --> API["FastAPI Web Service"]
    API --> PG["PostgreSQL (Orders, Offers, Riders, Payments)"]
    API --> RGEO["Redis GEO + last_seen ZSET"]
    API -- "post-commit LPUSH" --> RQ["Redis Dispatch Queue"]
    RQ -- "BRPOP" --> W["Async Dispatch Worker (lifespan task)"]
    S["1s Sweeper (lifespan task)"] --> PG
    S --> RGEO
    S -- "re-queue expired/stuck READY" --> RQ
    W --> PG
    W --> RGEO
    API -- "status & GPS fanout" --> PS["Redis Pub/Sub"]
    PS --> SSE["GET /api/orders/:id/track (SSE)"]
```

---

## Tech Stack

- **API & Async Runtime:** Python 3.12, FastAPI, Uvicorn
- **Database & Migrations:** PostgreSQL, SQLAlchemy 2.x async (`asyncpg`), Alembic
- **Queue, GEO & Realtime:** Redis (`GEOADD`/`GEOSEARCH`, sorted sets, lists, pub/sub), Server-Sent Events (SSE)
- **Auth & Security:** JWT (`PyJWT`), `bcrypt`, HMAC-SHA256 webhook verification with constant-time compare
- **AI Support:** Gemini REST API tool calling (with safe factual fallback)
- **Testing:** `pytest` + `pytest-asyncio` against real hosted Postgres and Redis
- **Deploy Target:** Render (`render.yaml`, single web service in `singapore`)

---

## Setup & Local Development (No Docker Required)

1. Create and activate a virtual environment, then install dependencies:
   ```bash
   python -m venv .venv
   # Windows:
   .\.venv\Scripts\activate
   # macOS/Linux:
   source .venv/bin/activate

   pip install -r requirements.txt
   ```

2. Copy `.env.example` to `.env` and fill in your hosted **dev** and **separate test** Postgres/Redis URLs (never point `TEST_DATABASE_URL` / `TEST_REDIS_URL` at production):
   ```bash
   cp .env.example .env
   ```
   > Standard `postgres://` or `postgresql://` URLs with `?sslmode=require` (Render, Neon, Supabase) are normalized automatically to `postgresql+asyncpg://...?ssl=require`.

3. Run migrations and start the server:
   ```bash
   alembic upgrade head
   uvicorn app.main:app --reload
   ```

4. Open `http://127.0.0.1:8000/docs` and `http://127.0.0.1:8000/health`.

### Render Deployment

Use [render.yaml](render.yaml) via **Render Dashboard → New → Blueprint** (connect your public GitHub repo).
- Provisions `tomato-db` (Postgres), `tomato-redis` (Key Value, `maxmemoryPolicy: noeviction`), and `tomato-api` (web service) in `singapore`.
- Start command runs `alembic upgrade head && uvicorn app.main:app --host 0.0.0.0 --port $PORT`.
- Health check path is `/health`.
- Set `LLM_API_KEY` in Render env vars to enable Gemini wording (without it, `/api/support/ask` returns a grounded factual fallback).

---

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql+asyncpg://...` | App PostgreSQL connection string |
| `REDIS_URL` | `redis://localhost:6379/0` | App Redis connection string (`rediss://` supported) |
| `TEST_DATABASE_URL` | `""` | Separate PostgreSQL DB strictly for pytest (never prod) |
| `TEST_REDIS_URL` | `""` | Separate Redis instance strictly for pytest (never prod) |
| `DB_POOL_SIZE` | `10` | SQLAlchemy async pool size |
| `DB_MAX_OVERFLOW` | `20` | SQLAlchemy async max overflow connections |
| `RUN_WORKER` | `true` | Starts queue-driven dispatch worker and 1s sweeper in FastAPI lifespan |
| `JWT_SECRET` | *(change in prod)* | Secret key for signing JWT access tokens |
| `JWT_ALGORITHM` | `HS256` | JWT signing algorithm |
| `JWT_EXPIRE_MINUTES` | `1440` | JWT expiration duration in minutes |
| `EVAL_ENABLED` | `false` | Enables `POST /api/eval/actors` (`true` on test deployments) |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 secret for `POST /api/payments/webhook` |
| `PAYMENT_WEBHOOK_TOLERANCE_SECONDS` | `300` | Allowed webhook timestamp skew (5 min) |
| `RIDER_OFFLINE_AFTER_SECONDS` | `60` | Riders silent for this long are offline & excluded from dispatch |
| `DISPATCH_RADIUS_KM` | `5.0` | `GEOSEARCH` radius around restaurant |
| `DISPATCH_OFFER_TTL_SECONDS` | `30` | Offer acceptance timeout measured via DB `clock_timestamp()` |
| `DISPATCH_SWEEPER_INTERVAL_SECONDS` | `1.0` | Interval between sweeper runs |
| `AVG_SPEED_KMH` | `25.0` | Speed used for haversine ETA calculations |
| `LLM_MODEL` | `gemini-3.5-flash-lite` | Gemini model name for `/api/support/ask` |
| `LLM_API_KEY` | `""` | Gemini API key (optional; factual fallback used if empty/failing) |
| `RATE_LIMIT_ENABLED` | `true` | Enables Redis-backed rate limiting (bonus) |
| `RATE_LIMIT_PER_USER_PER_MIN` | `600` | Per-actor (`JWT sub`) limit for general API routes |
| `RATE_LIMIT_SUPPORT_PER_MIN` | `30` | Per-actor limit for `/api/support/ask` |
| `RATE_LIMIT_AUTH_PER_MIN` | `60` | Per-IP limit for `/api/auth/login` and `/api/auth/register` |

---

## API Contract & Endpoints

All errors follow one consistent format:
```json
{"error": {"code": "ERROR_CODE", "message": "Human readable message", "details": null}}
```

### System & Auth
- `GET /` — Service metadata
- `GET /health` — Checks live Postgres and Redis connectivity (`200` ok / `503` degraded)
- `GET /docs` — OpenAPI Swagger UI
- `POST /api/auth/register` — Public registration for `customer`, `restaurant`, `rider` (`admin` forbidden with `403`)
- `POST /api/auth/login` — Returns JWT bearer token
- `GET /api/auth/me` — Current authenticated user profile

### Eval Test Hook (requires `EVAL_ENABLED=true`)
- `POST /api/eval/actors`
  - Body: `{"riders": n, "restaurants": n, "customers": n, "near": {"lat", "lng"}, "rider_capacity": 2}`
  - Response: `{"riders": [{"id", "token", "capacity"}], "restaurants": [{"id", "token"}], "customers": [{"id", "token"}]}`

### Orders
- `POST /api/orders` *(customer, `Idempotency-Key` header required)* — Server computes `total`
- `GET /api/orders/:id` *(customer owner, restaurant owner, assigned rider, or admin)* — Always includes `id`, `status`, `total`
- `POST /api/orders/:id/status` — Enforces `PLACED → ACCEPTED (paid only) → READY → PICKED_UP → DELIVERED` and role-based cancellation rules (`409` on illegal transitions)

### Riders & Dispatch
- `POST /api/riders/:id/location` *(that rider only)* — Writes to Redis `GEOADD` + `last_seen` sorted set; zero Postgres writes per ping
- `GET /api/riders/:id/offers` *(that rider or admin)* — Returns live offers only: `{"offers": [{"offer_id", "order_id"}]}`
- `POST /api/riders/:id/offers/:offerId/accept` *(that rider only)* — Atomic accept (`order -> offer -> rider` lock order, DB `clock_timestamp()` check)

### Tracking, Payments & AI Support
- `GET /api/orders/:id/track` *(SSE, order customer or admin only)* — Snapshot on connect, Redis pub/sub updates with haversine ETA, 15s heartbeat, zero DB connection held open during stream
- `POST /api/payments/webhook` — Verifies `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`, 5 min window, unique event ID, exact amount match, sets `paid_at` once
- `POST /api/support/ask` *(authenticated)* — Scoped order lookup + delay classification via Gemini tool calling (with safe factual fallback)

---

## Assumed Request Bodies

Where the brief did not specify exact JSON shapes, the API uses:

- **Create order** (`POST /api/orders`, `Idempotency-Key` header):
  ```json
  {
    "restaurant_id": "<uuid>",
    "items": [{"name": "Margherita", "qty": 2, "price": 199.95}],
    "drop": {"lat": 28.62, "lng": 77.21}
  }
  ```
  Extra fields such as `total` or `paid_at` are rejected (`422`).
- **Update order status** (`POST /api/orders/:id/status`):
  ```json
  {"status": "ACCEPTED"}
  ```
- **Rider location ping** (`POST /api/riders/:id/location`):
  ```json
  {"lat": 28.614, "lng": 77.209}
  ```
- **AI support query** (`POST /api/support/ask`):
  ```json
  {"question": "Where is my order?", "order_id": "<optional uuid>"}
  ```

---

## Walkthrough Answers

### 1. How do you prevent double assignment and capacity overflow?
Multiple independent layers enforce correctness in PostgreSQL:
- **Partial unique index:** `uq_offers_one_live_per_order` on `offers(order_id) WHERE status IN ('PENDING', 'ACCEPTED')` makes two simultaneous live offers for the same order physically impossible.
- **Atomic capacity reservation:** Creating an offer executes `UPDATE riders SET load = load + 1 WHERE id = ? AND load < capacity RETURNING id` inside the offer transaction, backed by DB `CHECK (load >= 0 AND load <= capacity)`.
- **Strict lock ordering:** Every mutating path (`create_offer`, `accept_offer`, `expire_one_offer`, `release_order_capacity`) locks rows in the exact order **`order → offer → rider`**, preventing deadlocks and serializing concurrent attempts.
- **Exact-once release:** `offers.capacity_released` ensures rider capacity is released **exactly once** across expiry, cancellation, and delivery.

### 2. What happens when a rider accepts after the 30-second timeout?
- `accept_offer` compares `offer.expires_at` against PostgreSQL **`clock_timestamp()`** (not app server wall-clock time, avoiding clock skew) while holding locks on `order`, `offer`, and `rider`.
- If `offer.expires_at <= db_now`, the transaction transitions the offer to `EXPIRED`, decrements `rider.load` once (`capacity_released = true`), commits, and returns **`409 Conflict` (`OFFER_EXPIRED`)**.
- The 1s sweeper also expires missed offers, releases capacity, and re-queues the `READY` order so the dispatch worker offers it to the next untried nearby rider before retrying anyone who previously missed it.
- If the **winning** rider repeats accept on their already-`ACCEPTED` offer, the endpoint returns **`200`** idempotently.

### 3. How do location writes scale?
- High-frequency pings (every 5s per rider) **never touch PostgreSQL**. Each ping runs a single Redis pipeline: `GEOADD riders:geo lng lat rider_id` + `ZADD riders:last_seen now rider_id`.
- `find_nearby_online_riders` uses `GEOSEARCH ... ASC` and checks `last_seen` scores immediately so silent riders (≥60s) are excluded even before the 1s sweeper removes them from both sets.
- Live SSE tracking caches lightweight order metadata (`order:meta:{id}`) and a reverse set (`rider:active_orders:{rider_id}`) in Redis, so GPS ping fanout to customer SSE streams performs **zero Postgres reads or writes**, and SSE connections release their DB session before streaming begins.

---

## Testing & Simulator

Run the full test suite (requires `TEST_DATABASE_URL` and `TEST_REDIS_URL` in `.env`, never production):
```bash
pytest -v
```

Run the load & concurrency simulator against a running server (`RUN_WORKER=true`, `EVAL_ENABLED=true`):
```bash
python scripts/simulator.py --base-url http://127.0.0.1:8000 --riders 100 --orders 300 --duration 120
```

---

## Demo Logins (Live App — Non-Admin Only)

Public demo accounts created and verified on `https://tomato-api-dxfy.onrender.com` via `POST /api/auth/register` and `POST /api/auth/login` (no admin account or secret is published here):

| Role | Email | Password | Actor ID |
| :--- | :--- | :--- | :--- |
| `customer` | `demo.customer@tomato.local` | `DemoCustomer!2026` | `65f3a26a-fb3e-460f-8126-e3bea70dcadd` |
| `restaurant` | `demo.restaurant@tomato.local` | `DemoRestaurant!2026` | `fc1cbfee-6451-4430-a9b5-755415d81b91` |
| `rider` | `demo.rider@tomato.local` | `DemoRider!2026` | `befaabfe-9885-4e18-8f8e-4be681f9c8df` |

---

## Feature Status

| Area | Status | Notes |
| :--- | :---: | :--- |
| M1 Auth, RBAC (4 roles incl. admin), error format | **Working** | JWT auth, bcrypt (`to_thread`), public admin registration blocked (`403`), consistent `{"error":{"code","message","details"}}` |
| M2 Order state machine & idempotency | **Working** | Row-locked transitions, server-computed `total`, `Idempotency-Key` race-safe (20 parallel creates → 1 order) |
| M3 Rider locations & 60s offline | **Working** | Redis `GEOADD` + `last_seen` + `ZMSCORE`, zero Postgres queries per ping, 65s silent rider excluded live |
| M4 Async dispatch & race safety | **Working** | Redis queue + `dispatch:queued` dedup + priority + cooldown, concurrent workers, 1s batched sweeper, partial unique index, strict `order → offer → rider` locks |
| M5 Live SSE tracking & ETA | **Working** | Redis pub/sub, snapshot on connect, 15s heartbeat, haversine ETA incl. pickup leg, zero DB conn held open |
| M6 Signed payment webhook | **Working** | Raw-body HMAC-SHA256, constant-time compare, 5-min tolerance, exact amount check, replay-safe `payment_events` PK |
| M7 AI support (`POST /api/support/ask`) | **Working** | Verified live with **`gemini-3.5-flash-lite`** returning **`used_llm: true`**, multi-tool calls (`get_order_status`, `classify_delay_reason`), `order_status=PLACED`, `delay_reason=PAYMENT_DELAY` in `1.6s` (and `list_my_recent_orders` refusing when no order exists). Model `parts` (including `thoughtSignature`) are passed back unchanged; factual fallback remains if the LLM fails or key is unset |
| G1 Dispatch race integration tests | **Working** | `tests/test_dispatch_races.py` (10/10) + full suite `36 passed` against live Neon Postgres & Upstash Redis |
| G2 Load simulator | **Working** | `scripts/simulator.py` (100 moving riders, 300 orders / 120s); clean-DB Free-tier run hit `0` errors / `0` 502s / `0` double assigns / `0` capacity violations (`110/300` dispatched & delivered inside 180s due to `0.1 vCPU` Free-tier latency) |
| Bonus: Rate limiting | **Working** | Redis Lua fixed-window (`app/core/rate_limit.py`), keyed by JWT `sub` / IP, exempts `/health`, `/docs`, `/api/eval/*`, `/api/payments/webhook` |
| Bonus: 2-order batching / Surge pricing | **Not implemented** | Deferred intentionally after core correctness and rate limiting |

---

## Measured Results (Real Services, No Mocks)

### Automated Test Suite (Neon PostgreSQL 18.7 + Upstash Redis)
```text
======================= 36 passed in 286.13s (0:04:46) ========================
```
Covers auth/RBAC, eval actors, idempotency (incl. 20 parallel creates with one key), order state machine & cancellation rules, Redis GEO + 60s silent rider exclusion, dispatch races (3× 20 parallel accepts, 2× 10 `READY` orders vs capacity 6, expired accept, sweeper handover + dedup, exact-once release on cancel & delivery), SSE tracking + haversine ETA + zero held DB connection, HMAC-SHA256 webhook verification (forged/old/wrong amount/replayed), grounded AI support, and Redis-backed rate limiting (bonus — exempts `/health`, `/docs`, `/api/eval/*`, `/api/payments/webhook`).

### Live Render Deployment Verification (`https://tomato-api-dxfy.onrender.com`, Free Plan)
- `GET /health` → `200 {"status":"ok","checks":{"database":{"ok":true},"redis":{"ok":true}}}` (`271ms` warm incl. ~190ms India→Singapore RTT)
- `GET /docs` → `200` (Swagger UI)
- `POST /api/eval/actors` → exact contract keys verified
- `POST /api/orders` (idempotent) → `201` / `200` same order ID, server-computed `total`
- `POST /api/payments/webhook` → forged `401`, old `401`, wrong amount `400`, valid `200`, replay `200 (duplicate=true)`
- **Isolated `READY → offer → accept`:** `900ms` total (incl. 3 India→Singapore HTTP round trips)
- `GET /api/orders/:id/track` (SSE) → other customer `403`, owner received `event: snapshot` and live `event: update` after rider GPS ping
- `M7 AI Support` → **live Gemini tool calling verified** (`gemini-3.5-flash-lite`, **`used_llm: true`**, `1,622ms` with `get_order_status` + `classify_delay_reason` returning grounded `PLACED` / `PAYMENT_DELAY` answer; `2,349ms` with no-order `list_my_recent_orders` refusal); factual fallback remains if key is missing/call fails
- `M3 Silent rider (>60s)` → excluded from offers (`[]`) after 65s silent
- `M4 Dispatch` → offer created in `729ms`, real 30s timeout moved offer to next rider, late accept rejected (`409`), winner repeat accept `200`
- `Bonus Rate Limiting` → `X-RateLimit-Limit: 600` active on `GET /api/auth/me`; `0` `429`s during full 100-rider/300-order simulator

### Live Simulator Runs (100 moving riders, 300 orders / 120s, Render Free `0.1 vCPU`)

| Run | Created | Assigned | Delivered | Double Assign | Cap. Violations | 502s | `ready_to_assign` p50 | Notes |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| Baseline (serial worker, no dedup) | `298` | `26` | — | **`0`** | **`0`** | some | `100s` | Serial worker + duplicate queue storm |
| After `0bfd4bd` (concurrent + dedup) | `205` | `0` | `0` | **`0`** | **`0`** | `1,656` | N/A | Starved behind leftover `READY` orders + 30-conn pool > Free Postgres |
| After `c2e663d` (cooldown + priority) | `286` | `197` | `189` | **`0`** | **`0`** | `107` | **`26.3s`** | Free-tier sizing (`4` workers, pool `8+7`) |
| After `12b12ad` (Lua + pipeline) | `297` | `71` | `70` | **`0`** | **`0`** | **`59`** | `31.9s` | `order_create` p50 `1,484ms`, `webhook` p50 `1,485ms`, `offer_poll` p50 `984ms`, `location_ping` p50 `4,719ms`, `mark_ready` p50 `12,578ms`; leftover Delhi `READY` orders competed for slots |
| Clean DB (`6e92ae3`) | `229` | `123` | `118` | **`0`** | **`0`** | `1,862` | `71.3s` | Empty `tomato-db`; `118/123` (95.9%) delivered |
| **Clean DB + Rate Limit (`f259706`)** | **`300 / 300`** | **`110`** | **`110`** | **`0`** | **`0`** | **`0`** | **`25.1s`** | **`0` errors, `0` 502s, `0` 429s, `100%` of assigned delivered** |

> **Hardware note:** On Render's Free plan (`0.1 vCPU` web service and `0.1 vCPU` Postgres), `location_ping` (0 Postgres queries) averages `4.6s` (`4,266ms` p50) and `mark_ready` averages `8.2s` (`8,578ms` p50) under 100-rider concurrent load, which limits throughput to ~110 dispatched & delivered orders within the 180s sim window even with **0 HTTP errors** and **0 `502`s**. Upgrading `tomato-api` and `tomato-db` to **Starter (`0.5+ vCPU`)** removes this hardware ceiling.

---

## AI Usage Log

- **How AI coding tools were used:** The application code (`app/`), Alembic migrations (`alembic/versions/`), automated tests (`tests/`), load simulator (`scripts/simulator.py`), Render blueprint (`render.yaml`), and documentation (`README.md`, `ARCHITECTURE.md`) were written and iteratively debugged with AI coding assistance (Antigravity).
- **What I did:** Defined requirements and phase-by-phase constraints (single Render web service, hosted Postgres/Redis with no mocks, strict dispatch lock ordering and contract shapes), created and configured the public GitHub repository, provisioned Neon, Upstash, and Render services and environment variables/secrets (`DATABASE_URL`, `REDIS_URL`, `LLM_API_KEY`, `PAYMENT_WEBHOOK_SECRET`), managed credential rotation and database resets, reviewed reports and live load results, and verified deliverables before submission.

