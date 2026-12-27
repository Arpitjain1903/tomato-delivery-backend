# Tomato — Architecture & Design

This document describes the **actual implemented architecture** of Tomato as deployed in this repository (`app/`).

---

## 1. System Overview

Tomato is a single deployable FastAPI web service backed by PostgreSQL (durable transactional state) and Redis (ephemeral GEO index, deduplicated dispatch queue, retry cooldowns, rate limiting, and SSE pub/sub). Dispatch runs in background `asyncio` tasks inside FastAPI's `lifespan` (`RUN_WORKER=true`), strictly decoupled from HTTP request handlers via a Redis queue.

```mermaid
flowchart LR
    Clients["Customer / Restaurant / Rider / Admin"] --> RL["Rate Limiter (Redis Lua, global dependency)"]
    RL --> API["FastAPI App (app/main.py)"]

    API --> Auth["auth / eval"]
    API --> Orders["orders (state machine)"]
    API --> Riders["riders (location ingestion)"]
    API --> DispatchAPI["dispatch API (offers/accept)"]
    API --> Payments["payments (HMAC webhook)"]
    API --> Support["support (Gemini tool calling)"]
    API --> TrackSSE["tracking (SSE gateway)"]

    Auth --> PG["PostgreSQL"]
    Orders --> PG
    Payments --> PG
    DispatchAPI --> PG
    Support --> PG

    Riders -- "GEOADD + ZADD" --> RGEO["Redis GEO & last_seen ZSET"]
    Riders -- "SMEMBERS + HGETALL + PUBLISH" --> PS["Redis Pub/Sub"]
    Orders -- "post-commit Lua SADD+RPUSH" --> RQ["Redis Queue (dispatch:queue / dispatch:queued)"]
    Orders -- "pipelined HSET+EXPIRE+PUBLISH" --> PS

    RQ -- "BRPOP (x N workers)" --> W["Dispatch Worker Pool (asyncio)"]
    S["1s Sweeper (asyncio)"] --> PG
    S --> RGEO
    S -- "batched MGET + LPUSH/RPUSH" --> RQ
    W --> PG
    W --> RGEO

    PS --> TrackSSE
    TrackSSE -. "snapshot read, DB closed before stream" .-> PG
```

### Module Layout

| Module | Files | Responsibility |
| :--- | :--- | :--- |
| `app/core/` | `config.py`, `db.py`, `redis.py`, `errors.py`, `rate_limit.py` | Settings & hosted Postgres URL normalization, async SQLAlchemy pool, shared Redis client, consistent `{"error":{"code","message","details"}}` envelope, Redis Lua rate limiting |
| `app/auth/` | `models.py`, `schemas.py`, `security.py`, `router.py` | `users`, `restaurants`, `riders` models; bcrypt hashing via `asyncio.to_thread`; JWT `get_current_user` (DB) & `get_current_actor` (JWT-only hot path) |
| `app/eval/` | `router.py` | `POST /api/eval/actors` (enabled only when `EVAL_ENABLED=true`) |
| `app/orders/` | `models.py`, `schemas.py`, `state_machine.py`, `service.py`, `router.py` | Idempotent order creation, server-computed `Decimal` totals, row-locked state transitions & role-based cancellation rules, post-commit hooks |
| `app/riders/` | `schemas.py`, `location.py`, `router.py` | Redis-only GPS ping ingestion (`GEOADD` + `last_seen`), `GEOSEARCH` + `ZMSCORE` online filter, 60s silent-rider cleanup |
| `app/dispatch/` | `models.py`, `queue.py`, `service.py`, `worker.py`, `sweeper.py`, `router.py` | Deduplicated priority queue, bounded concurrent worker pool, atomic capacity reservation, 1s batched sweeper with cooldowns, strict lock-ordered offer acceptance |
| `app/tracking/` | `eta.py`, `events.py`, `router.py` | Haversine ETA (includes pickup leg before `PICKED_UP`), Redis metadata cache for zero-DB ping fanout, SSE stream with 15s heartbeat |
| `app/payments/` | `models.py`, `signature.py`, `router.py` | Raw-body HMAC-SHA256 `X-Signature` check (`hmac.compare_digest`), 5-min timestamp tolerance, exact amount check, unique `payment_events.id` |
| `app/support/` | `tools.py`, `agent.py`, `router.py` | Scoped order lookup & ops delay classifier tools, Gemini REST tool-calling loop (`x-goog-api-key`), factual fallback when key is missing or call fails |

---

## 2. Data Model (PostgreSQL)

Managed via Alembic migrations `0001_auth_actors` → `0004_payment_events`.

```mermaid
erDiagram
    USERS ||--o| RESTAURANTS : "1:1 shared UUID"
    USERS ||--o| RIDERS : "1:1 shared UUID"
    USERS ||--o{ ORDERS : "customer_id"
    RESTAURANTS ||--o{ ORDERS : "restaurant_id"
    RIDERS ||--o{ ORDERS : "rider_id (nullable)"
    ORDERS ||--o{ OFFERS : "order_id"
    RIDERS ||--o{ OFFERS : "rider_id"
    ORDERS ||--o{ PAYMENT_EVENTS : "order_id"

    USERS {
        varchar(36) id PK
        varchar(255) email UK
        varchar(255) password_hash
        varchar(20) role
        varchar(255) full_name
        timestamptz created_at
    }
    RESTAURANTS {
        varchar(36) id PK, FK
        varchar(255) name
        float lat
        float lng
        timestamptz created_at
    }
    RIDERS {
        varchar(36) id PK, FK
        varchar(255) name
        int capacity "CHECK >= 1"
        int load "CHECK 0 <= load <= capacity"
        timestamptz created_at
    }
    ORDERS {
        varchar(36) id PK
        varchar(36) customer_id FK
        varchar(36) restaurant_id FK
        varchar(36) rider_id FK
        json items
        numeric(10,2) total
        float drop_lat
        float drop_lng
        varchar(20) status
        timestamptz paid_at
        varchar(128) idempotency_key "UNIQUE (customer_id, idempotency_key)"
        varchar(64) request_hash
        timestamptz accepted_at
        timestamptz ready_at
        timestamptz picked_up_at
        timestamptz delivered_at
        timestamptz cancelled_at
        timestamptz created_at
        timestamptz updated_at
    }
    OFFERS {
        varchar(36) id PK
        varchar(36) order_id FK
        varchar(36) rider_id FK
        varchar(20) status "PENDING|ACCEPTED|EXPIRED|CANCELLED"
        timestamptz expires_at
        bool capacity_released
        timestamptz responded_at
        timestamptz created_at
    }
    PAYMENT_EVENTS {
        varchar(128) id PK
        varchar(64) event_type
        varchar(36) order_id FK
        numeric(10,2) amount
        timestamptz processed_at
    }
```

### Key Database Constraints & Indexes
- **`uq_orders_customer_idempotency`** on `orders(customer_id, idempotency_key)` — guarantees duplicate order creates return the original row (same body) or `409` (different body), even under 20 concurrent requests.
- **`uq_offers_one_live_per_order`** (partial unique index) on `offers(order_id) WHERE status IN ('PENDING', 'ACCEPTED')` — physically prevents two live offers for the same order.
- **`ix_offers_pending_expires_at`** on `offers(status, expires_at)` — keeps the 1s sweeper expiry scan fast.
- **`riders` CHECK constraints:** `capacity >= 1`, `load >= 0`, `load <= capacity`.
- **`payment_events.id` PK** — guarantees idempotent webhook processing & replay protection under parallel delivery.

### Redis Key Space

| Key | Type | Purpose |
| :--- | :--- | :--- |
| `riders:geo` | GEO (Sorted Set) | Live rider `(lng, lat)` positions for `GEOSEARCH` |
| `riders:last_seen` | Sorted Set | Unix timestamp score per `rider_id` (offline if ≥60s silent) |
| `dispatch:queue` | List | Queue of `order_id`s (`RPUSH` priority for fresh/expired, `LPUSH` for retries, `BRPOP` by workers) |
| `dispatch:queued` | Set | Deduplication guard so sweeper never floods `dispatch:queue` |
| `dispatch:cooldown:<order_id>` | String (TTL) | Short backoff (`10s`) when no riders are online or all nearby riders are busy |
| `order:meta:<order_id>` | Hash (TTL 24h) | Cached coords, status, and `rider_id` so GPS pings need zero Postgres reads |
| `rider:active_orders:<rider_id>` | Set (TTL 24h) | Reverse index of active orders assigned to a rider for pub/sub fanout |
| `order:<order_id>:track` | Pub/Sub Channel | Live SSE event stream channel |
| `rl:<bucket>:<id>:<window>` | String (TTL 60s) | Atomic fixed-window rate-limit counter (`u:<sub>` or `ip:<addr>`) |

---

## 3. Dispatch Flow & Concurrency Safety

Every mutating path acquires row locks in the **strict order `orders → offers → riders`** (and sorted by ID in batched sweeper expiries) to prevent deadlocks.

```mermaid
sequenceDiagram
    participant R as Restaurant
    participant API as FastAPI API
    participant DB as PostgreSQL
    participant Q as Redis Queue
    participant W as Dispatch Worker
    participant Rd as Rider
    participant SW as 1s Sweeper

    R->>API: POST /api/orders/:id/status {"status":"READY"}
    API->>DB: SELECT Order, clock_timestamp() FOR UPDATE -> SET READY -> COMMIT
    API->>Q: Lua atomic SADD dispatch:queued + RPUSH dispatch:queue (priority)
    API-->>R: 200 READY (never dispatches inline)

    W->>Q: BRPOP dispatch:queue + SREM dispatch:queued
    W->>DB: SELECT Order + Restaurant coords
    W->>Q: GEOSEARCH riders:geo + ZMSCORE riders:last_seen (online <60s)
    W->>DB: SELECT riders WHERE id IN (...) AND load < capacity (batched pre-filter)
    W->>DB: Prioritize untried riders (nearest first) before previously tried
    W->>DB: TX: lock Order -> confirm no live offer -> UPDATE riders SET load=load+1 WHERE load<capacity -> INSERT Offer (expires_at = clock_timestamp() + 30s) -> COMMIT

    alt Rider accepts before expiry
        Rd->>API: POST /api/riders/:id/offers/:offerId/accept
        API->>DB: TX: lock Order -> Offer -> Rider -> verify PENDING & expires_at > clock_timestamp() -> ACCEPT & assign rider_id -> COMMIT
        API-->>Rd: 200 ACCEPTED (winner repeat also returns 200)
    else Rider accepts after timeout
        Rd->>API: POST /api/riders/:id/offers/:offerId/accept
        API->>DB: TX: lock Order -> Offer -> Rider -> expires_at <= clock_timestamp() -> EXPIRE & load-1 (once) -> COMMIT
        API-->>Rd: 409 OFFER_EXPIRED
    else Sweeper catches timeout (every 1s)
        SW->>DB: Batch expire TX: lock Orders (sorted) -> Offers (sorted) -> Riders (sorted) -> EXPIRE & decrement load once -> COMMIT
        SW->>Q: DEL cooldown + RPUSH expired order_ids (priority retry for next untried rider)
    end
```

### Capacity Release Exact-Once Guarantee
`offers.capacity_released` defaults to `false`. When an offer expires (in `accept_offer` or `expire_offers_batch`) or when an order transitions to `CANCELLED` or `DELIVERED` (`release_order_capacity`), the locked transaction decrements `rider.load` **only if `not offer.capacity_released`**, then flips `capacity_released = true`.

---

## 4. Key Trade-Offs

| Decision | Benefit | Trade-Off / Mitigation |
| :--- | :--- | :--- |
| **In-process `asyncio` worker + sweeper (`RUN_WORKER=true`)** | Fits a single Render web service with zero extra worker billing | Competes with HTTP handlers for CPU on `0.1 vCPU` Free plans; decoupled cleanly via Redis queue so `RUN_WORKER=false` + a separate worker process works with zero code changes |
| **PostgreSQL row locks + partial unique index** | Strong correctness guarantees: zero double assignments and zero capacity overflows even under parallel workers | Adds contention on hot rider rows at very high scale; mitigated with batched `load < capacity` pre-filtering and strict `order → offer → rider` lock ordering |
| **Redis GEO + `last_seen` (zero Postgres writes per ping)** | Scales 5s GPS pings efficiently and supports instant offline exclusion (`ZMSCORE`) | In-memory ephemerality; mitigated with Render Key Value `maxmemoryPolicy: noeviction` and riders re-registering every 5s |
| **JWT-only `get_current_actor` on hot paths** | Eliminates `SELECT * FROM users` from every GPS ping, offer poll, accept, and order endpoint | Deleted/revoked users retain access until JWT expiry (`1440m` default); acceptable for stateless short-lived tokens |
| **SSE + Redis pub/sub (no DB conn held)** | Simple HTTP streaming with `X-Accel-Buffering: no` and 15s heartbeat; zero DB pool exhaustion | Clients reconnect on proxy drop and receive a fresh snapshot; no server-side replay log of past GPS points |
| **Fixed-window Redis Lua rate limiter** | Single atomic Redis round trip, fails open on Redis blip, keys authenticated users by JWT `sub` | Fixed window allows slight boundary burst (~2× across minute edge); chosen for simplicity and minimal Redis overhead |
| **Haversine ETA** | Fast, zero external API cost/latency, includes pickup leg before `PICKED_UP` | Ignores road network geometry and live traffic |
| **Gemini REST tool calling + factual fallback** | Zero extra SDK weight, grounded answers only, graceful fallback if `LLM_API_KEY` is missing or retired | Depends on valid active `LLM_MODEL` (`gemini-3.5-flash-lite`) and external API availability |
| **Render Free tier (`0.1 vCPU` web + `0.1 vCPU` DB)** | Zero hosting cost for prototyping | Under 100-rider / 300-order concurrent load, CPU limits push `mark_ready` to `~8.6s` p50 and `location_ping` to `~4.3s` p50; upgrading to Starter (`0.5+ vCPU`) removes the bottleneck |
