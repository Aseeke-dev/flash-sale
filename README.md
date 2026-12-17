# Flash Sale Server

A high-concurrency flash-sale backend designed to stay available when traffic spikes. It protects the slow, important resources (PostgreSQL) with layered backpressure, caches, and graceful degradation, while keeping checkout **atomic** so stock can never go negative.

The system is intentionally built around **bounded work**: every queue, connection pool, and concurrency gate has a hard ceiling. When a ceiling is reached, the system sheds load with a clean `503` + `Retry-After` instead of falling over or growing an unbounded backlog.

---

## Table of contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Project structure](#project-structure)
- [Tech stack](#tech-stack)
- [Prerequisites](#prerequisites)
- [Quick start (Docker)](#quick-start-docker)
- [Environment variables](#environment-variables)
- [Local development (without Docker)](#local-development-without-docker)
- [API reference](#api-reference)
- [Graceful degradation](#graceful-degradation)
- [Configuration reference](#configuration-reference)
- [Operations and troubleshooting](#operations-and-troubleshooting)
- [Known quirks and limitations](#known-quirks-and-limitations)

---

## Overview

There are two kinds of traffic, and they are treated very differently:

- **Browsing** (`GET /get_item`) — cheap, cacheable, and expendable. It is absorbed by caches and is the first thing degraded under pressure.
- **Buying** (`POST /checkout`) — important, non-cacheable, and must be correct. It gets admission control and an atomic database transaction.

The core resilience ideas:

1. **Atomic checkout** — stock decrement and order creation happen in one SQL statement (a CTE), so two buyers can never oversell the same item.
2. **Cache hierarchy** — nginx micro-cache → Redis → per-worker in-memory copy → PostgreSQL. Each level is progressively slower but more authoritative.
3. **Circuit breakers** — after repeated Redis / queue failures, the app stops calling the broken dependency for a cool-down period and serves fallback data instead.
4. **Stampede protection** — a Redis lock makes sure only one worker refills a missing cache entry; everyone else waits 25 ms and re-reads.
5. **Load shedding** — `503` + `Retry-After: 1` is returned deliberately when limits are hit, instead of stalling requests.
6. **Asynchronous receipts** — CPU-heavy hash generation is pushed to a BullMQ worker, and a reconciler fixes any orders left `PENDING` during a Redis outage.

---

## Architecture

```
             clients
                |
        +-------v--------+
        |  nginx :8080   |   front door: rate limit, conn limit,
        |  (3 workers)   |   1s micro-cache, stale-on-error
        +-------+--------+
                | upstream app_cluster (least_conn, max_conns=12000)
    +-----------+-----------+
    |     app :3000 (x3)    |   Node cluster, 3 workers, SCHED_NONE
    |  /get_item /checkout  |
    +-----+-----------+-----+
          |           |
     +----v----+  +---v------+
     | Redis   |  | Postgres |   durable stock + orders
     | cache + |  | :5432    |
     | BullMQ  |  +----------+
     +----+----+
          |
     +----v-------------+
     | receipt worker   |   PBKDF2 hashing -> CONFIRMED orders
     | + reconcile loop |   every 10s
     +------------------+
```

### `/get_item` request path

1. nginx matches `location /get_item` (`nginx/nginx.conf:61`) — 1-second cache keyed by URI, `proxy_cache_lock`, and `proxy_cache_use_stale updating error timeout`.
2. On a cache miss, the request goes to an app worker (`src/app.js:84`).
3. The worker classifies the current load (`src/app.js:43`): `NORMAL`, `ELEVATED_STALE_ONLY`, or `CRITICAL_SHED`.
4. `src/cache.js:79` resolves the item through: Redis → local stale copy → stampede lock + DB → DB bypass.
5. Response headers expose what happened: `X-Degraded-Mode`, `X-Cache-Source`, `X-Gateway-Cache`.

### `/checkout` request path

1. nginx `location /checkout` applies a tighter gate (`limit_conn 90`, 1s/3s/3s timeouts).
2. App admission control rejects if `activeCheckouts >= 30` on that worker (`src/app.js:138`).
3. One Postgres CTE atomically decrements stock and inserts a `PENDING` order (`src/app.js:160`).
4. Cache invalidation and receipt enqueue are fire-and-forget, so a Redis hiccup never blocks the HTTP response.
5. The receipt worker hashes the receipt and flips the order to `CONFIRMED`; the reconciler catches anything stuck `PENDING`.

---

## Project structure

| Path | Description |
|---|---|
| `docker-compose.yml` | All four services (nginx, app, worker, postgres, redis), ports, env vars, cpuset, ulimits, healthcheck |
| `Dockerfile` | Node 20 Alpine image: installs deps, generates Prisma client, copies `src/` |
| `package.json` | Dependencies and scripts: `start`, `worker`, `prisma:push` |
| `nginx/nginx.conf` | Front-door limits, upstream, `/get_item` micro-cache, `/checkout` gate |
| `src/server.js` | Cluster primary: forks workers with `SCHED_NONE`, sets keep-alive timers |
| `src/app.js` | Express routes: health, get_item, checkout, orders, stock patch, load classifier |
| `src/cache.js` | Redis client, circuit breaker, local fallback cache, stampede lock, fail-open writes |
| `src/queue.js` | BullMQ receipt queue with timeout and its own circuit breaker |
| `src/worker.js` | Receipt consumer (PBKDF2) and 10-second PENDING-order reconciler |
| `prisma/schema.prisma` | `Item` and `Order` models |
| `prisma/seed.js` | Seeds item `#1` ("Limited Edition Flash Sneaker", $150.00, stock 500) |

---

## Tech stack

- **Node.js 20** (Alpine) + **Express 4**
- **PostgreSQL 16** via **Prisma 5**
- **Redis 7** via **ioredis** (cache + BullMQ backend)
- **BullMQ 5** for background receipt processing
- **nginx 1.27** as reverse proxy / edge cache
- **Docker Compose** for orchestration

No lockfile is committed — `npm install` resolves the caret-ranged versions at build time.

---

## Prerequisites

- Docker with the Compose plugin (`docker compose version`)
- 3 CPU cores available (all containers are pinned to `cpuset: "0-2"`)
- Ports `8080` free on the host

---

## Quick start (Docker)

**1. Build and start everything**

```bash
docker compose up -d --build
```

This starts five containers: `nginx`, `app`, `worker`, `postgres`, `redis`. The postgres service has a healthcheck and the app waits for it.

**2. Create the database schema**

The schema is **not** applied automatically by the image or Compose file. Run it once:

```bash
docker compose exec app npm run prisma:push
```

**3. Seed the demo item**

```bash
docker compose exec app node prisma/seed.js
```

**4. Verify**

```bash
curl -s http://localhost:8080/health | jq
curl -s http://localhost:8080/get_item/1 | jq
```

Expected: `health` reports `status: ok`, `redis: PONG`, `load.mode: NORMAL`; `get_item` returns the sneaker with `cacheSource` and `degradedMode: NORMAL`.

**Useful commands**

```bash
docker compose ps                 # status
docker compose logs -f app        # follow app logs
docker compose logs -f worker     # follow receipt worker
docker compose down               # stop (add -v to wipe the DB volume)
docker compose restart nginx      # after changing nginx/nginx.conf
docker compose exec nginx nginx -t  # validate nginx config
```

---

## Environment variables

Compose injects these directly — there is no `.env` file in the repo.

| Variable | Used by | Default / value in Compose | Purpose |
|---|---|---|---|
| `PORT` | app | `3000` | Listen port |
| `WORKER_COUNT` | app | `3` | Number of Node cluster workers |
| `DATABASE_URL` | app | `postgresql://flash:flashpass@postgres:5432/flashsale?connection_limit=25` | Prisma connection string; pool size per worker |
| `DATABASE_URL` | worker | same DB, `connection_limit=10` | Separate smaller pool |
| `REDIS_URL` | app, worker | `redis://redis:6379` | Redis cache + BullMQ |
| `RECEIPT_SECRET` | worker | `flash-sale-signing-salt-2026` | Salt for PBKDF2 receipt hashing — **override in production** |

For local (non-Docker) runs, export these yourself, e.g.:

```bash
export DATABASE_URL='postgresql://flash:flashpass@localhost:5432/flashsale?connection_limit=25'
export REDIS_URL='redis://localhost:6379'
export RECEIPT_SECRET='a-long-random-secret'
```

---

## Local development (without Docker)

You still need PostgreSQL and Redis running locally. Then:

```bash
npm install
npx prisma db push
node prisma/seed.js

npm start          # API on :3000 (bypass nginx)
npm run worker     # in a second terminal: receipt worker
```

Without nginx, requests go straight to `http://localhost:3000/get_item/1`, and the edge cache / rate limiting from nginx are not active.

---

## API reference

Base URL: `http://localhost:8080` (through nginx).

| Method | Path | Body | Success | Description |
|---|---|---|---|---|
| `GET` | `/health` | — | `200` | Status of Redis, cache, and current load mode |
| `GET` | `/get_item` or `/get_item/:id` | — | `200` | Item with `cacheSource` and `degradedMode`; defaults to id `1` |
| `POST` | `/checkout` | `{ "itemId": 1, "quantity": 1 }` | `202` | Atomically reserves stock; receipt processed in background |
| `GET` | `/orders/:id` | — | `200` | Order by UUID |
| `PATCH` | `/items/:id/stock` | `{ "stock": 500 }` | `200` | Update stock and sync the cache |

**Examples**

```bash
# Browse an item
curl -s http://localhost:8080/get_item/1 | jq

# Buy one
curl -s -X POST http://localhost:8080/checkout \
  -H 'Content-Type: application/json' \
  -d '{"itemId":1,"quantity":1}' | jq

# Check the order (use the orderId returned above)
curl -s http://localhost:8080/orders/<orderId> | jq

# Restock (the endpoint used in earlier debugging)
curl -s -X PATCH http://localhost:8080/items/1/stock \
  -H 'Content-Type: application/json' \
  -d '{"stock":500}' | jq

# Watch degradation state
curl -s http://localhost:8080/health | jq '.load, .cache'
```

**Status codes**

| Code | Meaning |
|---|---|
| `200` / `202` | Success |
| `400` | Invalid item id, quantity, or stock value |
| `404` | Item / order not found (also `Prisma P2025`) |
| `409` | Sold out (`stock >= quantity` failed) |
| `500` | Unexpected server error |
| `503` | Deliberate load shedding at nginx or in the app — retry after 1 second |

---

## Graceful degradation

Degradation of `/get_item` is driven by **checkout pressure** and **event-loop lag** (`src/app.js:43–61`) — not by the number of people browsing. Browsing only contributes indirectly, by making the event loop lag.

Per worker (there are 3 workers):

| Mode | Trigger (any one) | Approx. cluster-wide | Behavior |
|---|---|---|---|
| `NORMAL` | below both thresholds | — | Full path: Redis → DB with stampede lock |
| `ELEVATED_STALE_ONLY` | `activeCheckouts >= 5` **or** `checkoutsPerSec >= 30` **or** `lagMs >= 25` | ~15 concurrent buys / ~90 buys per second | Only cached or local stale copies are served; no DB on a miss |
| `CRITICAL_SHED` | `activeCheckouts >= 15` **or** `checkoutsPerSec >= 100` **or** `lagMs >= 60` | ~45 concurrent buys / ~300 buys per second | `/get_item` returns `503` + `Retry-After: 1` |

Cache layer fallbacks (`src/cache.js:79–146`):

| Source | Meaning |
|---|---|
| `redis` | Normal hit from Redis |
| `db` | Miss; this worker won the stampede lock and fetched from Postgres |
| `redis-after-wait` | Lost the lock, waited 25 ms, then found the winner's value |
| `memory-stale-spike` | Elevated load: served a slightly old in-process copy, DB untouched |
| `memory-fallback` | Redis failed/circuit open: served an in-process copy |
| `db-redis-bypass` | Redis broken but load normal: went straight to Postgres |
| `shed-db-protection` | Degraded with no data: caller returns `503`, DB protected |

Other ceilings:

- Redis circuit breaker: **3 consecutive failures** (each `commandTimeout: 100 ms`) → skip Redis for **5 seconds** (`src/cache.js:20–42`).
- Receipt queue: **150 ms** enqueue timeout; **3** retries with 200 ms exponential backoff; circuit opens **5 seconds** on failure (`src/queue.js`).
- nginx: **12,000 connections per IP**, **15,000 req/s** with burst **5,000**, **12,000** upstream connections, and **49,152** total sockets (3 × 16,384).
- Checkout gate: **90 connections** at nginx and **30 concurrent checkouts per worker** (≈90 cluster-wide).
- Database: app pool **25 × 3 = 75**, worker **10**, against Postgres `max_connections=200`.

---

## Configuration reference

### nginx (`nginx/nginx.conf`)

- `worker_processes 3`, `worker_connections 16384`, `use epoll`, `multi_accept on`
- `keepalive_timeout 65` / `keepalive_requests 10000` (matched by the app's `keepAliveTimeout 65000` / `headersTimeout 66000`)
- `proxy_cache_path` → `item_cache`, 10 MB keys zone, 100 MB max, 60 s inactive
- `limit_conn_zone` for general and checkout traffic; `limit_req_zone rate=15000r/s`
- Upstream `app_cluster`: `least_conn`, `max_conns=12000`, `keepalive 512`
- `/get_item`: cache valid 1 s, `proxy_cache_lock on`, lock timeout 2 s, stale on `updating error timeout`
- `/checkout`: `limit_conn 90`, timeouts 1 s / 3 s / 3 s
- Default timeouts (other paths): 2 s connect / 5 s send / 5 s read

### App (`src/app.js`, `src/server.js`)

- `express.json({ limit: '16kb' })`
- Event-loop monitor resolution 20 ms, reset every 2 s
- `MAX_CONCURRENT_CHECKOUTS_PER_WORKER = 30`
- `WORKER_COUNT` from env, else `min(cpu count, 3)`; `cluster.SCHED_NONE` lets the kernel distribute connections
- Workers are restarted automatically if they exit

### Cache (`src/cache.js`)

- `ITEM_CACHE_TTL_SECONDS = 30`, `LOCAL_FRESH_MS = 2000`, `LOCAL_STALE_MS = 30000`
- `FAILURE_THRESHOLD = 3`, `CIRCUIT_COOLDOWN_MS = 5000`
- Stampede lock: `SET lock:item:<id> 1 PX 500 NX`, then `sleep(25)` for losers
- Cache writes/invalidation are fail-open, so Redis outages never block checkout

### Database / infra (`docker-compose.yml`)

- All services pinned to CPUs `0-2`, `nofile` soft/hard `65535`
- Postgres: `max_connections=200`, `shared_buffers=256MB`, healthcheck via `pg_isready`
- Redis: `--maxclients 20000 --save "" --appendonly no` (pure in-memory cache)
- Only port `8080` is published to the host; app, DB, and Redis stay internal

---

## Operations and troubleshooting

### `502 Bad Gateway` right after a rebuild

nginx resolves the `app` hostname **once at startup**. If you recreate the app container (`docker compose up -d --build`), its IP changes and nginx keeps dialing the old one:

```
connect() failed (111: Connection refused) while connecting to upstream,
upstream: "http://172.24.0.5:3000/..."
```

Quick fix:

```bash
docker compose restart nginx
```

Permanent fix — add runtime DNS resolution in `nginx/nginx.conf` (inside the `http` block, alongside the upstream):

```nginx
resolver 127.0.0.11 valid=10s;

upstream app_cluster {
    zone app_cluster 64k;          # required for runtime resolution
    least_conn;
    server app:3000 max_conns=12000 resolve;
    keepalive 512;
}
```

Validate with `docker compose exec nginx nginx -t`, then `docker compose restart nginx`.

### `503` responses under load

This is expected behavior, not a crash. Check `curl -s http://localhost:8080/health | jq` and look at `load.mode` and `cache.circuitOpen`. If `503`s appear at normal traffic, lower thresholds may be too aggressive, or the event loop may be blocked by CPU-heavy work.

### Items missing / Prisma errors

The schema and seed are manual steps. Re-run:

```bash
docker compose exec app npm run prisma:push
docker compose exec app node prisma/seed.js
```

### Orders stuck `PENDING`

That means a receipt job was lost while Redis was unavailable. The reconciler in `src/worker.js` picks up `PENDING` orders older than 5 seconds every 10 seconds and marks them `CONFIRMED`. Check `docker compose logs -f worker`.

### Nothing in the cache

`PATCH /items/.../stock` and a successful checkout call the cache sync/invalidation helpers. If Redis is down, the circuit breaker opens and the in-process fallback is used instead — check `health.cache.localEntries`.

---

## Known quirks and limitations

- **Write endpoints are unauthenticated.** `POST /checkout` and `PATCH /items/:id/stock` have no auth — this is a demo/load-test project. Do not expose it publicly without adding authentication and TLS.
- **Schema bootstrap is manual** (no migration files, no init container).
- **No lockfile** — dependencies can drift between builds.
- **Misleading log line:** `src/worker.js:40` prints `concurrency=10`, but the actual BullMQ setting is `concurrency: 2` (`src/worker.js:35`).
- **Single item seeded** — only item `#1`; adjust `prisma/seed.js` for more.
- **CPU-pinned to cores 0–2** — remove the `cpuset` entries in `docker-compose.yml` if you want the scheduler to use more cores.
- **Receipt hashing secret** defaults to a hardcoded salt — always set `RECEIPT_SECRET` in a real deployment.
