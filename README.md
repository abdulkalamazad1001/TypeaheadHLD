# Distributed Search Typeahead

> **Assignment:** Build a Search Typeahead System
> **Name:** Abdul Kalam Azad &nbsp;·&nbsp; **Roll No:** 24BCS10053

A production-shaped **search autocomplete** service — the suggestion dropdown you
see in search engines and e-commerce sites — built to demonstrate the backend
data-system design behind it: how query-popularity is stored, how suggestions are
served in **sub-millisecond** reads, how the cache is **distributed with
consistent hashing**, how write pressure is absorbed with **batched writes**, and
how ranking blends **all-time popularity with recency**.

**Postgres is the durable source of truth; three Redis shards are a derived
per-prefix top-K cache** that a consistent-hash load balancer reads from. A
central **cache-updater** keeps the shards in sync from Postgres, so a live search
becomes visible in suggestions on _any_ shard while each app node still talks only
to its own Redis. Built entirely on **Bun** (`Bun.serve`, `Bun.RedisClient`,
`Bun.sql`) in plain JavaScript — no Express, no `ioredis`, no `pg`, no build step.

![Architecture](./Architecture.png)

---

## Table of contents

- [Quick start](#quick-start)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Project structure](#project-structure)
- [Data model](#data-model)
- [How it works](#how-it-works)
  - [1. Consistent hashing](#1-consistent-hashing-the-ring)
  - [2. Two-tier storage & cross-shard consistency](#2-two-tier-storage--cross-shard-consistency)
  - [3. Caching & cache-miss fallback (§6)](#3-caching--cache-miss-fallback-6)
  - [4. Batch writes (§8)](#4-batch-writes-8)
  - [5. Trending & recency-aware ranking (§7)](#5-trending--recency-aware-ranking-7)
  - [6. Failover](#6-failover)
- [API reference](#api-reference)
- [The UI dashboard (§9)](#the-ui-dashboard-9)
- [Performance (§10)](#performance-10)
- [Configuration](#configuration)
- [Running it](#running-it)
- [Dataset](#dataset)
- [Assignment coverage](#assignment-coverage)
- [Design decisions & trade-offs](#design-decisions--trade-offs)

---

## Quick start

**Prerequisite:** Docker (with Compose). That's it — Bun, Redis and Postgres all
run inside containers.

```bash
docker compose up --build
# 1. postgres + 3 redis shards come up healthy
# 2. the one-shot `seed` job loads Postgres and derives the shard caches, then exits
# 3. app1/app2/app3, the cache-updater and the load balancer start
# 4. open http://localhost:8080
```

Then try it from the browser, or hit the API directly:

```bash
curl "http://localhost:8080/suggest?q=go"                 # top-10 suggestions for "go"
curl "http://localhost:8080/suggest?q=go&rank=recency"    # recency-aware ranking (§7)
curl -X POST localhost:8080/search -H 'content-type: application/json' -d '{"query":"google maps"}'
curl "http://localhost:8080/trending"                     # global trending board
curl "http://localhost:8080/cache/debug?prefix=go"        # which shard owns "go" + hit/miss
curl "http://localhost:8080/metrics"                      # live cluster counters
```

Tear down with `docker compose down -v`. Local-dev (no Docker for the app) and
benchmark instructions are in [Running it](#running-it).

---

## Architecture

```
                         ┌──────────────────────────────┐
        Browser ───────► │  Load Balancer  (src/lb.js)   │  consistent-hash router
                         │  • GET  /suggest  → route(p)  │  + static frontend
                         │  • POST /search   → route(q)  │  + /trending fan-out+merge
                         │  • GET  /trending → fan-out    │  + failover on node outage
                         └───────┬───────────┬───────────┘
                                 │           │  (one shard owns each key)
              ┌──────────────────┘           └───────────────────┐
              ▼                               ▼                    ▼
      ┌───────────────┐             ┌───────────────┐    ┌───────────────┐
      │ App node 1    │             │ App node 2    │    │ App node 3    │
      │ (src/server.  │             │               │    │               │
      │  js)          │             │               │    │               │
      │  ▲ reads      │             │               │    │               │
      │  │ writes ▼   │             │               │    │               │
      │ Redis shard 1 │             │ Redis shard 2 │    │ Redis shard 3 │
      │  q:<prefix>   │             │  q:<prefix>   │    │  q:<prefix>   │
      │  qr:<prefix>  │             │  qr:<prefix>  │    │  qr:<prefix>  │
      │  trending     │             │  trending     │    │  trending     │
      └───────┬───────┘             └───────┬───────┘    └───────┬───────┘
              │  batch UPSERT counts        │                    │
              │  + mark prefixes dirty      ▼                    │
              │                   ┌────────────────────┐         │
              └──────────────────►│  Postgres          │◄────────┘
                                  │  (source of truth) │
                                  │  query_counts      │
                                  │  dirty_prefixes    │
                                  └─────────┬──────────┘
                                            │ poll dirty → recompute top-K
                                            ▼
                                  ┌────────────────────┐
                                  │  Cache updater      │  POSTs refreshed top-K to
                                  │ (src/cache-updater. │  /internal/cache on the
                                  │  js)                │  owning shard's app node
                                  └────────────────────┘  (holds no Redis connection)
```

**Read path** (`GET /suggest?q=p`): LB hashes the prefix → proxies to the owning
app node → one `ZREVRANGE` on its local Redis shard → up to 10 suggestions. On a
cache miss it falls back to Postgres and re-warms the cache.

**Write path** (`POST /search {q}`): LB hashes the query → app node buffers it in
memory and returns `202` immediately. On a batch flush the node UPSERTs counts
into Postgres and marks every affected prefix dirty. The cache-updater turns those
dirty prefixes into refreshed top-K caches on the owning shards.

| Component | File | Responsibility |
| --------- | ---- | -------------- |
| **Consistent-hash ring** | `src/hash-ring.js` | FNV-1a + 150 virtual nodes. `route(key)` maps any prefix/query → shard; `routeRanked(key)` gives the owner + fallback order. Imported identically by the seeder, LB, app nodes and updater, so routing is globally consistent. |
| **Load balancer** | `src/lb.js` | Single public entrypoint. Hashes `/suggest` & `/search` to the owning node, fan-out+merges `/trending` and `/metrics`, serves the frontend, logs every routing decision, and **fails over** to the next shard on a node outage. |
| **App node** | `src/server.js` | Stateless Bun HTTP server paired 1:1 with one Redis shard. Serves reads, buffers + batch-writes, owns its Redis (only writer), runs trending decay. |
| **Cache updater** | `src/cache-updater.js` | Polls `dirty_prefixes`, recomputes each prefix's top-K from Postgres, and pushes it **through** the owning app node (`POST /internal/cache`). Holds no Redis connection. |
| **Seeder** | `scripts/seed.js` | Loads the dataset into Postgres, then derives every prefix's top-K and bulk-loads both shard caches. |
| **Frontend** | `public/` | Vanilla-JS live dashboard (suggestions, trending, system-pulse metrics, hash-ring view). |
| **SQL layer** | `src/db.js` | All Postgres queries + the shared recency-score SQL fragment. |
| **Config** | `src/config.js` | Shared constants + pure helpers (prefix generation, key naming, env). |

---

## Tech stack

| Concern | Choice | Why |
| ------- | ------ | --- |
| Runtime | **Bun** | One fast runtime with built-in HTTP, Redis, SQL clients and a test runner — zero dependencies. |
| HTTP | `Bun.serve()` | No Express needed. |
| Cache | **Redis** (3 shards) via `Bun.RedisClient` | Sorted Sets (`ZSET`) give O(log N) ranked top-K reads. |
| Source of truth | **Postgres** via `Bun.sql` | Durable, transactional, supports the `LIKE 'prefix%'` range scan and window-function derivation. |
| Orchestration | **Docker Compose** | 9 containers with strict per-shard networking. |
| Language | **JavaScript (ESM)** | No build step, no transpile. |

---

## Project structure

```
.
├── src/
│   ├── hash-ring.js       # consistent-hash ring: route() + routeRanked()
│   ├── config.js          # shared constants + pure helpers (env, key naming)
│   ├── db.js              # Postgres layer (Bun.sql) + recency-score SQL
│   ├── server.js          # App node: /suggest /search /trending /metrics ...
│   ├── lb.js              # Load balancer / reverse proxy (public entrypoint)
│   └── cache-updater.js   # derives top-K from Postgres → pushes to shards
├── scripts/
│   ├── seed.js            # load dataset into PG, derive shard caches
│   ├── bench.js           # latency / hit-rate / write-reduction benchmark
│   └── demo-recency.js    # §7 basic-vs-recency before/after demonstration
├── public/
│   ├── index.html         # dashboard UI
│   └── script.js          # frontend logic (debounce, tabs, metrics, hash-ring)
├── test/
│   └── hash-ring.test.js  # consistent-hash determinism + balance + failover order
├── data/
│   └── search_frequencies.json   # the dataset ({query, count}[])
├── docs/
│   ├── API.md             # full API reference with examples
│   └── screenshots/
├── Dockerfile             # shared image for app nodes / LB / seeder
├── docker-compose.yml     # 9-container cluster + strict networking
├── README.md  ·  PERFORMANCE.md  ·  Architecture.png  ·  Agent.md
```

---

## Data model

**Postgres** (source of truth)

| Table | Columns | Purpose |
| ----- | ------- | ------- |
| `query_counts` | `query` PK, `count` BIGINT, `recent_count` BIGINT | Authoritative all-time totals + a decaying recency signal (§7). Indexed `text_pattern_ops` so `query LIKE 'prefix%'` is a range scan. |
| `dirty_prefixes` | `prefix` PK, `dirty_at` TIMESTAMPTZ | Work queue: prefixes whose cache needs rebuilding. Indexed on `dirty_at` for the updater's `ORDER BY dirty_at LIMIT N` claim. |

**Redis** (derived cache, per shard)

| Key | Type | Contents |
| --- | ---- | -------- |
| `q:<prefix>` | ZSET | Top-`CACHE_K` queries for the prefix, scored by **all-time count**. |
| `qr:<prefix>` | ZSET | Same prefix's top-K, scored by the **blended recency score** (§7). |
| `trending` | ZSET | This shard's recently-searched queries, decayed + size-bounded. |

A `/suggest` read is a single `ZREVRANGE` on `q:` (or `qr:` for recency) — O(log N + limit).

---

## How it works

### 1. Consistent hashing (the ring)

`src/hash-ring.js` builds a hash ring from the shard list and **150 virtual nodes
per shard** (so the keyspace spreads evenly instead of clumping). `route(key)`
hashes the key with **FNV-1a (32-bit)** and binary-searches clockwise to the
owning shard — O(log n). Because the seeder, LB, app nodes and updater all import
the **same** module and build the ring identically, a given prefix resolves to the
same shard everywhere — that is what makes the distributed cache coherent.

`routeRanked(key)` returns the owner **plus the ordered fallback shards** (the
standard consistent-hash walk), which the LB uses for [failover](#6-failover).

> `bun test` asserts the ring is deterministic across independent instances and
> distributes 30k random keys to within ±25% of an even split.

### 2. Two-tier storage & cross-shard consistency

The subtle part of a sharded typeahead: a search for query `q` and a suggestion
read for prefix `p` hash to **different shards** (`hash(q) ≠ hash(p)`). A naive
design that writes the suggestion cache directly from the receiving app node would
never make `q` visible on `p`'s shard — and strict 1:1 networking makes
cross-shard writes impossible anyway.

**The fix:** Postgres is the single source of truth. App nodes write **counts**
to Postgres and mark affected prefixes dirty. The **cache-updater** computes each
dirty prefix's top-K from Postgres and pushes it — _through the owning shard's app
node_ (`POST /internal/cache`) — into that shard's Redis by `route(prefix)`.

So **each Redis shard has exactly one writer (its own app node)** — the strictest
form of the 1:1 rule — yet every live search becomes globally visible, because the
cache is rebuilt on the exact shard `/suggest` reads from. The updater holds **no
Redis connection at all**; it reaches shards only via the app-node mesh.

### 3. Caching & cache-miss fallback (§6)

`/suggest` reads the Redis shard first. **On a miss it falls back to Postgres**
(`source:"db"` in the response), returns the answer, and fire-and-forget marks the
prefix dirty so the updater warms the cache for next time. The cache is kept fresh
by **invalidation** (rebuild-on-dirty), not blind TTLs, so stale data never
lingers — exactly what §6 asks for. Misses happen only for never-before-seen
prefixes from live searches; seeded prefixes are a steady-state hit.

### 4. Batch writes (§8)

`POST /search` **never writes synchronously.** The query is pushed to an in-memory
buffer and `202` is returned immediately. A flush is triggered the instant the
buffer hits `BATCH_SIZE` (100), with a timed `FLUSH_INTERVAL_MS` safety net for low
traffic. A flush **dedups counts in memory** (a `Map`), then UPSERTs them into
Postgres and marks affected prefixes dirty in **one transaction**.

**Measured: ~91 searches per database transaction (90.9× write reduction).**

**Failure trade-offs (the honest part §8 asks for):**

- **Crash before flush loses the buffered window** (≤ `BATCH_SIZE−1` searches, or a
  `FLUSH_INTERVAL_MS` worth). Acceptable because these are **approximate popularity
  counts** — losing a few increments out of millions never changes a top-K.
- **Mitigations:** `SIGTERM`/`SIGINT` flush the buffer before exit; a failed batch
  is **re-queued to the front of the buffer** and retried.
- **Retry-safety ordering:** the (tolerable, approximate) trending `ZINCRBY` is
  written *before* the authoritative Postgres UPSERT, so a retry can only ever
  double-count trending — never the source-of-truth totals.
- Larger `BATCH_SIZE` → higher reduction, more at risk on crash; shorter
  `FLUSH_INTERVAL_MS` → fresher data, smaller batches.

### 5. Trending & recency-aware ranking (§7)

`/suggest` supports **two orderings over the same candidate set**, via the same API:

- `rank=basic` (default, the 60% version) → sort by **all-time `count`**.
- `rank=recency` (the enhanced 20% version) → sort by a **blended score** so
  recently-active queries outrank stale historical giants:

```
score = HIST_WEIGHT · log2(1 + count) + RECENCY_WEIGHT · log2(1 + recent_count)
        (defaults: HIST_WEIGHT = 1, RECENCY_WEIGHT = 3)
```

The five questions §7 asks, answered:

1. **Tracking recent searches.** Every batched `/search` increments both `count`
   (permanent) and `recent_count` (recent activity) on the query's Postgres row —
   one extra column, no new store.
2. **How recency affects ranking.** `recent_count` enters the score with weight 3×.
   Both terms are **log2-compressed** (diminishing returns), so a *burst* on a
   modestly-popular query can overtake an all-time leader, while a *single* search
   cannot (no flapping).
3. **Avoiding permanent over-ranking.** The cache-updater **decays `recent_count`**
   (`×0.5` each interval) and re-marks affected prefixes dirty, so the served order
   fades; `count` is never decayed. A spike that goes quiet converges back to its
   all-time rank — verified end-to-end (a 300-search burst rose to #1, then decayed
   back to its true #7 as `recent_count` floored to 0).
4. **Keeping the cache current.** The updater recomputes the blended top-K whenever
   a prefix is dirtied (every search **and** every decay tick) and pushes the
   refreshed `qr:<prefix>` ZSET to the owning shard — reads stay O(1).
5. **Trade-offs.** Derive-time blending keeps reads fast (recency adds **no read
   latency**) at the cost of a second cache (≈2× suggestion-cache memory) and
   eventual consistency (recency lags a search by one updater cycle).

The global **trending board** (`GET /trending`) is backed by per-shard `trending`
ZSETs, merged at the LB. Each tick applies a 10% decay **and bounds the set**
(drops faded members, caps to `TRENDING_MAX`) so it can't grow unbounded.

```bash
bun run demo:recency   # bursts a query and prints basic-vs-recency side by side
```

### 6. Failover

The LB routes the owner first, then walks the ring (`routeRanked`) to the next
shard if the owner is unreachable. A fallback node doesn't own the prefix, so it
**cache-misses and serves from Postgres** (§6) — the request still succeeds, just
slower. A downed shard degrades to slower reads instead of errors. (Demonstrated
by stopping a node and watching `/suggest` keep answering via `source:"db"`.)

---

## API reference

All endpoints are served by the **Load Balancer** at `http://localhost:8080`.
Full request/response examples → [`docs/API.md`](./docs/API.md).

| Method | Path | Purpose |
| ------ | ---- | ------- |
| GET | `/suggest?q=<prefix>[&rank=basic\|recency][&limit=N]` | Up to 10 prefix matches, sorted by count (or recency). Cache → Postgres fallback. |
| POST | `/search` `{query}` | Records a search; returns the dummy `{ "message": "Searched" }` (`202`). Buffered + batched. |
| GET | `/trending[?limit=N]` | Globally-merged trending queries. |
| GET | `/cache/debug?prefix=<p>` | Which shard owns the prefix, and whether it's a cache hit/miss there. |
| GET | `/metrics` | Cluster counters: cache hit rate, write-reduction, per-shard keys, server-side p50/p95/p99. |

---

## The UI dashboard (§9)

A single-page vanilla-JS dashboard served at `/`. Every §9 requirement, and where
it lives in `public/`:

| §9 requirement | Where / how |
| -------------- | ----------- |
| Search input box | `#q` input. |
| Suggestion dropdown updating as you type | `#suggestions`, refreshed by a **150ms-debounced** `/suggest`. |
| Submit on **Enter** or a **Search button** | `keydown`+Enter and the `#search-btn` click both call `submitSearch()`. |
| Display of the dummy search response | The `{"message":"Searched"}` body from `POST /search` shown in a banner. |
| Trending searches section | `#trending`, loaded on page load + after each submit. |
| Loading and error states | Spinner during in-flight `/suggest`; failures show a `⚠` message. |
| Basic keyboard support | ↑/↓ navigate suggestions, Enter submits the highlighted one. |
| Clean, usable layout | Responsive dashboard, prefix highlighting, clear (✕) button. |
| _Bonus:_ basic-vs-recency in the UI | **Popular / Trending tabs** re-query the same `/suggest` under `rank=recency`. |
| _Bonus:_ observability | Live **System pulse** (p95, hit rate, write-reduction, dataset rows) + a **consistent-hash-ring view** showing per-node `hits · keys` and the live routing decision (`q:<prefix> → app-N · HIT/MISS`) — the distributed-systems internals, made visible. |

| Suggestions (debounced, prefix-highlighted) | Dashboard (trending + system pulse + hash ring) |
| --- | --- |
| ![suggestions](./docs/screenshots/ui-suggestions.png) | ![dashboard](./docs/screenshots/ui-trending.png) |

---

## Performance (§10)

Headline numbers from `bun run bench` against the live cluster (full report +
methodology + honest localhost caveat → [PERFORMANCE.md](./PERFORMANCE.md)):

| Metric | Value |
| ------ | ----- |
| `/suggest` latency **p95** | **~1.2ms** (basic) / ~1.4ms (recency) |
| `/suggest` p99 / mean | ~2.3ms / ~0.6ms |
| Throughput (concurrency 32, localhost) | ~50,000 req/s |
| Cache hit rate | 100% on seeded prefixes (+ live Postgres fallback) |
| **Write reduction from batching** | **90.9×** (~91 searches / DB transaction) |

`/metrics` also exposes an **honest server-side p50/p95/p99** measured inside the
app node (so it excludes the browser/network overhead the in-page dashboard timer
includes); the recorder is an O(1) ring buffer so measuring never slows the read
path.

```bash
bun run bench                          # latency + hit rate + write reduction
curl -s localhost:8080/metrics | jq    # live cluster counters
```

---

## Configuration

All knobs are environment variables (Bun auto-loads `.env`); defaults are sensible
for the demo.

| Var | Default | Purpose |
| --- | ------- | ------- |
| `DATABASE_URL` | local Postgres | Source of truth (Bun.sql). |
| `BATCH_SIZE` | `100` | Buffer size that triggers a batch write. |
| `FLUSH_INTERVAL_MS` | `5000` | Safety-net flush for partial buffers. |
| `MAX_PREFIX_LEN` | `32` | Cap prefix generation (dataset has long junk rows). |
| `CACHE_K` | `50` | Depth of each derived top-K cache (≥ `SUGGEST_LIMIT`). |
| `CACHE_POLL_INTERVAL_MS` / `CACHE_DIRTY_BATCH` | `1000` / `200` | Cache-updater cadence + batch size. |
| `SUGGEST_LIMIT` / `TRENDING_LIMIT` | `10` / `10` | Result counts (§2: show 10 suggestions). |
| `DECAY_FACTOR` / `DECAY_INTERVAL_MS` | `0.9` / `86400000` | Trending decay (10% / 24h). |
| `TRENDING_MAX` / `TRENDING_PRUNE_MIN` | `1000` / `0.5` | Bound the trending ZSET (cap size + drop faded members). |
| `RECENCY_HIST_WEIGHT` / `RECENCY_WEIGHT` | `1` / `3` | Blend weights for recency ranking (§7). |
| `RECENCY_DECAY_FACTOR` / `RECENCY_DECAY_INTERVAL_MS` | `0.5` / `3600000` | `recent_count` decay (§7). |
| `SHARD_ID`, `PORT`, `REDIS_URL` | per node | App-node identity. |
| `REDIS_URL_1/2/3` | localhost DBs | Shard URLs (seeder). |
| `APP_URL_1/2/3`, `LB_PORT` | localhost | App-node URLs + LB port (LB / updater). |

---

## Running it

### Full cluster (Docker Compose) — recommended

```bash
docker compose up --build      # see Quick start above; open http://localhost:8080
docker compose down -v         # stop + wipe volumes
```

**Strict networking** (`docker-compose.yml`): each `appN` shares a Redis network
**only** with its own `redisN`; app nodes + LB + cache-updater meet on `mesh`;
Postgres lives on `pg`. The cache-updater touches no Redis at all — it reaches
shards only through the app nodes — so the only component on all three shard
networks is the one-shot `seed` job (which must write Redis directly, before the
app nodes exist).

### Local dev (Bun on the host, Redis + Postgres in Docker)

```bash
docker run -d -p 6379:6379 redis:7-alpine                          # shards = DB 0/1/2
docker run -d -p 5432:5432 -e POSTGRES_USER=typeahead \
  -e POSTGRES_PASSWORD=typeahead -e POSTGRES_DB=typeahead postgres:16-alpine
bun run seed                                                        # load PG + derive caches
bun run dev:app1 & bun run dev:app2 & bun run dev:app3 &            # ports 3001/2/3
bun run dev:updater &                                              # cache-updater
bun run dev:lb                                                     # http://localhost:8080
```

### Tests, benchmark & demos

```bash
bun test              # consistent-hash determinism, balance, failover order (no cluster needed)
bun run bench         # p50/p95/p99 latency, cache hit rate, write reduction (cluster up)
bun run demo:recency  # §7 basic-vs-recency ranking, before/after, in logs (cluster up)
```

---

## Dataset

`data/search_frequencies.json` — an array of `{ "query", "count" }` objects: an
aggregated search-query → frequency log. Counts are real aggregate frequencies
(`google`, `yahoo`, `ebay`, …), so popularity ranking is meaningful out of the box.

| Metric | Value |
| ------ | ----- |
| Raw rows | 93,396 |
| Unique queries (after junk filter) | 93,387 |
| **Total search events (Σ counts)** | **1,724,222** |
| Top query | `google` (32,396) |

**On the §3 "100,000 queries" minimum — stated honestly:** the file has **93,387
unique queries** (just under the 100k *row* line) but represents **1.72M total
search events** (far over 100k by volume). The loader filters 9 pure-punctuation
junk rows — most importantly the `"-"` blank-search row (~98k hits) that would
otherwise dominate the caches with noise (real single-letter queries like `g` are
kept). To swap in a larger dataset, drop any `[{query,count}]` JSON at the same
path and re-seed.

---

## Assignment coverage

| Rubric component (marks) | Where it lives |
| ------------------------ | -------------- |
| **Basic implementation (60)** | Dataset ingestion `scripts/seed.js`; suggestions UI `public/`; `GET /suggest` + `POST /search`; query-count store (Postgres `src/db.js`); distributed cache over 3 Redis shards by consistent hashing `src/hash-ring.js`; cache-miss → Postgres fallback (§6). |
| **Trending searches (20)** | Recency-aware `/suggest?rank=recency` + `recent_count` decay → [§7](#5-trending--recency-aware-ranking-7); global trending board `GET /trending`. Demo: `bun run demo:recency`. |
| **Batch writes (20)** | In-memory buffer + `BATCH_SIZE`/interval flush `src/server.js`; **90.9× write reduction** ([PERFORMANCE.md](./PERFORMANCE.md)); [failure trade-offs](#4-batch-writes-8). |
| **Deliverables (§12)** | This README · [API docs](./docs/API.md) · [Performance report](./PERFORMANCE.md) · `Architecture.png` · [screenshots](#the-ui-dashboard-9) · [dataset](#dataset). |

---

## Design decisions & trade-offs

- **Postgres as source of truth + Redis as a derived cache** (not Redis-only): the
  cache can be lost and fully rebuilt from Postgres; counts are durable and
  transactional. Cost: a cache-updater component and eventual consistency.
- **Pre-derived per-prefix top-K** (not query-time ranking): `/suggest` is a single
  O(1) `ZREVRANGE` with no computation on the hot path. Cost: cache memory (every
  prefix × `CACHE_K`, ×2 for the recency cache) and a rebuild step.
- **One writer per Redis shard** (updater pushes through app nodes): the strictest
  form of the 1:1 app↔shard rule, yet still globally consistent. Cost: a network
  hop (`/internal/cache`) instead of a direct Redis write.
- **Approximate, batched counts** (not synchronous, exact writes): ~91× fewer DB
  writes and instant `202`s. Cost: a bounded crash window of buffered searches.
- **Derive-time recency blending** (not read-time): recency adds no read latency.
  Cost: a second cache and one-cycle staleness after a search.
- **Plain JavaScript on Bun, zero dependencies**: no build step, no supply chain.

> **Note on scope.** Latency figures are from an all-local Docker cluster, so they
> are optimistic (no real network between LB and app nodes); the *shape* — cached
> vs DB-fallback, batched vs per-request — is what generalises. Known limitations
> (prefix-only matching, single Redis per shard, in-memory buffer) are documented
> as deliberate trade-offs for the assignment's scope.
#   T y p e a h e a d H L D  
 