// App node.
// A stateless Bun HTTP server tied to one Redis shard. The load balancer decides
// which node a request goes to (via the shared hash ring), so by the time a
// request gets here it already belongs to this shard.
//
// Endpoints:
//   GET  /suggest?q=<prefix>   read top-N from the local shard
//   POST /search  {query}      buffer the query, return 202 right away
//   GET  /trending             this shard's trending (the LB merges all shards)
//   GET  /metrics              counters for the dashboard / benchmark
//   GET  /health               redis + postgres reachability
//   POST /internal/cache       cache-updater pushes refreshed caches here
//
// Writes are buffered and flushed in batches: a flush UPSERTs counts into
// Postgres and marks the affected prefixes dirty. The cache-updater then rebuilds
// those prefixes' caches on whichever shard owns them, so a live search shows up
// in /suggest across shards even though this node only ever writes its own Redis.

import { RedisClient } from "bun";
import { route } from "./hash-ring";
import {
  db,
  recordCountsAndDirty,
  topKForPrefix,
  topKForPrefixRecency,
  markDirty,
} from "./db";
import {
  BATCH_SIZE,
  FLUSH_INTERVAL_MS,
  SUGGEST_LIMIT,
  TRENDING_LIMIT,
  DECAY_FACTOR,
  DECAY_INTERVAL_MS,
  TRENDING_MAX,
  TRENDING_PRUNE_MIN,
  TRENDING_KEY,
  normalize,
  prefixesOf,
  suggestKey,
  recencyKey,
  rankModeOf,
  redisUrlFor,
} from "./config";

const SHARD_ID = process.env.SHARD_ID ?? "1";
const PORT = Number(process.env.PORT ?? 3000 + Number(SHARD_ID));
const REDIS_URL = process.env.REDIS_URL ?? redisUrlFor(SHARD_ID);

const redis = new RedisClient(REDIS_URL);

// In-memory write buffer + batch writer.

const buffer = []; // queries waiting to be flushed
let draining = null; // the in-progress drain, so only one runs at a time

// Counters for /metrics. Approximate, reset on restart.
const metrics = {
  searchesReceived: 0,
  batchesFlushed: 0,
  rowsUpserted: 0,
  cacheHits: 0,
  cacheMisses: 0,
};

// Recent /suggest service times (ms) for the p50/p95/p99 in /metrics. This is
// the server-side latency, so it doesn't include browser/network time. Stored
// in a fixed ring buffer so recording is O(1) and never slows the read path.
const LAT_CAP = 500;
const latencies = new Float64Array(LAT_CAP);
let latCount = 0; // valid samples so far (grows to LAT_CAP, then stays)
let latIdx = 0; // next write position
function recordLatency(ms) {
  latencies[latIdx] = ms;
  latIdx = (latIdx + 1) % LAT_CAP;
  if (latCount < LAT_CAP) latCount++;
}
// All three percentiles from one sort (order doesn't matter for percentiles).
function latencyPercentiles() {
  if (latCount === 0) return { p50: null, p95: null, p99: null };
  const sorted = Array.from(latencies.subarray(0, latCount)).sort((a, b) => a - b);
  const at = (p) => sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)];
  return { p50: at(50), p95: at(95), p99: at(99) };
}

// Row count of query_counts, cached 60s so the dashboard polling /metrics
// doesn't COUNT(*) every time. Keeps the last value on a transient PG error.
let datasetRowsCache = { value: 0, at: 0 };
async function getDatasetRows() {
  const now = Date.now();
  if (datasetRowsCache.value > 0 && now - datasetRowsCache.at < 60_000) {
    return datasetRowsCache.value;
  }
  try {
    const [row] = await db`SELECT count(*)::int AS n FROM query_counts`;
    datasetRowsCache = { value: row?.n ?? 0, at: now };
  } catch {
    // keep the stale value
  }
  return datasetRowsCache.value;
}

// Flush one batch:
//   1. dedup the chunk's counts in memory (PG can't touch the same row twice)
//   2. UPSERT counts into Postgres and mark every affected prefix dirty (one tx)
//   3. ZINCRBY the completed queries into this shard's trending ZSET
// Trending is written before the Postgres UPSERT on purpose: if the flush fails
// and the chunk is replayed, the worst case is a double-counted trending score
// (tolerable), never a double-counted authoritative total.
async function writeChunk(batch) {
  const counts = new Map();
  for (const q of batch) counts.set(q, (counts.get(q) ?? 0) + 1);

  const prefixes = new Set();
  for (const query of counts.keys()) {
    for (const prefix of prefixesOf(query)) prefixes.add(prefix);
  }

  // trending -> local Redis (auto-pipelined)
  const pipeline = [];
  for (const [query, count] of counts) {
    pipeline.push(redis.send("ZINCRBY", [TRENDING_KEY, String(count), query]));
  }
  await Promise.all(pipeline);

  // counts + dirty marks -> Postgres
  await recordCountsAndDirty(counts, prefixes);

  metrics.batchesFlushed++;
  metrics.rowsUpserted += counts.size;
  console.log(
    `[app${SHARD_ID}] flushed ${batch.length} searches ` +
      `(${counts.size} unique, ${prefixes.size} prefixes dirtied) ` +
      `[batch #${metrics.batchesFlushed}]`,
  );
}

// Drain the buffer in BATCH_SIZE chunks. On failure, put the chunk back at the
// front and stop so we don't hot-loop; it retries on the next trigger.
async function drain() {
  while (buffer.length > 0) {
    const batch = buffer.splice(0, BATCH_SIZE);
    try {
      await writeChunk(batch);
    } catch (err) {
      console.error(`[app${SHARD_ID}] batch flush failed, re-queuing:`, err);
      buffer.unshift(...batch);
      return;
    }
  }
}

// Start a drain if one isn't already running.
function scheduleFlush() {
  if (!draining) draining = drain().finally(() => (draining = null));
  return draining;
}

// Backup flush for low traffic so a partial buffer isn't left sitting.
setInterval(() => {
  if (buffer.length > 0) void scheduleFlush();
}, FLUSH_INTERVAL_MS);

// Trending decay.

// Multiply every trending score by DECAY_FACTOR, then bound the set: drop members
// below prune_min and trim to the top `max`. Without the bound the ZSET grows by
// one member per unique query forever. One Lua script keeps it atomic.
// ARGV = [factor, prune_min, max]. Returns [remaining, removed].
const DECAY_LUA = `
local key = KEYS[1]
local factor = tonumber(ARGV[1])
local prune_min = tonumber(ARGV[2])
local max = tonumber(ARGV[3])
local items = redis.call('ZRANGE', key, 0, -1, 'WITHSCORES')
for i = 1, #items, 2 do
  redis.call('ZADD', key, tonumber(items[i + 1]) * factor, items[i])
end
-- prune faded members, then cap the set to the top max members by score
redis.call('ZREMRANGEBYSCORE', key, '-inf', '(' .. prune_min)
local card = redis.call('ZCARD', key)
local removed = 0
if card > max then
  removed = redis.call('ZREMRANGEBYRANK', key, 0, card - max - 1)
end
return {redis.call('ZCARD', key), removed}
`;

async function runDecay() {
  try {
    const res = await redis.send("EVAL", [
      DECAY_LUA,
      "1",
      TRENDING_KEY,
      String(DECAY_FACTOR),
      String(TRENDING_PRUNE_MIN),
      String(TRENDING_MAX),
    ]);
    const [remaining, removed] = Array.isArray(res) ? res : [0, 0];
    console.log(
      `[app${SHARD_ID}] applied ${DECAY_FACTOR}x decay; trending now ${remaining} entries ` +
        `(pruned ${removed})`,
    );
  } catch (err) {
    console.error(`[app${SHARD_ID}] decay failed:`, err);
  }
}

setInterval(() => void runDecay(), DECAY_INTERVAL_MS);

// Suggestion cache writes (only via POST /internal/cache).

// Replace a prefix's cache atomically: DEL then ZADD the top-K in one call, so
// /suggest never sees an empty key mid-rebuild. ARGV = [score, member, ...].
const REPLACE_LUA = `
redis.call('DEL', KEYS[1])
for i = 1, #ARGV, 2 do
  redis.call('ZADD', KEYS[1], ARGV[i], ARGV[i + 1])
end
return 1
`;

// Flatten a scored top-K into [score, member, ...] for REPLACE_LUA.
function toArgv(entries) {
  const argv = [];
  for (const { query, count } of entries) argv.push(String(count), query);
  return argv;
}

// Apply pushed cache updates to this shard's Redis. Each prefix carries both the
// count cache (q:) and the recency cache (qr:). Reject any prefix this shard
// doesn't own, as a guard against a misrouted push.
async function applyCacheUpdates(updates) {
  const pipeline = [];
  let applied = 0;
  let rejected = 0;
  for (const { prefix, topK, topKRecency } of updates) {
    if (route(prefix) !== SHARD_ID) {
      rejected++;
      continue;
    }
    pipeline.push(
      redis.send("EVAL", [REPLACE_LUA, "1", suggestKey(prefix), ...toArgv(topK)]),
    );
    if (topKRecency) {
      pipeline.push(
        redis.send("EVAL", [REPLACE_LUA, "1", recencyKey(prefix), ...toArgv(topKRecency)]),
      );
    }
    applied++;
  }
  await Promise.all(pipeline);
  return { applied, rejected };
}

// HTTP server.

const json = (data, status = 200) =>
  Response.json(data, { status, headers: { "access-control-allow-origin": "*" } });

// Parse ?limit= to a positive int, else fall back to def.
function parseLimit(raw, def) {
  const n = Number(raw);
  return Number.isInteger(n) && n > 0 ? n : def;
}

// Parse a WITHSCORES reply into {query, score}. Bun returns RESP3 (array of
// [member, score] tuples); we also handle the flat RESP2 layout just in case.
function parseScored(raw) {
  if (!Array.isArray(raw)) return [];
  if (raw.length > 0 && Array.isArray(raw[0])) {
    return raw.map(([query, score]) => ({ query, score: Number(score) }));
  }
  const out = [];
  for (let i = 0; i < raw.length; i += 2) {
    out.push({ query: String(raw[i]), score: Number(raw[i + 1]) });
  }
  return out;
}

const server = Bun.serve({
  port: PORT,
  async fetch(req) {
    try {
    const url = new URL(req.url);

    // GET /suggest?q=<prefix>[&rank=basic|recency]
    // Read top-N from the local shard. On a miss, fall back to Postgres and warm
    // the cache. rank=recency reads the blended cache, default reads count.
    if (req.method === "GET" && url.pathname === "/suggest") {
      const t0 = performance.now();
      const prefix = normalize(url.searchParams.get("q") ?? "");
      if (!prefix) return json({ prefix: "", suggestions: [], source: "cache" });

      const limit = parseLimit(url.searchParams.get("limit"), SUGGEST_LIMIT);
      const rank = rankModeOf(url.searchParams.get("rank"));
      const key = rank === "recency" ? recencyKey(prefix) : suggestKey(prefix);

      let suggestions = await redis.send("ZREVRANGE", [key, "0", String(limit - 1)]);
      let source = "cache";

      // miss -> Postgres fallback, then mark dirty so the updater rebuilds it
      if (suggestions.length === 0) {
        metrics.cacheMisses++;
        const rows =
          rank === "recency"
            ? await topKForPrefixRecency(prefix, limit)
            : await topKForPrefix(prefix, limit);
        suggestions = rows.map((r) => r.query);
        source = "db";
        if (suggestions.length > 0) markDirty([prefix]).catch(() => {});
      } else {
        metrics.cacheHits++;
      }

      recordLatency(performance.now() - t0);
      return json({ shard: SHARD_ID, prefix, rank, source, suggestions });
    }

    // POST /search {query} -> buffer it, return 202 (no synchronous write)
    if (req.method === "POST" && url.pathname === "/search") {
      let query = "";
      try {
        query = normalize((await req.json()).query ?? "");
      } catch {
        return json({ error: "invalid json body" }, 400);
      }
      if (!query) return json({ error: "missing query" }, 400);

      metrics.searchesReceived++;
      const buffered = buffer.push(query); // push returns the new length
      if (buffered >= BATCH_SIZE) void scheduleFlush(); // primary flush trigger

      return json({ message: "Searched", query, buffered }, 202);
    }

    // GET /trending -> this shard's trending (LB merges all shards)
    if (req.method === "GET" && url.pathname === "/trending") {
      const limit = parseLimit(url.searchParams.get("limit"), TRENDING_LIMIT);
      const raw = await redis.send("ZREVRANGE", [
        TRENDING_KEY,
        "0",
        String(limit - 1),
        "WITHSCORES",
      ]);
      return json({ shard: SHARD_ID, trending: parseScored(raw) });
    }

    // GET /cache/debug?prefix=<p> -> which node owns it + hit/miss here
    if (req.method === "GET" && url.pathname === "/cache/debug") {
      const prefix = normalize(url.searchParams.get("prefix") ?? "");
      if (!prefix) return json({ error: "missing prefix" }, 400);

      const [cachedRaw, cachedRecencyRaw] = await Promise.all([
        redis.send("ZCARD", [suggestKey(prefix)]),
        redis.send("ZCARD", [recencyKey(prefix)]),
      ]);
      const cached = Number(cachedRaw);
      const cachedRecency = Number(cachedRecencyRaw);
      return json({
        prefix,
        node: `app${SHARD_ID}`,
        shard: SHARD_ID,
        status: cached > 0 ? "hit" : "miss",
        cached,
        recencyCached: cachedRecency,
      });
    }

    // GET /metrics -> this node's counters (LB aggregates across nodes)
    if (req.method === "GET" && url.pathname === "/metrics") {
      const suggestTotal = metrics.cacheHits + metrics.cacheMisses;
      // live keyspace size of this shard + dataset row count (cached)
      const [redisKeys, datasetRows] = await Promise.all([
        redis.send("DBSIZE", []).then(Number).catch(() => 0),
        getDatasetRows(),
      ]);
      const lat = latencyPercentiles();
      return json({
        shard: SHARD_ID,
        buffered: buffer.length,
        searchesReceived: metrics.searchesReceived,
        batchesFlushed: metrics.batchesFlushed,
        rowsUpserted: metrics.rowsUpserted,
        cacheHits: metrics.cacheHits,
        cacheMisses: metrics.cacheMisses,
        redisKeys,
        datasetRows,
        latencyP50: lat.p50,
        latencyP95: lat.p95,
        latencyP99: lat.p99,
        cacheHitRate: suggestTotal > 0 ? metrics.cacheHits / suggestTotal : null,
        writeReduction:
          metrics.batchesFlushed > 0
            ? metrics.searchesReceived / metrics.batchesFlushed
            : null,
      });
    }

    // POST /internal/cache -> cache-updater pushes refreshed caches here; this
    // node writes them to its own Redis. Not proxied by the LB.
    if (req.method === "POST" && url.pathname === "/internal/cache") {
      let updates;
      try {
        updates = (await req.json()).updates ?? [];
      } catch {
        return json({ error: "invalid json body" }, 400);
      }
      const result = await applyCacheUpdates(updates);
      return json({ shard: SHARD_ID, ...result });
    }

    // GET /health -> redis + postgres reachability. 503 only if Redis is down,
    // since /suggest still serves from cache without Postgres.
    if (req.method === "GET" && url.pathname === "/health") {
      let redisUp = true;
      let pgUp = true;
      try {
        await redis.send("PING", []);
      } catch {
        redisUp = false;
      }
      try {
        await db`SELECT 1`;
      } catch {
        pgUp = false;
      }
      return json(
        {
          shard: SHARD_ID,
          buffered: buffer.length,
          redis: redisUp ? "up" : "down",
          postgres: pgUp ? "up" : "down",
        },
        redisUp ? 200 : 503,
      );
    }

    return json({ error: "not found" }, 404);
    } catch (err) {
      // catch-all so a stray throw (e.g. a redis blip) returns clean JSON
      console.error(`[app${SHARD_ID}] unhandled request error:`, err);
      return json({ error: "internal error" }, 500);
    }
  },
});

// Flush whatever is buffered before exit so we don't lose searches.
const shutdown = async () => {
  console.log(`[app${SHARD_ID}] shutting down, flushing buffer ...`);
  server.stop();
  if (draining) await draining;
  await scheduleFlush();
  redis.close();
  await db.close({ timeout: 5 });
  process.exit(0);
};
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

console.log(
  `App node ${SHARD_ID} on :${server.port} -> redis ${REDIS_URL} ` +
    `(routing self-check: route("a")=${route("a")})`,
);
