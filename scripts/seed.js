// Data loader / seeder. Two phases:
//   1. load the dataset into Postgres query_counts (the source of truth)
//   2. derive each prefix's top-K from Postgres and bulk-load the Redis shards
//      (each prefix -> route(prefix)'s shard, capped at CACHE_K, same policy the
//      cache-updater uses live).
//
// Run:  bun run scripts/seed.js
// Env:  DATABASE_URL, REDIS_URL_1/2/3, SEED_FLUSH=0 to skip wiping first.

import { RedisClient } from "bun";
import { SHARDS, route } from "../src/hash-ring";
import { normalize, redisUrlFor, suggestKey, recencyKey, CACHE_K } from "../src/config";
import { db, bootstrapSchema, bulkLoadCounts, deriveAllTopK } from "../src/db";

// Keep a row only if it has at least one alphanumeric char. The dataset's top
// entry is "-" (blank searches, ~98k hits) plus other punctuation noise that
// would otherwise fill the caches with junk. Real single-letter queries survive.
function isUsableQuery(q) {
  return /[a-z0-9]/i.test(q);
}

const DATA_PATH = process.env.DATA_PATH ?? "data/search_frequencies.json";
const CHUNK = Number(process.env.SEED_CHUNK ?? 5000);
const FLUSH_FIRST = process.env.SEED_FLUSH !== "0";

async function main() {
  await bootstrapSchema();
  console.log("[seed] schema ready");

  // Redis clients for all shards (the seeder is infra, it touches every shard).
  const clients = {};
  for (const shard of SHARDS) {
    clients[shard] = new RedisClient(redisUrlFor(shard));
    await clients[shard].connect();
  }

  if (FLUSH_FIRST) {
    console.log("[seed] wiping Postgres tables + Redis shards for a clean reseed ...");
    await db`TRUNCATE query_counts, dirty_prefixes`;
    await Promise.all(SHARDS.map((s) => clients[s].send("FLUSHDB", [])));
  }

  // Phase 1: load counts into Postgres.
  console.log(`[seed] reading ${DATA_PATH} ...`);
  const entries = JSON.parse(await Bun.file(DATA_PATH).text());

  // Aggregate by normalized query so duplicates merge and no insert chunk touches
  // the same row twice.
  const totals = new Map();
  let dropped = 0;
  for (const { query, count } of entries) {
    const q = normalize(query);
    if (!q || !isUsableQuery(q)) {
      dropped++;
      continue;
    }
    totals.set(q, (totals.get(q) ?? 0) + count);
  }
  console.log(
    `[seed] ${entries.length.toLocaleString()} rows -> ${totals.size.toLocaleString()} ` +
      `unique queries (${dropped.toLocaleString()} junk/blank rows filtered)`,
  );

  let rows = [];
  let loaded = 0;
  for (const [query, count] of totals) {
    rows.push({ query, count });
    if (rows.length >= CHUNK) {
      await bulkLoadCounts(rows);
      loaded += rows.length;
      rows = [];
      if (loaded % 50000 < CHUNK) console.log(`[seed] loaded ${loaded.toLocaleString()} into Postgres`);
    }
  }
  if (rows.length) {
    await bulkLoadCounts(rows);
    loaded += rows.length;
  }
  console.log(`[seed] Postgres load done: ${loaded.toLocaleString()} queries`);

  // Phase 2: derive the per-prefix caches into the shards.
  console.log(`[seed] deriving top-${CACHE_K} caches into shards ...`);
  const perShard = { "1": 0, "2": 0, "3": 0 };
  let pending = [];
  let cacheRows = 0;

  const flush = async () => {
    if (pending.length === 0) return;
    const batch = pending;
    pending = [];
    await Promise.all(batch);
  };

  // Seed both caches: count-ranked (q:) and recency-ranked (qr:). At cold start
  // recent_count is 0, so the two orders match and one pass feeds both.
  for await (const batch of deriveAllTopK(CACHE_K)) {
    for (const { prefix, query, count, recency_score } of batch) {
      const shard = route(prefix);
      pending.push(clients[shard].send("ZADD", [suggestKey(prefix), count, query]));
      pending.push(clients[shard].send("ZADD", [recencyKey(prefix), String(recency_score), query]));
      perShard[shard]++;
      cacheRows++;
      if (pending.length >= CHUNK) await flush();
    }
    await flush();
    console.log(`[seed] derived through len -> ${cacheRows.toLocaleString()} cache rows`);
  }
  await flush();

  console.log(`[seed] done. ${cacheRows.toLocaleString()} cache rows`);
  for (const shard of SHARDS) {
    console.log(`[seed]   shard ${shard}: ${perShard[shard].toLocaleString()} cache rows`);
  }

  for (const shard of SHARDS) clients[shard].close();
  await db.close();
}

main().catch((err) => {
  console.error("[seed] failed:", err);
  process.exit(1);
});
