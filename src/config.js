// Shared config + small helpers used by the seeder, app nodes and load balancer.
// Keeping prefix generation and shard addressing here means they're identical
// everywhere. Bun auto-loads .env.

import { SHARDS } from "./hash-ring";

// Flush the write buffer once it reaches this many queries.
export const BATCH_SIZE = Number(process.env.BATCH_SIZE ?? 100);

// Backup flush: if a partial buffer sits idle this long, flush it anyway so
// low-traffic searches aren't stranded.
export const FLUSH_INTERVAL_MS = Number(process.env.FLUSH_INTERVAL_MS ?? 5000);

// How many suggestions GET /suggest returns by default.
export const SUGGEST_LIMIT = Number(process.env.SUGGEST_LIMIT ?? 10);

// How many trending queries GET /trending returns by default.
export const TRENDING_LIMIT = Number(process.env.TRENDING_LIMIT ?? 10);

// How many entries to keep in each per-prefix cache. Must be >= SUGGEST_LIMIT;
// the extra room absorbs churn between rebuilds.
export const CACHE_K = Number(process.env.CACHE_K ?? 50);

// Cap how long a prefix can be. The dataset has some 500-char junk rows and
// nobody types 200-char prefixes, so this keeps seeding/writes bounded.
export const MAX_PREFIX_LEN = Number(process.env.MAX_PREFIX_LEN ?? 32);

// Trending decay: multiply every score by DECAY_FACTOR each interval (default
// 10% off per day) so old giants slowly give way to recently active queries.
export const DECAY_FACTOR = Number(process.env.DECAY_FACTOR ?? 0.9);
export const DECAY_INTERVAL_MS = Number(
  process.env.DECAY_INTERVAL_MS ?? 24 * 60 * 60 * 1000,
);

// Trending ZSET bounds. ZINCRBY adds a member per unique query and decay only
// scales scores, so without pruning the set grows forever. After each decay we
// drop members below TRENDING_PRUNE_MIN and trim to the top TRENDING_MAX.
export const TRENDING_MAX = Number(process.env.TRENDING_MAX ?? 1000);
export const TRENDING_PRUNE_MIN = Number(process.env.TRENDING_PRUNE_MIN ?? 0.5);

// Recency-aware ranking (assignment section 7).
// /suggest can sort the same candidates two ways:
//   basic   -> all-time count
//   recency -> blended score that lets recently active queries rank higher
//
//   score = HIST_WEIGHT * log2(1 + count) + RECENCY_WEIGHT * log2(1 + recent_count)
//
// Both terms use log2 so they have diminishing returns. That way a burst of
// recent activity can overtake a stale leader, but a single search can't. The
// recent_count is decayed over time so spikes fade and the order settles back
// toward all-time popularity.
export const RECENCY_HIST_WEIGHT = Number(process.env.RECENCY_HIST_WEIGHT ?? 1);
export const RECENCY_WEIGHT = Number(process.env.RECENCY_WEIGHT ?? 3);
export const RECENCY_DECAY_FACTOR = Number(process.env.RECENCY_DECAY_FACTOR ?? 0.5);
export const RECENCY_DECAY_INTERVAL_MS = Number(
  process.env.RECENCY_DECAY_INTERVAL_MS ?? 60 * 60 * 1000,
);

// Redis key prefixes.
export const SUGGEST_KEY_PREFIX = "q:"; // q:<prefix>  -> count-ranked ZSET
export const RECENCY_KEY_PREFIX = "qr:"; // qr:<prefix> -> recency-ranked ZSET
export const TRENDING_KEY = "trending"; // one per shard, merged at the LB

// Trim + lowercase a query/prefix. Returns "" if blank.
export function normalize(raw) {
  return raw.trim().toLowerCase();
}

// Every prefix of a query: "go" -> ["g", "go"]. Capped at MAX_PREFIX_LEN.
export function prefixesOf(query) {
  const max = Math.min(query.length, MAX_PREFIX_LEN);
  const prefixes = new Array(max);
  for (let i = 1; i <= max; i++) prefixes[i - 1] = query.slice(0, i);
  return prefixes;
}

export function suggestKey(prefix) {
  return SUGGEST_KEY_PREFIX + prefix;
}

export function recencyKey(prefix) {
  return RECENCY_KEY_PREFIX + prefix;
}

// Resolve a ?rank= value. Anything but "recency" means "basic".
export function rankModeOf(raw) {
  return raw === "recency" ? "recency" : "basic";
}

// Redis URL for a shard. The seeder needs all three; an app node only its own.
export function redisUrlFor(shard) {
  const fromEnv = process.env[`REDIS_URL_${shard}`];
  if (fromEnv) return fromEnv;
  // local dev default: three logical DBs on one redis instance
  return `redis://localhost:6379/${Number(shard) - 1}`;
}

// HTTP base URL of the app node for a shard.
export function appUrlFor(shard) {
  return process.env[`APP_URL_${shard}`] ?? `http://localhost:${3000 + Number(shard)}`;
}

export { SHARDS };
