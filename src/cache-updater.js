// Cache updater.
// Decides what each per-prefix cache should hold (computed from Postgres) but
// doesn't write Redis itself. It POSTs each refreshed cache to the app node that
// owns the prefix's shard, and that node writes its own Redis. So every shard
// has exactly one writer (its app node), and the updater needs no Redis access,
// just Postgres + the app-node mesh.
//
// Loop: poll dirty_prefixes -> claim a batch with DELETE ... RETURNING ->
// recompute each prefix's top-K -> group by owning shard -> POST each group.
// A group whose POST fails is re-marked dirty so it retries.

import { route } from "./hash-ring";
import {
  db,
  topKForPrefix,
  topKForPrefixRecency,
  decayRecentCounts,
  markDirty,
} from "./db";
import {
  CACHE_K,
  SHARDS,
  appUrlFor,
  prefixesOf,
  RECENCY_DECAY_FACTOR,
  RECENCY_DECAY_INTERVAL_MS,
} from "./config";

const POLL_INTERVAL_MS = Number(process.env.CACHE_POLL_INTERVAL_MS ?? 1000);
const DIRTY_BATCH = Number(process.env.CACHE_DIRTY_BATCH ?? 200);

// Push one shard's batch of cache updates to its app node.
async function pushToShard(shard, updates) {
  const res = await fetch(`${appUrlFor(shard)}/internal/cache`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ updates }),
  });
  if (!res.ok) throw new Error(`app${shard} /internal/cache -> ${res.status}`);
}

// Process up to DIRTY_BATCH dirty prefixes; return how many were claimed so the
// caller can keep draining a backlog.
//
// Claiming with DELETE ... RETURNING avoids the SELECT-then-DELETE race: if a
// /search bumps a prefix after we claim it, it just re-inserts a fresh dirty row
// (the old one is gone) and gets reprocessed next cycle. Rebuilds read the source
// of truth, so a redundant rebuild is harmless.
async function runCycle() {
  const claimed = await db`
    DELETE FROM dirty_prefixes
    WHERE prefix IN (
      SELECT prefix FROM dirty_prefixes ORDER BY dirty_at ASC LIMIT ${DIRTY_BATCH}
    )
    RETURNING prefix
  `;

  if (claimed.length === 0) return 0;
  const prefixes = claimed.map((c) => c.prefix);

  // recompute both rankings for each prefix (bounded by the PG pool)
  const updates = await Promise.all(
    prefixes.map(async (prefix) => ({
      prefix,
      topK: await topKForPrefix(prefix, CACHE_K),
      topKRecency: await topKForPrefixRecency(prefix, CACHE_K),
    })),
  );

  // group by owning shard, push one batch per shard
  const byShard = new Map();
  for (const u of updates) {
    const shard = route(u.prefix);
    let group = byShard.get(shard);
    if (!group) byShard.set(shard, (group = []));
    group.push(u);
  }

  await Promise.all(
    [...byShard].map(async ([shard, group]) => {
      try {
        await pushToShard(shard, group);
      } catch (err) {
        console.error(
          `[updater] shard ${shard} push failed, re-marking ${group.length} dirty:`,
          err.message,
        );
        await markDirty(group.map((g) => g.prefix));
      }
    }),
  );

  return claimed.length;
}

let running = false;
async function tick() {
  if (running) return; // don't overlap cycles
  running = true;
  try {
    // drain the backlog this tick while batches keep coming back full
    let n;
    do {
      n = await runCycle();
      if (n > 0) console.log(`[updater] rebuilt ${n} prefix cache(s)`);
    } while (n === DIRTY_BATCH);
  } catch (err) {
    console.error("[updater] cycle failed:", err);
  } finally {
    running = false;
  }
}

const timer = setInterval(() => void tick(), POLL_INTERVAL_MS);

// Recency decay (section 7) lives here, not in the app nodes, because it mutates
// Postgres recent_count (the source of truth). After decaying we re-mark the
// affected queries' prefixes dirty so the served recency cache actually fades;
// otherwise a query that spiked then went quiet keeps its inflated rank.
async function runRecencyDecay() {
  try {
    const affected = await decayRecentCounts(RECENCY_DECAY_FACTOR);
    if (affected.length === 0) return;
    const prefixes = new Set();
    for (const q of affected) for (const p of prefixesOf(q)) prefixes.add(p);
    await markDirty([...prefixes]);
    console.log(
      `[updater] decayed recent_count for ${affected.length} queries; ` +
        `re-marked ${prefixes.size} prefixes for recency-cache rebuild`,
    );
  } catch (err) {
    console.error("[updater] recency decay failed:", err);
  }
}

const decayTimer = setInterval(() => void runRecencyDecay(), RECENCY_DECAY_INTERVAL_MS);

const shutdown = async () => {
  console.log("[updater] shutting down ...");
  clearInterval(timer);
  clearInterval(decayTimer);
  while (running) await new Promise((r) => setTimeout(r, 20)); // let the cycle finish
  await db.close({ timeout: 5 });
  process.exit(0);
};
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

console.log(
  `Cache updater: poll=${POLL_INTERVAL_MS}ms batch=${DIRTY_BATCH} K=${CACHE_K} ` +
    `-> app nodes [${SHARDS.map((s) => appUrlFor(s)).join(", ")}]`,
);
