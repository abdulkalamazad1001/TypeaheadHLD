// Postgres layer (Bun.sql). This is the durable source of truth.
// query_counts holds the authoritative per-query totals. The Redis shards are
// just a cache derived from this table by the seeder and the cache-updater.
// App nodes write counts here and mark prefixes dirty; they never write the
// suggestion cache directly.
//
// A couple of Bun.sql quirks worth remembering:
//   - bulk insert: ${sql(rows, ...cols)} composes with ON CONFLICT DO UPDATE
//   - you must dedup rows first; touching the same row twice in one INSERT aborts it
//   - BIGINT columns come back as strings (which is fine, ZADD wants a string)
//   - multi-statement DDL has to go through .simple()

import { SQL } from "bun";
import { MAX_PREFIX_LEN, RECENCY_HIST_WEIGHT, RECENCY_WEIGHT } from "./config";

export const DATABASE_URL =
  process.env.DATABASE_URL ?? "postgres://typeahead:typeahead@localhost:5432/typeahead";

// One pooled client per process.
export const db = new SQL(DATABASE_URL, { max: Number(process.env.PG_POOL_MAX ?? 10) });

// The blended recency score as a SQL fragment, defined once and reused by the
// live recency query, the cold-start derivation and the cache-updater so every
// path ranks the same way. The weights are Number()-coerced config (never user
// input) so inlining them is safe.
const HW = Number.isFinite(RECENCY_HIST_WEIGHT) ? RECENCY_HIST_WEIGHT : 1;
const RW = Number.isFinite(RECENCY_WEIGHT) ? RECENCY_WEIGHT : 3;
export const RECENCY_SCORE_SQL = `(${HW} * log(2.0, (1 + count)::numeric) + ${RW} * log(2.0, (1 + recent_count)::numeric))`;

// Create the schema if it doesn't exist. The seeder is the only DDL writer, but
// this is idempotent anyway. The text_pattern_ops index makes LIKE 'prefix%' a
// range scan regardless of DB collation.
export async function bootstrapSchema(client = db) {
  await client`
    CREATE TABLE IF NOT EXISTS query_counts (
      query        TEXT PRIMARY KEY,
      count        BIGINT NOT NULL,
      recent_count BIGINT NOT NULL DEFAULT 0
    );
    -- recent_count is the decaying recency signal (section 7).
    ALTER TABLE query_counts ADD COLUMN IF NOT EXISTS recent_count BIGINT NOT NULL DEFAULT 0;
    CREATE INDEX IF NOT EXISTS query_counts_query_pattern_idx
      ON query_counts (query text_pattern_ops);
    CREATE TABLE IF NOT EXISTS dirty_prefixes (
      prefix   TEXT PRIMARY KEY,
      dirty_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    -- the updater claims work with ORDER BY dirty_at LIMIT N, so index it
    CREATE INDEX IF NOT EXISTS dirty_prefixes_dirty_at_idx
      ON dirty_prefixes (dirty_at);
  `.simple();
}

// Escape LIKE metacharacters so a user prefix matches literally. Pair with ESCAPE '\'.
export function escapeLike(prefix) {
  return prefix.replace(/[\\%_]/g, (c) => "\\" + c);
}

// The write path. One transaction so a dirty mark is never visible to the
// updater before its count is committed. counts and prefixes must be deduped
// by the caller. recent_count grows with the same delta as count (a brand-new
// query is immediately "recent"); it's decayed later, count never is.
export async function recordCountsAndDirty(counts, prefixes) {
  if (counts.size === 0) return;
  const countRows = [...counts].map(([query, count]) => ({ query, count, recent_count: count }));
  const prefixRows = [...prefixes].map((prefix) => ({ prefix }));

  await db.begin(async (tx) => {
    await tx`
      INSERT INTO query_counts ${tx(countRows, "query", "count", "recent_count")}
      ON CONFLICT (query) DO UPDATE
        SET count = query_counts.count + EXCLUDED.count,
            recent_count = query_counts.recent_count + EXCLUDED.recent_count
    `;
    if (prefixRows.length > 0) {
      await tx`
        INSERT INTO dirty_prefixes ${tx(prefixRows, "prefix")}
        ON CONFLICT (prefix) DO UPDATE SET dirty_at = now()
      `;
    }
  });
}

// Re-mark prefixes dirty without changing counts. Used to requeue a batch whose
// shard push failed so it retries next cycle.
export async function markDirty(prefixes, client = db) {
  if (prefixes.length === 0) return;
  const rows = prefixes.map((prefix) => ({ prefix }));
  await client`
    INSERT INTO dirty_prefixes ${client(rows, "prefix")}
    ON CONFLICT (prefix) DO UPDATE SET dirty_at = now()
  `;
}

// Top-K queries for a prefix by count desc. The query ASC tiebreak has to match
// the seeder's window function so rebuilds are stable. Uses the LIKE range scan.
export async function topKForPrefix(prefix, k, client = db) {
  return await client`
    SELECT query, count FROM query_counts
    WHERE query LIKE ${escapeLike(prefix) + "%"} ESCAPE ${"\\"}
    ORDER BY count DESC, query ASC
    LIMIT ${k}
  `;
}

// Top-K for a prefix by the blended recency score (section 7). Ranks over all
// candidates for the prefix, not just the count leaders, so a low-all-time but
// currently-hot query can show up. The returned "count" is the blended score.
export async function topKForPrefixRecency(prefix, k, client = db) {
  return await client.unsafe(
    `SELECT query, round(${RECENCY_SCORE_SQL}, 6)::float8 AS count
       FROM query_counts
      WHERE query LIKE $1 ESCAPE '\\'
      ORDER BY ${RECENCY_SCORE_SQL} DESC, query ASC
      LIMIT $2`,
    [escapeLike(prefix) + "%", k],
  );
}

// Decay every non-zero recent_count and return the queries that changed. The
// caller re-derives those queries' prefixes so the served recency cache reflects
// the decay (otherwise a query that spiked then went quiet keeps its inflated
// rank forever). floor() lets a fading spike reach 0 and drop out.
export async function decayRecentCounts(factor, client = db) {
  const rows = await client.unsafe(
    `UPDATE query_counts
        SET recent_count = floor(recent_count * $1)
      WHERE recent_count > 0
      RETURNING query`,
    [factor],
  );
  return rows.map((r) => r.query);
}

// Cold-start: derive the top-K for every distinct prefix from query_counts.
// Chunked by prefix length so peak memory is one length-class, not the whole
// table at once. At cold start recent_count = 0, so the recency order equals the
// count order and one pass can feed both caches.
export async function* deriveAllTopK(k, client = db) {
  for (let len = 1; len <= MAX_PREFIX_LEN; len++) {
    const batch = await client.unsafe(
      `WITH expanded AS (
         SELECT query, count, recent_count, left(query, $1) AS prefix
         FROM query_counts
         WHERE length(query) >= $1
       ), ranked AS (
         SELECT prefix, query, count, recent_count,
                row_number() OVER (PARTITION BY prefix ORDER BY count DESC, query ASC) AS rn
         FROM expanded
       )
       SELECT prefix, query, count,
              round(${RECENCY_SCORE_SQL}, 6)::float8 AS recency_score
       FROM ranked WHERE rn <= $2`,
      [len, k],
    );
    if (batch.length > 0) yield batch;
  }
}

// Bulk-insert raw dataset counts (seeder). Caller chunks + dedups.
export async function bulkLoadCounts(rows, client = db) {
  if (rows.length === 0) return;
  await client`
    INSERT INTO query_counts ${client(rows, "query", "count")}
    ON CONFLICT (query) DO UPDATE
      SET count = query_counts.count + EXCLUDED.count
  `;
}
