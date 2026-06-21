// Load balancer / reverse proxy. The single public entrypoint.
// It serves the frontend and proxies API calls to the right app node using the
// same hash ring the seeder used, so a request for prefix "goo" always reaches
// the node whose shard holds q:goo. Every routing decision is logged.
//
//   GET  /suggest?q=p  -> hash(p)  -> proxy
//   POST /search {q}   -> hash(q)  -> proxy
//   GET  /trending     -> fan out to all nodes and merge
//   GET  /metrics      -> fan out and sum
//
// /trending is fan-out+merge because each query lives on exactly one shard, so
// merging the per-shard top-N and re-sorting gives the correct global ranking.

import { route, routeRanked } from "./hash-ring";
import { SHARDS, TRENDING_LIMIT, appUrlFor, normalize } from "./config";

const PORT = Number(process.env.LB_PORT ?? process.env.PORT ?? 8080);

function logRoute(method, path, key, shard) {
  console.log(`[LB] ${method} ${path} key="${key}" -> app${shard}`);
}

// Forward a request to the app node that owns a shard.
async function proxy(shard, path, init) {
  try {
    return await fetch(appUrlFor(shard) + path, init);
  } catch (err) {
    console.error(`[LB] upstream app${shard} unreachable:`, err.message);
    return Response.json({ error: `app node ${shard} unavailable` }, { status: 502 });
  }
}

// Failover: try the owner first, then the next shards on the ring. A fallback
// node doesn't own the prefix so it cache-misses and serves from Postgres, which
// still works, just slower. We only fail over on a node being down / 5xx, not on
// a normal 4xx.
async function proxyWithFailover(key, path, init) {
  const ranked = routeRanked(key);
  for (let i = 0; i < ranked.length; i++) {
    const shard = ranked[i];
    if (i === 0) logRoute(init?.method ?? "GET", path.split("?")[0], key, shard);
    else console.log(`[LB] failover -> app${shard} (owner app${ranked[0]} unavailable)`);
    const res = await proxy(shard, path, init);
    if (res.status < 500) return res; // success or a real client error -> done
    if (i === ranked.length - 1) return res; // ran out of shards
  }
  return Response.json({ error: "all app nodes unavailable" }, { status: 503 });
}

// Fan out /trending to every node and merge into one ranking.
async function mergedTrending(limit) {
  const results = await Promise.allSettled(
    SHARDS.map((s) => fetch(`${appUrlFor(s)}/trending?limit=${limit}`).then((r) => r.json())),
  );

  const merged = [];
  for (const r of results) {
    if (r.status === "fulfilled") merged.push(...(r.value.trending ?? []));
  }
  merged.sort((a, b) => b.score - a.score);

  return Response.json({ trending: merged.slice(0, limit) });
}

// Fan out /metrics to every node and combine into a cluster view.
async function aggregatedMetrics() {
  const results = await Promise.allSettled(
    SHARDS.map((s) => fetch(`${appUrlFor(s)}/metrics`).then((r) => r.json())),
  );

  const nodes = [];
  const total = {
    searchesReceived: 0,
    batchesFlushed: 0,
    rowsUpserted: 0,
    cacheHits: 0,
    cacheMisses: 0,
    buffered: 0,
    redisKeys: 0, // summed = total keys across the cluster
  };
  // datasetRows is the same table on every node, so take the max not the sum.
  // Percentiles can't be merged exactly, so report the worst shard's.
  let datasetRows = 0;
  const maxLat = { latencyP50: null, latencyP95: null, latencyP99: null };
  const maxOf = (a, b) => (a == null ? b : b == null ? a : Math.max(a, b));
  for (const r of results) {
    if (r.status !== "fulfilled") continue;
    const m = r.value;
    nodes.push(m);
    for (const k of Object.keys(total)) total[k] += m[k] ?? 0;
    datasetRows = Math.max(datasetRows, m.datasetRows ?? 0);
    maxLat.latencyP50 = maxOf(maxLat.latencyP50, m.latencyP50 ?? null);
    maxLat.latencyP95 = maxOf(maxLat.latencyP95, m.latencyP95 ?? null);
    maxLat.latencyP99 = maxOf(maxLat.latencyP99, m.latencyP99 ?? null);
  }

  const suggestTotal = total.cacheHits + total.cacheMisses;
  return Response.json({
    total: {
      ...total,
      datasetRows,
      ...maxLat,
      cacheHitRate: suggestTotal > 0 ? total.cacheHits / suggestTotal : null,
      writeReduction:
        total.batchesFlushed > 0 ? total.searchesReceived / total.batchesFlushed : null,
    },
    nodes,
  });
}

const server = Bun.serve({
  port: PORT,
  async fetch(req) {
    const url = new URL(req.url);
    const { pathname } = url;

    // GET /suggest?q=<prefix>
    if (req.method === "GET" && pathname === "/suggest") {
      const key = normalize(url.searchParams.get("q") ?? "");
      if (!key) return Response.json({ prefix: "", suggestions: [] });
      return proxyWithFailover(key, `/suggest${url.search}`);
    }

    // POST /search {query}
    if (req.method === "POST" && pathname === "/search") {
      const body = await req.text();
      let key = "";
      try {
        key = normalize(JSON.parse(body).query ?? "");
      } catch {
        return Response.json({ error: "invalid json body" }, { status: 400 });
      }
      if (!key) return Response.json({ error: "missing query" }, { status: 400 });
      return proxyWithFailover(key, "/search", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body,
      });
    }

    // GET /trending (fan-out + merge)
    if (req.method === "GET" && pathname === "/trending") {
      const raw = Number(url.searchParams.get("limit"));
      const limit = Number.isInteger(raw) && raw > 0 ? raw : TRENDING_LIMIT;
      return mergedTrending(limit);
    }

    // GET /metrics (fan-out + sum)
    if (req.method === "GET" && pathname === "/metrics") {
      return aggregatedMetrics();
    }

    // GET /cache/debug?prefix=<p> -> same routing as /suggest, so it reports the
    // node that actually owns the prefix.
    if (req.method === "GET" && pathname === "/cache/debug") {
      const key = normalize(url.searchParams.get("prefix") ?? "");
      if (!key) return Response.json({ error: "missing prefix" }, { status: 400 });
      const shard = route(key);
      logRoute("GET", pathname, key, shard);
      return proxy(shard, `/cache/debug${url.search}`);
    }

    // static frontend
    if (req.method === "GET" && (pathname === "/" || pathname === "/index.html")) {
      return new Response(Bun.file("public/index.html"));
    }
    if (pathname === "/favicon.ico") return new Response(null, { status: 204 });
    if (req.method === "GET" && pathname === "/script.js") {
      return new Response(Bun.file("public/script.js"));
    }

    return new Response("Not Found", { status: 404 });
  },
});

console.log(`Load balancer on :${server.port}`);
for (const s of SHARDS) console.log(`     app${s} -> ${appUrlFor(s)}`);
