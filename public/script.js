// Frontend dashboard.
// Vanilla JS, all requests go to the load balancer (same origin). Four live bits:
//   1. typeahead suggestions (debounced /suggest), Popular/Trending ranking
//   2. trending board (/trending)
//   3. system pulse panel (/metrics): p95, cache hit rate, write reduction, rows
//   4. hash-ring view: per-node hits/keys + the routing decision for the query

const $ = (id) => document.getElementById(id);
const input = $("q");
const clearBtn = $("clear");
const searchBtn = $("search-btn");
const spinnerEl = $("spinner");
const suggestionsEl = $("suggestions");
const statusEl = $("status");
const trendingEl = $("trending");
const ringEl = $("ring");
const routeEl = $("route-line");
const tabs = [...document.querySelectorAll(".tabs button")];

const DEBOUNCE_MS = 150;
let activeIndex = -1;
let currentSuggestions = [];
let rankMode = "basic"; // Popular = basic, Trending = recency
let lastPrefix = "";
let lastShard = null; // which shard served the most recent /suggest

// --- helpers ---------------------------------------------------------------
function debounce(fn, wait) {
  let t;
  return (...args) => {
    clearTimeout(t);
    t = setTimeout(() => fn(...args), wait);
  };
}
function escapeHtml(s) {
  return s.replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}
function setLoading(on) { spinnerEl.classList.toggle("on", on); }
function compact(n) {
  if (n == null) return "—";
  if (n >= 1_000_000) return (n / 1_000_000).toFixed(1) + "M";
  if (n >= 1_000) return Math.round(n / 1_000) + "K";
  return String(n);
}

function highlight(text, prefix) {
  if (prefix && text.toLowerCase().startsWith(prefix.toLowerCase())) {
    return `<mark>${escapeHtml(text.slice(0, prefix.length))}</mark>${escapeHtml(text.slice(prefix.length))}`;
  }
  return escapeHtml(text);
}

// --- suggestions -----------------------------------------------------------
function renderSuggestions(prefix, suggestions) {
  currentSuggestions = suggestions;
  activeIndex = -1;
  suggestionsEl.innerHTML = suggestions
    .map(
      (s, i) =>
        `<li role="option" data-i="${i}" data-q="${escapeHtml(s)}">` +
        `<span class="ico">↗</span><span>${highlight(s, prefix)}</span></li>`,
    )
    .join("");
}

// Run a /suggest and update the suggestion list + routing line.
async function querySuggest(prefix) {
  if (!prefix) {
    renderSuggestions("", []);
    updateRoute(null);
    return;
  }
  setLoading(true);
  try {
    const res = await fetch(`/suggest?q=${encodeURIComponent(prefix)}&rank=${rankMode}`);
    const data = await res.json();

    // Drop stale responses if the user kept typing.
    if (input.value.trim() === prefix) {
      renderSuggestions(prefix, data.suggestions ?? []);
      lastShard = data.shard ?? null;
      updateRoute({ prefix, shard: data.shard, source: data.source, n: (data.suggestions ?? []).length });
      paintActiveNode();
    }
  } catch {
    statusEl.style.color = "#d6492f";
    statusEl.textContent = "⚠ suggest request failed";
  } finally {
    setLoading(false);
  }
}
const debouncedSuggest = debounce(querySuggest, DEBOUNCE_MS);

// --- routing line (consistent hashing made visible) ------------------------
function updateRoute(info) {
  if (!info) {
    routeEl.innerHTML = `type a query to see routing…`;
    return;
  }
  const hitClass = info.source === "cache" ? "hit" : "miss";
  const verdict = info.source === "cache" ? "HIT" : "MISS";
  routeEl.innerHTML =
    `<b>q:${escapeHtml(info.prefix)}</b> → <b>app-${escapeHtml(String(info.shard ?? "?"))}</b> ` +
    `· <span class="${hitClass}">${verdict}</span>`;
}

// --- metrics + hash ring (polled live) -------------------------------------
function paintActiveNode() {
  [...ringEl.querySelectorAll(".node")].forEach((n) =>
    n.classList.toggle("active", n.dataset.shard === String(lastShard)),
  );
}

function renderRing(nodes) {
  // Sort by shard id so the cards are stable across polls.
  const sorted = [...nodes].sort((a, b) => String(a.shard).localeCompare(String(b.shard)));
  ringEl.innerHTML = sorted
    .map(
      (n) =>
        `<div class="node${String(n.shard) === String(lastShard) ? " active" : ""}" data-shard="${escapeHtml(String(n.shard))}">` +
        `<div class="badge">N${escapeHtml(String(n.shard))}</div>` +
        `<div><div class="nm">Cache node ${escapeHtml(String(n.shard))}</div>` +
        `<div class="ns">${n.cacheHits ?? 0} hits · ${compact(n.redisKeys ?? 0)} keys</div></div></div>`,
    )
    .join("");
}

async function pollMetrics() {
  try {
    const res = await fetch("/metrics");
    const { total, nodes } = await res.json();
    const nodeCount = (nodes ?? []).length;

    const p95 = total?.latencyP95;
    $("m-p95").textContent = p95 == null ? "—" : p95.toFixed(2);

    const hr = total?.cacheHitRate;
    $("m-hitrate").textContent = hr == null ? "—" : (hr * 100).toFixed(1) + "%";
    $("m-hitrate-sub").textContent = `across ${nodeCount} node${nodeCount === 1 ? "" : "s"}`;

    const wr = total?.writeReduction;
    $("m-writes").textContent = wr == null ? "—" : wr.toFixed(1) + "×";
    $("m-rows").textContent = compact(total?.datasetRows ?? null);

    renderRing(nodes ?? []);
  } catch {
    /* leave last-known values on a transient failure */
  }
}

// --- trending --------------------------------------------------------------
async function loadTrending() {
  try {
    const res = await fetch("/trending");
    const data = await res.json();
    const list = data.trending ?? [];
    trendingEl.innerHTML = list.length
      ? list
          .map(
            (t, i) =>
              `<li data-q="${escapeHtml(t.query)}">` +
              `<span class="rank">${String(i + 1).padStart(2, "0")}</span>` +
              `<span class="q">${escapeHtml(t.query)}</span>` +
              `<span class="score">${Math.round(t.score).toLocaleString()}</span></li>`,
          )
          .join("")
      : `<li class="empty">No searches yet — submit one below.</li>`;
  } catch {
    trendingEl.innerHTML = `<li class="empty">trending unavailable</li>`;
  }
}

// --- submit ----------------------------------------------------------------
async function submitSearch(query) {
  query = (query ?? "").trim();
  if (!query) return;
  input.value = query;
  toggleClear();
  renderSuggestions(query, []);
  statusEl.style.color = "var(--green)";
  statusEl.textContent = `Searched: “${query}” — count update queued`;
  try {
    await fetch("/search", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query }),
    });
  } catch {
    statusEl.style.color = "#d6492f";
    statusEl.textContent = "⚠ search request failed";
  }
  loadTrending();
  pollMetrics();
}

// --- events ----------------------------------------------------------------
function toggleClear() { clearBtn.classList.toggle("on", input.value.length > 0); }

input.addEventListener("input", () => {
  lastPrefix = input.value.trim();
  toggleClear();
  debouncedSuggest(lastPrefix);
});

input.addEventListener("keydown", (e) => {
  const items = [...suggestionsEl.querySelectorAll("li")];
  if (e.key === "ArrowDown" && items.length) {
    e.preventDefault();
    activeIndex = (activeIndex + 1) % items.length;
  } else if (e.key === "ArrowUp" && items.length) {
    e.preventDefault();
    activeIndex = (activeIndex - 1 + items.length) % items.length;
  } else if (e.key === "Enter") {
    submitSearch(activeIndex >= 0 ? currentSuggestions[activeIndex] : input.value);
    return;
  } else if (e.key === "Escape") {
    renderSuggestions("", []);
    return;
  } else {
    return;
  }
  items.forEach((li, i) => li.setAttribute("aria-selected", i === activeIndex));
});

searchBtn.addEventListener("click", () =>
  submitSearch(activeIndex >= 0 ? currentSuggestions[activeIndex] : input.value),
);

clearBtn.addEventListener("click", () => {
  input.value = "";
  lastPrefix = "";
  toggleClear();
  renderSuggestions("", []);
  updateRoute(null);
  input.focus();
});

suggestionsEl.addEventListener("click", (e) => {
  const li = e.target.closest("li");
  if (li) submitSearch(li.dataset.q);
});

trendingEl.addEventListener("click", (e) => {
  const li = e.target.closest("li[data-q]");
  if (li) {
    input.value = li.dataset.q;
    lastPrefix = li.dataset.q;
    toggleClear();
    querySuggest(li.dataset.q);
    input.focus();
  }
});

$("refresh-trending").addEventListener("click", loadTrending);

// Tabs: Popular (all-time count) vs Trending (recency-aware), same /suggest API.
tabs.forEach((btn) => {
  btn.addEventListener("click", () => {
    rankMode = btn.dataset.rank;
    tabs.forEach((b) => b.setAttribute("aria-pressed", String(b === btn)));
    if (lastPrefix) querySuggest(lastPrefix);
  });
});

// Hide the suggestion dropdown when clicking outside the search box.
document.addEventListener("click", (e) => {
  if (!e.target.closest(".search")) renderSuggestions("", []);
});

// --- boot ------------------------------------------------------------------
loadTrending();
pollMetrics();
setInterval(pollMetrics, 2500); // keep the system pulse + ring live
setInterval(loadTrending, 8000);
