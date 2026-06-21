// Consistent hashing ring.
// Maps any string (a search prefix or full query) to one of the shards.
// The seeder, load balancer, app nodes and cache-updater all import this same
// module, so route(key) gives the same shard everywhere. Virtual nodes spread
// the keyspace evenly across the physical shards.

// Logical shard ids. App node i is paired with redis<i>.
export const SHARDS = ["1", "2", "3"];

// Replicas per shard placed around the ring (more = smoother distribution).
export const VIRTUAL_NODES = 150;

// FNV-1a 32-bit hash. Fast, no deps, returns an unsigned 32-bit int so positions
// are stable across processes.
export function fnv1a32(str) {
  let hash = 0x811c9dc5; // FNV offset basis
  for (let i = 0; i < str.length; i++) {
    hash ^= str.charCodeAt(i);
    // multiply by the FNV prime (16777619) using shifts to stay in 32 bits
    hash +=
      (hash << 1) + (hash << 4) + (hash << 7) + (hash << 8) + (hash << 24);
  }
  return hash >>> 0;
}

export class HashRing {
  constructor(shards = SHARDS, virtualNodes = VIRTUAL_NODES) {
    this.ring = []; // {hash, shard} entries, sorted by hash
    this.virtualNodes = virtualNodes;
    for (const shard of shards) {
      for (let v = 0; v < this.virtualNodes; v++) {
        this.ring.push({ hash: fnv1a32(`${shard}#${v}`), shard });
      }
    }
    this.ring.sort((a, b) => a.hash - b.hash);
    this.shardCount = new Set(shards).size;
  }

  // Index of the first ring entry with hash >= h (wraps to 0). Binary search.
  startIndex(h) {
    const ring = this.ring;
    let lo = 0;
    let hi = ring.length - 1;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (ring[mid].hash < h) lo = mid + 1;
      else hi = mid;
    }
    return ring[lo].hash >= h ? lo : 0;
  }

  // Owner of key first, then the next distinct shards clockwise. The LB uses
  // this for failover: if the owner is down, try the next shard.
  routeRanked(key) {
    const ring = this.ring;
    const start = this.startIndex(fnv1a32(key));
    const out = [];
    const seen = new Set();
    for (let i = 0; i < ring.length && out.length < this.shardCount; i++) {
      const shard = ring[(start + i) % ring.length].shard;
      if (!seen.has(shard)) {
        seen.add(shard);
        out.push(shard);
      }
    }
    return out;
  }

  // The shard that owns a key.
  route(key) {
    return this.ring[this.startIndex(fnv1a32(key))].shard;
  }
}

// Shared ring used everywhere.
export const ring = new HashRing();

export function route(key) {
  return ring.route(key);
}

export function routeRanked(key) {
  return ring.routeRanked(key);
}
