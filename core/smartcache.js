/**
 * smartcache.js (ESM)
 * Preserves named exports (getAsync, setAsync, isFresh, episodeTTL) while adding
 * non-overwrite protection for empty/failed payloads, configurable TTLs,
 * stale-while-revalidate metadata, and in-flight deduplication.
 */

const DEFAULT_TTL_SEC = Math.max(30, parseInt(process.env.CACHE_TTL_SECONDS || process.env.DEFAULT_REDIS_TTL || '900', 10) || 900);
const STALE_GRACE_SEC = Math.max(60, parseInt(process.env.CACHE_STALE_SECONDS || '3600', 10) || 3600);
const CACHE_ENABLED = String(process.env.CACHE_ENABLED || '').toLowerCase() === 'true';

const memoryStore = new Map();
const inFlightRequests = new Map();

let redisClientPromise = null;

async function getRedisClient() {
  if (!CACHE_ENABLED) return null;
  if (!process.env.UPSTASH_REDIS_REST_URL || !process.env.UPSTASH_REDIS_REST_TOKEN) {
    return null;
  }
  if (!redisClientPromise) {
    redisClientPromise = (async () => {
      try {
        const mod = await import('@upstash/redis');
        return new mod.Redis({
          url: process.env.UPSTASH_REDIS_REST_URL,
          token: process.env.UPSTASH_REDIS_REST_TOKEN,
        });
      } catch {
        return null;
      }
    })();
  }
  return redisClientPromise;
}

export function episodeTTL(statusOrMeta) {
  const status = typeof statusOrMeta === 'string'
    ? statusOrMeta.toUpperCase()
    : String(statusOrMeta?.status || '').toUpperCase();
  if (status === 'FINISHED') return 86400;      // 24h
  if (status === 'RELEASING') return 900;        // 15m
  if (status === 'NOT_YET_RELEASED') return 3600;// 1h
  return DEFAULT_TTL_SEC;
}

export function hasUsableEpisodes(value) {
  if (!value) return false;
  if (Array.isArray(value)) return value.length > 0;
  if (typeof value === 'object') {
    if (Array.isArray(value.episodes) && value.episodes.length > 0) return true;
    if (Array.isArray(value.sub) && value.sub.length > 0) return true;
    if (Array.isArray(value.dub) && value.dub.length > 0) return true;
    if (value.providers && typeof value.providers === 'object') {
      return Object.values(value.providers).some((v) => hasUsableEpisodes(v));
    }
  }
  return false;
}

export function isFresh(entry, now = Date.now()) {
  if (!entry || typeof entry !== 'object') return false;
  if (typeof entry.expiresAt === 'number') return now < entry.expiresAt;
  if (typeof entry.cachedAt === 'number' && typeof entry.ttlSec === 'number') {
    return now < entry.cachedAt + entry.ttlSec * 1000;
  }
  return false;
}

export function isStaleUsable(entry, now = Date.now()) {
  if (!entry || typeof entry !== 'object') return false;
  if (typeof entry.staleUntil === 'number') return now <= entry.staleUntil;
  if (typeof entry.expiresAt === 'number') return now <= entry.expiresAt + STALE_GRACE_SEC * 1000;
  return false;
}

export async function getAsync(key) {
  const now = Date.now();
  const memEntry = memoryStore.get(key);
  if (memEntry) {
    if (isStaleUsable(memEntry, now)) {
      return {
        ...memEntry,
        isFresh: isFresh(memEntry, now),
        isStale: !isFresh(memEntry, now),
      };
    }
    memoryStore.delete(key);
  }

  const redis = await getRedisClient();
  if (redis) {
    try {
      const raw = await redis.get(key);
      if (raw) {
        const parsed = typeof raw === 'string' ? JSON.parse(raw) : raw;
        if (parsed && isStaleUsable(parsed, now)) {
          memoryStore.set(key, parsed);
          return {
            ...parsed,
            isFresh: isFresh(parsed, now),
            isStale: !isFresh(parsed, now),
          };
        }
      }
    } catch {
      // Ignore transient Redis errors
    }
  }

  return null;
}

export async function setAsync(key, value, ttlSec = DEFAULT_TTL_SEC, opts = {}) {
  const allowEmpty = Boolean(opts?.allowEmpty);
  const usable = hasUsableEpisodes(value);

  // Never overwrite existing valid data with empty or failed results
  if (!usable && !allowEmpty) {
    const existing = await getAsync(key);
    if (existing && hasUsableEpisodes(existing.value ?? existing.data)) {
      return false;
    }
  }

  const safeTtl = Math.max(10, Number(ttlSec) || DEFAULT_TTL_SEC);
  const now = Date.now();
  const entry = {
    value,
    data: value,
    cachedAt: now,
    ttlSec: safeTtl,
    expiresAt: now + safeTtl * 1000,
    staleUntil: now + (safeTtl + STALE_GRACE_SEC) * 1000,
  };

  memoryStore.set(key, entry);

  const redis = await getRedisClient();
  if (redis) {
    try {
      await redis.set(key, JSON.stringify(entry), { ex: safeTtl + STALE_GRACE_SEC });
    } catch {
      // Ignore transient Redis errors
    }
  }

  return true;
}

export async function dedupedRun(dedupKey, fn) {
  if (inFlightRequests.has(dedupKey)) {
    return inFlightRequests.get(dedupKey);
  }
  const promise = Promise.resolve()
    .then(fn)
    .finally(() => {
      if (inFlightRequests.get(dedupKey) === promise) {
        inFlightRequests.delete(dedupKey);
      }
    });
  inFlightRequests.set(dedupKey, promise);
  return promise;
}
export const SHOW_IDENTITY_TTL = 86400;
