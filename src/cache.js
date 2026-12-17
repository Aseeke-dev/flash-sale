const Redis = require('ioredis');

const redis = new Redis(process.env.REDIS_URL, {
  enableReadyCheck: true,
  maxRetriesPerRequest: 1,
  commandTimeout: 100
});

// Prevent unhandled error events from crashing the Node worker if Redis drops
redis.on('error', () => {});

const ITEM_CACHE_TTL_SECONDS = 30;
const LOCAL_FRESH_MS = 2000;
const LOCAL_STALE_MS = 30000;

// In-process fallback cache per worker when Redis is degraded
const localCache = new Map();

// Circuit breaker state for Redis
let consecutiveFailures = 0;
let circuitOpenUntil = 0;
const FAILURE_THRESHOLD = 3;
const CIRCUIT_COOLDOWN_MS = 5000;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function isCircuitOpen() {
  return Date.now() < circuitOpenUntil;
}

function recordRedisSuccess() {
  consecutiveFailures = 0;
  circuitOpenUntil = 0;
}

function recordRedisFailure() {
  consecutiveFailures += 1;
  if (consecutiveFailures >= FAILURE_THRESHOLD && !isCircuitOpen()) {
    circuitOpenUntil = Date.now() + CIRCUIT_COOLDOWN_MS;
    console.warn(`[Worker ${process.pid}] Redis circuit breaker OPEN for ${CIRCUIT_COOLDOWN_MS}ms`);
  }
}

function getCacheStatus() {
  return {
    circuitOpen: isCircuitOpen(),
    consecutiveFailures,
    localEntries: localCache.size
  };
}

function itemCacheKey(itemId) {
  return `item:${itemId}`;
}

function itemLockKey(itemId) {
  return `lock:item:${itemId}`;
}

function saveLocal(item) {
  if (!item) return;
  const now = Date.now();
  localCache.set(item.id, {
    value: item,
    freshUntil: now + LOCAL_FRESH_MS,
    staleUntil: now + LOCAL_STALE_MS
  });
}

function readLocal(itemId, allowStale) {
  const entry = localCache.get(itemId);
  if (!entry) return null;
  const now = Date.now();
  if (now <= entry.freshUntil) return entry.value;
  if (allowStale && now <= entry.staleUntil) return entry.value;
  return null;
}

async function getItemWithCache(itemId, fetchFromDb, options = {}) {
  const { allowStaleOnly = false } = options;
  const key = itemCacheKey(itemId);

  // 1. Try Redis if the circuit breaker is closed
  if (!isCircuitOpen()) {
    try {
      const cached = await redis.get(key);
      recordRedisSuccess();

      if (cached) {
        const parsed = JSON.parse(cached);
        saveLocal(parsed);
        return { data: parsed, source: 'redis' };
      }

      // During an elevated checkout spike, never hit Postgres on a cache miss
      if (allowStaleOnly) {
        const localStale = readLocal(itemId, true);
        if (localStale) {
          return { data: localStale, source: 'memory-stale-spike' };
        }
        return { data: null, source: 'shed-db-protection', degraded: true };
      }

      // Normal traffic cache miss: acquire stampede lock
      const lockKey = itemLockKey(itemId);
      const acquired = await redis.set(lockKey, '1', 'PX', 500, 'NX');

      if (acquired) {
        try {
          const item = await fetchFromDb(itemId);
          if (item) {
            saveLocal(item);
            await redis.set(key, JSON.stringify(item), 'EX', ITEM_CACHE_TTL_SECONDS);
          }
          return { data: item, source: 'db' };
        } finally {
          await redis.del(lockKey).catch(() => {});
        }
      }

      await sleep(25);
      const retryCached = await redis.get(key);
      if (retryCached) {
        const parsed = JSON.parse(retryCached);
        saveLocal(parsed);
        return { data: parsed, source: 'redis-after-wait' };
      }
    } catch (err) {
      recordRedisFailure();
    }
  }

  // 2. Graceful degradation path when Redis is slow, down, or circuit is open
  const localBackup = readLocal(itemId, true);
  if (localBackup) {
    return { data: localBackup, source: 'memory-fallback' };
  }

  if (allowStaleOnly) {
    return { data: null, source: 'shed-db-protection', degraded: true };
  }

  const fallbackItem = await fetchFromDb(itemId);
  saveLocal(fallbackItem);
  return { data: fallbackItem, source: 'db-redis-bypass' };
}

// Fail-open cache updates so a Redis outage never blocks checkout
async function syncItemCache(item) {
  if (!item) return;
  saveLocal(item);
  if (isCircuitOpen()) return;

  try {
    await redis.set(itemCacheKey(item.id), JSON.stringify(item), 'EX', ITEM_CACHE_TTL_SECONDS);
    recordRedisSuccess();
  } catch (err) {
    recordRedisFailure();
  }
}

async function invalidateItemCache(itemId) {
  localCache.delete(itemId);
  if (isCircuitOpen()) return;

  try {
    await redis.del(itemCacheKey(itemId));
    recordRedisSuccess();
  } catch (err) {
    recordRedisFailure();
  }
}

module.exports = {
  redis,
  getItemWithCache,
  syncItemCache,
  invalidateItemCache,
  getCacheStatus
};
