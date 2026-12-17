const crypto = require('node:crypto');
const express = require('express');
const { monitorEventLoopDelay } = require('node:perf_hooks');
const { PrismaClient } = require('@prisma/client');
const {
  redis,
  getItemWithCache,
  syncItemCache,
  invalidateItemCache,
  getCacheStatus
} = require('./cache');
const { enqueueReceiptJob } = require('./queue');

const app = express();
const prisma = new PrismaClient();

const loopMonitor = monitorEventLoopDelay({ resolution: 20 });
loopMonitor.enable();
setInterval(() => loopMonitor.reset(), 2000).unref();

app.use(express.json({ limit: '16kb' }));

const asyncHandler = (fn) => (req, res, next) => {
  Promise.resolve(fn(req, res, next)).catch(next);
};

// Track known item IDs in memory so sold-out checkouts return 409 without an extra DB query
const knownItemIds = new Set();

// Real-time checkout pressure counters per worker
let activeCheckouts = 0;
const MAX_CONCURRENT_CHECKOUTS_PER_WORKER = 30;
const checkoutTimestamps = [];

function recordCheckoutArrival() {
  const now = Date.now();
  checkoutTimestamps.push(now);
  while (checkoutTimestamps.length > 0 && checkoutTimestamps[0] < now - 1000) {
    checkoutTimestamps.shift();
  }
}

function getSystemLoadState() {
  const now = Date.now();
  while (checkoutTimestamps.length > 0 && checkoutTimestamps[0] < now - 1000) {
    checkoutTimestamps.shift();
  }

  const checkoutsPerSec = checkoutTimestamps.length;
  const lagMs = Number((loopMonitor.mean / 1e6).toFixed(2));

  if (activeCheckouts >= 15 || checkoutsPerSec >= 100 || lagMs >= 60) {
    return { mode: 'CRITICAL_SHED', activeCheckouts, checkoutsPerSec, lagMs };
  }

  if (activeCheckouts >= 5 || checkoutsPerSec >= 30 || lagMs >= 25) {
    return { mode: 'ELEVATED_STALE_ONLY', activeCheckouts, checkoutsPerSec, lagMs };
  }

  return { mode: 'NORMAL', activeCheckouts, checkoutsPerSec, lagMs };
}

app.get('/health', asyncHandler(async (req, res) => {
  let redisStatus = 'DEGRADED';
  try {
    redisStatus = await redis.ping();
  } catch (err) {
    redisStatus = 'UNREACHABLE';
  }

  await prisma.$queryRaw`SELECT 1`;
  const load = getSystemLoadState();

  res.json({
    status: 'ok',
    pid: process.pid,
    redis: redisStatus,
    cache: getCacheStatus(),
    load
  });
}));

// Principle 3, 4 & 9: Cached get_item with graceful degradation under checkout spikes
const handleGetItem = asyncHandler(async (req, res) => {
  const rawId = req.params.id ?? req.query.id ?? '1';
  const itemId = Number.parseInt(rawId, 10);

  if (!Number.isInteger(itemId) || itemId <= 0) {
    return res.status(400).json({ error: 'Invalid item id' });
  }

  const load = getSystemLoadState();
  res.setHeader('X-Degraded-Mode', load.mode);

  if (load.mode === 'CRITICAL_SHED') {
    res.setHeader('Retry-After', '1');
    return res.status(503).json({
      error: 'Checkout traffic spike in progress; item browsing temporarily paused',
      mode: load.mode,
      retryAfterSeconds: 1
    });
  }

  const result = await getItemWithCache(
    itemId,
    (id) => prisma.item.findUnique({ where: { id } }),
    { allowStaleOnly: load.mode === 'ELEVATED_STALE_ONLY' }
  );

  if (result.degraded && !result.data) {
    res.setHeader('Retry-After', '1');
    return res.status(503).json({
      error: 'Cache busy during checkout spike; please retry shortly',
      mode: load.mode,
      retryAfterSeconds: 1
    });
  }

  if (!result.data) {
    return res.status(404).json({ error: 'Item not found' });
  }

  knownItemIds.add(itemId);
  res.setHeader('X-Cache-Source', result.source);
  res.json({
    item: result.data,
    cacheSource: result.source,
    degradedMode: load.mode
  });
});

app.get('/get_item', handleGetItem);
app.get('/get_item/:id', handleGetItem);

// Principle 4, 5 & 8: Single-statement atomic CTE checkout + non-blocking post-commit tasks
app.post('/checkout', asyncHandler(async (req, res) => {
  // Fast admission control: never queue more requests than our DB pool can serve quickly
  if (activeCheckouts >= MAX_CONCURRENT_CHECKOUTS_PER_WORKER) {
    res.setHeader('Retry-After', '1');
    return res.status(503).json({
      error: 'Checkout queue at capacity; please retry shortly',
      retryAfterSeconds: 1
    });
  }

  activeCheckouts += 1;
  recordCheckoutArrival();

  try {
    const itemId = Number.parseInt(req.body?.itemId ?? '1', 10);
    const quantity = Number.parseInt(req.body?.quantity ?? '1', 10);

    if (!Number.isInteger(itemId) || itemId <= 0 || !Number.isInteger(quantity) || quantity <= 0) {
      return res.status(400).json({ error: 'Invalid itemId or quantity' });
    }

    const orderId = crypto.randomUUID();

    // Single SQL round-trip: atomically deducts stock AND creates the order inside PostgreSQL
    const rows = await prisma.$queryRaw`
      WITH updated AS (
        UPDATE "Item"
        SET "stock" = "stock" - ${quantity}, "updatedAt" = NOW()
        WHERE "id" = ${itemId} AND "stock" >= ${quantity}
        RETURNING "id", "priceCents", "stock"
      ),
      inserted AS (
        INSERT INTO "Order" ("id", "itemId", "quantity", "status", "createdAt")
        SELECT ${orderId}, "id", ${quantity}, 'PENDING', NOW()
        FROM updated
        RETURNING "id", "itemId", "quantity", "status", "createdAt"
      )
      SELECT
        i."id" AS "orderId",
        i."status",
        i."createdAt",
        u."priceCents",
        u."stock" AS "remainingStock"
      FROM inserted i
      JOIN updated u ON u."id" = i."itemId";
    `;

    if (rows.length === 0) {
      if (!knownItemIds.has(itemId)) {
        const existingItem = await prisma.item.findUnique({
          where: { id: itemId },
          select: { id: true }
        });
        if (!existingItem) {
          return res.status(404).json({ error: 'Item not found' });
        }
        knownItemIds.add(itemId);
      }
      return res.status(409).json({ error: 'Sold out' });
    }

    knownItemIds.add(itemId);
    const committed = rows[0];

    // Fire-and-forget post-commit cache invalidation & BullMQ receipt job
    invalidateItemCache(itemId).catch(() => {});
    enqueueReceiptJob({
      orderId: committed.orderId,
      itemId,
      quantity,
      priceCents: committed.priceCents,
      purchasedAt: new Date(committed.createdAt).toISOString()
    }).catch((queueErr) => {
      console.error(`[Worker ${process.pid}] Receipt queue degraded (will reconcile):`, queueErr.message);
    });

    res.status(202).json({
      message: 'Order reserved; receipt processing in background',
      orderId: committed.orderId,
      status: committed.status,
      remainingStock: committed.remainingStock
    });
  } finally {
    activeCheckouts -= 1;
  }
}));

app.get('/orders/:id', asyncHandler(async (req, res) => {
  const order = await prisma.order.findUnique({
    where: { id: req.params.id }
  });

  if (!order) {
    return res.status(404).json({ error: 'Order not found' });
  }

  res.json({ order });
}));

app.patch('/items/:id/stock', asyncHandler(async (req, res) => {
  const itemId = Number.parseInt(req.params.id, 10);
  const stock = Number.parseInt(req.body.stock, 10);

  if (!Number.isInteger(itemId) || itemId <= 0 || !Number.isInteger(stock) || stock < 0) {
    return res.status(400).json({ error: 'Invalid item id or stock value' });
  }

  const updatedItem = await prisma.item.update({
    where: { id: itemId },
    data: { stock }
  });

  knownItemIds.add(itemId);
  await syncItemCache(updatedItem);

  res.json({ item: updatedItem, synced: true });
}));

app.use((err, req, res, next) => {
  if (err.code === 'P2025') {
    return res.status(404).json({ error: 'Item not found' });
  }
  console.error(`[Worker ${process.pid}] Error:`, err.message);
  res.status(500).json({ error: 'Internal server error' });
});

module.exports = { app, prisma, redis, loopMonitor, asyncHandler };
