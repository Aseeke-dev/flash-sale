const crypto = require('node:crypto');
const { promisify } = require('node:util');
const { Worker } = require('bullmq');
const { PrismaClient } = require('@prisma/client');
const { queueConnection } = require('./queue');

const pbkdf2Async = promisify(crypto.pbkdf2);
const prisma = new PrismaClient();
const RECEIPT_SECRET = process.env.RECEIPT_SECRET || 'flash-sale-signing-salt-2026';

async function generateReceiptHash(payload) {
  const canonical = `${payload.orderId}|${payload.itemId}|${payload.quantity}|${payload.priceCents}|${payload.purchasedAt}`;
  // CPU-intensive cryptographic hashing executed on libuv's background threadpool
  const derivedKey = await pbkdf2Async(canonical, RECEIPT_SECRET, 10000, 32, 'sha256');
  return derivedKey.toString('hex');
}

const worker = new Worker(
  'receipt-processing',
  async (job) => {
    const receiptHash = await generateReceiptHash(job.data);

    await prisma.order.update({
      where: { id: job.data.orderId },
      data: {
        status: 'CONFIRMED',
        receiptHash
      }
    });

    return { orderId: job.data.orderId, status: 'CONFIRMED' };
  },
  {
    connection: queueConnection,
    concurrency: 2
  }
);

worker.on('ready', () => {
  console.log(`[Receipt Worker ${process.pid}] Listening for receipt jobs (concurrency=10)...`);
});

worker.on('failed', (job, err) => {
  console.error(`[Receipt Worker ${process.pid}] Job ${job?.id} failed:`, err.message);
});

// Reconcile any orders left PENDING while Redis was paused/unavailable
async function reconcilePendingOrders() {
  try {
    const cutoff = new Date(Date.now() - 5000);
    const pendingOrders = await prisma.order.findMany({
      where: {
        status: 'PENDING',
        createdAt: { lt: cutoff }
      },
      include: { item: true },
      take: 50
    });

    for (const order of pendingOrders) {
      const receiptHash = await generateReceiptHash({
        orderId: order.id,
        itemId: order.itemId,
        quantity: order.quantity,
        priceCents: order.item.priceCents,
        purchasedAt: order.createdAt.toISOString()
      });

      await prisma.order.update({
        where: { id: order.id },
        data: { status: 'CONFIRMED', receiptHash }
      });
    }

    if (pendingOrders.length > 0) {
      console.log(`[Receipt Worker ${process.pid}] Reconciled ${pendingOrders.length} degraded orders`);
    }
  } catch (err) {
    // Ignore transient errors while Redis/DB recovers
  }
}

setInterval(reconcilePendingOrders, 10000).unref();

async function shutdown() {
  console.log(`[Receipt Worker ${process.pid}] Shutting down gracefully...`);
  await worker.close();
  await prisma.$disconnect();
  process.exit(0);
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
