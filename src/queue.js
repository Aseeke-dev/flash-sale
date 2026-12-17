const { Queue } = require('bullmq');
const Redis = require('ioredis');

// BullMQ requires maxRetriesPerRequest to be null
const queueConnection = new Redis(process.env.REDIS_URL, {
  maxRetriesPerRequest: null,
  enableReadyCheck: false
});

queueConnection.on('error', () => {});

const receiptQueue = new Queue('receipt-processing', {
  connection: queueConnection,
  defaultJobOptions: {
    attempts: 3,
    backoff: {
      type: 'exponential',
      delay: 200
    },
    removeOnComplete: 1000,
    removeOnFail: 5000
  }
});

let queueCircuitOpenUntil = 0;

async function enqueueReceiptJob(payload, timeoutMs = 150) {
  if (Date.now() < queueCircuitOpenUntil) {
    throw new Error('Receipt queue circuit open');
  }

  let timer;
  try {
    await Promise.race([
      receiptQueue.add('hash-receipt', payload),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error('Receipt queue timeout')), timeoutMs);
      })
    ]);
  } catch (err) {
    queueCircuitOpenUntil = Date.now() + 5000;
    throw err;
  } finally {
    clearTimeout(timer);
  }
}

module.exports = { receiptQueue, queueConnection, enqueueReceiptJob };
