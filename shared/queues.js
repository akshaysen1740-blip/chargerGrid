// ─────────────────────────────────────────────────────────────────────────────
// BullMQ (on Redis): BACKGROUND JOBS that our own backend must finish eventually.
//   - receipts:          build the receipt + email it (flaky → retries with backoff)
//   - session-timeouts:  delayed job that fails a session if the station never answers
// ─────────────────────────────────────────────────────────────────────────────
import { Queue } from 'bullmq';
import { config } from './config.js';

export const JOB_QUEUES = {
  receipts: 'receipts',
  sessionTimeouts: 'session-timeouts',
};

export const redisConnection = config.redis;

let receiptsQueue;
let sessionTimeoutQueue;

export function getReceiptsQueue() {
  receiptsQueue ??= new Queue(JOB_QUEUES.receipts, {
    connection: redisConnection,
    defaultJobOptions: {
      attempts: 5,
      backoff: { type: 'exponential', delay: 2000 }, // 2s, 4s, 8s, 16s
      removeOnComplete: 1000,
      removeOnFail: 5000,
    },
  });
  return receiptsQueue;
}

export function getSessionTimeoutQueue() {
  sessionTimeoutQueue ??= new Queue(JOB_QUEUES.sessionTimeouts, {
    connection: redisConnection,
    defaultJobOptions: { attempts: 3, removeOnComplete: 1000, removeOnFail: 5000 },
  });
  return sessionTimeoutQueue;
}
