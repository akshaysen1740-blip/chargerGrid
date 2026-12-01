// BullMQ workers: the "must eventually get done" jobs of our own backend.
import { mkdir, writeFile } from 'node:fs/promises';
import { Worker, UnrecoverableError } from 'bullmq';
import { query, pool } from '../../shared/db.js';
import { config } from '../../shared/config.js';
import { JOB_QUEUES, redisConnection } from '../../shared/queues.js';
import { createLogger } from '../../shared/logger.js';

const log = createLogger('worker');
const EMAIL_DIR = new URL('../../emails/', import.meta.url);
await mkdir(EMAIL_DIR, { recursive: true });

// ── Job 1: receipt + email ────────────────────────────────────────────────────
// Two steps, and the second one is flaky. A retry re-runs the WHOLE function,
// so step 1 must be safe to repeat (ON CONFLICT DO NOTHING) — that's idempotency.
const receiptsWorker = new Worker(
  JOB_QUEUES.receipts,
  async (job) => {
    const { sessionId } = job.data;
    const { rows } = await query(
      `SELECT s.id, s.status, s.user_email, s.station_id, s.energy_kwh, st.rate_per_kwh
       FROM sessions s JOIN stations st ON st.id = s.station_id WHERE s.id = $1`,
      [sessionId],
    );
    // Retrying won't make a missing session appear: fail immediately, no more attempts.
    if (!rows.length) throw new UnrecoverableError(`session ${sessionId} not found`);

    const s = rows[0];
    // e.g. a session that timed out and was force-stopped by the compensating command.
    // (In the payments phase this is where you'd VOID the card pre-authorization.)
    if (s.status === 'FAILED' || s.energy_kwh === 0) {
      return { skipped: `nothing to bill (status ${s.status}, ${s.energy_kwh} kWh)` };
    }
    const amount = Math.round(s.energy_kwh * s.rate_per_kwh * 100) / 100;

    // Step 1: persist the receipt (idempotent)
    await query(
      `INSERT INTO receipts (session_id, energy_kwh, amount) VALUES ($1, $2, $3)
       ON CONFLICT (session_id) DO NOTHING`,
      [s.id, s.energy_kwh, amount],
    );
    await job.updateProgress(50);

    // Step 2: "send" the email (flaky on purpose)
    if (Math.random() < config.worker.emailFailRate) {
      throw new Error('SMTP timeout (simulated)');
    }
    const body =
      `To: ${s.user_email}\nSubject: Your ChargeGrid receipt\n\n` +
      `Station: ${s.station_id}\nEnergy: ${s.energy_kwh.toFixed(2)} kWh\n` +
      `Rate: ₹${s.rate_per_kwh}/kWh\nTotal: ₹${amount.toFixed(2)}\n`;
    await writeFile(new URL(`${s.id}.txt`, EMAIL_DIR), body);
    await query('UPDATE receipts SET emailed_at = now() WHERE session_id = $1', [s.id]);

    return { amount };
  },
  { connection: redisConnection, concurrency: 5 },
);

receiptsWorker.on('completed', (job, result) => {
  const id = job.data.sessionId.slice(0, 8);
  if (result.skipped) return log.info(`receipt for ${id} skipped: ${result.skipped}`);
  log.info(`receipt for ${id} done: ₹${result.amount} (attempt ${job.attemptsMade})`);
});
receiptsWorker.on('failed', (job, err) =>
  log.warn(
    `receipt for ${job?.data.sessionId.slice(0, 8)} failed attempt ${job?.attemptsMade}/${job?.opts.attempts}: ${err.message}`,
  ),
);

// ── Job 2: delayed start-timeout ──────────────────────────────────────────────
const timeoutWorker = new Worker(
  JOB_QUEUES.sessionTimeouts,
  async (job) => {
    const { rowCount } = await query(
      `UPDATE sessions SET status = 'FAILED',
         failure_reason = 'Station did not confirm start in time'
       WHERE id = $1 AND status = 'REQUESTED'`,
      [job.data.sessionId],
    );
    return { timedOut: rowCount > 0 };
  },
  { connection: redisConnection },
);

timeoutWorker.on('completed', (job, result) => {
  if (result.timedOut) log.warn(`session ${job.data.sessionId.slice(0, 8)} FAILED: start timeout`);
});

log.info(`processing "${JOB_QUEUES.receipts}" and "${JOB_QUEUES.sessionTimeouts}"`);

const shutdown = async () => {
  // close() waits for in-progress jobs to finish (graceful shutdown)
  await Promise.allSettled([receiptsWorker.close(), timeoutWorker.close(), pool.end()]);
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
