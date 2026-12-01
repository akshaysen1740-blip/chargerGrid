// Consumer group "metering": turns the raw telemetry stream into billable energy.
// When it sees the FINAL reading of a session it hands off to BullMQ for the receipt.
//
// Kafka -> BullMQ hand-off: Kafka tells us WHAT HAPPENED (a stream of facts);
// BullMQ is where we put WORK WE MUST DO (with retries) because of those facts.
import { kafka, TOPICS } from '../../shared/kafka.js';
import { query, pool } from '../../shared/db.js';
import { getReceiptsQueue } from '../../shared/queues.js';
import { createLogger } from '../../shared/logger.js';

const log = createLogger('metering');
const receiptsQueue = getReceiptsQueue();

const consumer = kafka.consumer({ groupId: 'metering' });
await consumer.connect();
await consumer.subscribe({ topic: TOPICS.telemetry, fromBeginning: true });

await consumer.run({
  // kafkajs commits the offset after eachMessage resolves (at-least-once delivery).
  eachMessage: async ({ partition, message }) => {
    const reading = JSON.parse(message.value.toString());

    // The meter value is CUMULATIVE and we only accept a higher seq than we've seen.
    // A duplicate or replayed message therefore changes nothing: idempotent by design.
    const { rowCount } = await query(
      `UPDATE sessions SET energy_kwh = $2, last_reading_seq = $3
       WHERE id = $1 AND last_reading_seq < $3`,
      [reading.sessionId, reading.energyKwh, reading.seq],
    );

    if (rowCount && reading.seq % 5 === 0) {
      log.info(
        `p${partition} ${reading.stationId} session ${reading.sessionId.slice(0, 8)} ` +
          `= ${reading.energyKwh.toFixed(2)} kWh (offset ${message.offset})`,
      );
    }

    if (reading.final) {
      // jobId makes the enqueue idempotent: the same session can't get two receipt jobs.
      await receiptsQueue.add('generate-receipt', { sessionId: reading.sessionId }, {
        jobId: `receipt-${reading.sessionId}`,
      });
      log.info(`session ${reading.sessionId.slice(0, 8)} final reading -> receipt job queued`);
    }
  },
});

log.info(`consuming "${TOPICS.telemetry}" as group "metering"`);

const shutdown = async () => {
  await Promise.allSettled([consumer.disconnect(), receiptsQueue.close(), pool.end()]);
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
