// Consumer group "analytics": reads the SAME telemetry as metering, independently,
// and keeps live network stats in memory.
//
// REPLAY=true starts a brand-new consumer group that reads the topic from offset 0,
// i.e. it rebuilds all stats from history. RabbitMQ can't do this: once a message
// is acked there, it's gone. In Kafka, the log stays (until retention expires).
import { kafka, TOPICS } from '../../shared/kafka.js';
import { createLogger } from '../../shared/logger.js';

const log = createLogger('analytics');
const replay = process.env.REPLAY === 'true';

// fromBeginning only matters for a group with NO committed offsets yet,
// which is why replay needs a fresh group id.
const groupId = replay ? `analytics-replay-${Date.now()}` : 'analytics';

const stats = {
  readings: 0,
  byPartition: {},
  byStation: {}, // stationId -> { kwh, sessions }
  lastEnergyBySession: new Map(),
  activeSessions: new Set(),
};
let dirty = false;

const consumer = kafka.consumer({ groupId });
await consumer.connect();
await consumer.subscribe({ topic: TOPICS.telemetry, fromBeginning: true });

await consumer.run({
  eachMessage: async ({ partition, message }) => {
    const r = JSON.parse(message.value.toString());
    stats.readings += 1;
    stats.byPartition[partition] = (stats.byPartition[partition] ?? 0) + 1;

    const station = (stats.byStation[r.stationId] ??= { kwh: 0, sessions: 0 });
    const previous = stats.lastEnergyBySession.get(r.sessionId);
    if (previous === undefined) station.sessions += 1;
    // readings are cumulative; add only the delta since the last one we saw
    station.kwh += Math.max(0, r.energyKwh - (previous ?? 0));
    stats.lastEnergyBySession.set(r.sessionId, r.energyKwh);

    if (r.final) stats.activeSessions.delete(r.sessionId);
    else stats.activeSessions.add(r.sessionId);
    dirty = true;
  },
});

log.info(`consuming "${TOPICS.telemetry}" as group "${groupId}"${replay ? ' (REPLAY from offset 0)' : ''}`);

setInterval(() => {
  if (!dirty) return;
  dirty = false;
  log.info(
    `readings=${stats.readings} charging-now=${stats.activeSessions.size} ` +
      `per-partition=${JSON.stringify(stats.byPartition)}`,
  );
  console.table(
    Object.fromEntries(
      Object.entries(stats.byStation).map(([id, s]) => [id, { kWh: Number(s.kwh.toFixed(2)), sessions: s.sessions }]),
    ),
  );
}, 5000);

const shutdown = async () => {
  await consumer.disconnect().catch(() => {});
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
