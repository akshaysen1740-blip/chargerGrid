// Pretends to be the physical chargers in the field.
//  - RECEIVES commands from RabbitMQ (one queue per station)
//  - REPORTS events back to RabbitMQ (started / stopped / rejected)
//  - STREAMS meter readings to Kafka every tick while charging
//
// Real chargers speak a protocol called OCPP over WebSockets; a gateway service
// translates that into messages like these. We skip that layer to stay focused.
import { randomUUID } from 'node:crypto';
import { config } from '../../shared/config.js';
import { STATIONS } from '../../shared/stations.js';
import {
  connectRabbit,
  publishJson,
  stationQueue,
  EXCHANGES,
} from '../../shared/rabbit.js';
import { createProducer, TOPICS } from '../../shared/kafka.js';
import { createLogger } from '../../shared/logger.js';

const log = createLogger('station');
const { failRate, maxChargeSeconds, tickMs, timeScale } = config.simulator;

const { conn, ch } = await connectRabbit('station-simulator');
const producer = createProducer();
await producer.connect();

// stationId -> { sessionId, seq, energyKwh, startedAt, timer }
const active = new Map();

const emitEvent = (stationId, type, extra) =>
  publishJson(ch, EXCHANGES.events, `${stationId}.${type}`, {
    messageId: randomUUID(),
    type,
    stationId,
    at: new Date().toISOString(),
    ...extra,
  });

async function sendReading(stationId, state, final = false) {
  // key = stationId -> every reading of a station lands on the SAME partition,
  // so Kafka keeps them in order. Different stations spread across partitions.
  await producer.send({
    topic: TOPICS.telemetry,
    messages: [
      {
        key: stationId,
        value: JSON.stringify({
          sessionId: state.sessionId,
          stationId,
          seq: state.seq,
          energyKwh: Number(state.energyKwh.toFixed(4)), // cumulative meter value
          powerKw: final ? 0 : state.powerKw,
          final,
          ts: new Date().toISOString(),
        }),
      },
    ],
  });
}

function startCharging(station, sessionId) {
  const state = { sessionId, seq: 0, energyKwh: 0, powerKw: station.powerKw, startedAt: Date.now() };
  const hoursPerTick = ((tickMs / 1000) * timeScale) / 3600;

  state.timer = setInterval(() => {
    state.seq += 1;
    // real chargers fluctuate a bit
    state.powerKw = Number((station.powerKw * (0.9 + Math.random() * 0.1)).toFixed(2));
    state.energyKwh += state.powerKw * hoursPerTick;

    sendReading(station.id, state).catch((err) => log.error('kafka send failed', err.message));

    if (Date.now() - state.startedAt >= maxChargeSeconds * 1000) {
      finishCharging(station.id, 'battery_full').catch((err) => log.error(err.message));
    }
  }, tickMs);

  active.set(station.id, state);
}

async function finishCharging(stationId, reason) {
  const state = active.get(stationId);
  if (!state) return;
  clearInterval(state.timer);
  active.delete(stationId);

  state.seq += 1;
  await sendReading(stationId, state, true); // final reading -> triggers billing
  await emitEvent(stationId, 'stopped', { sessionId: state.sessionId, reason });
  log.info(`${stationId} stopped (${reason}) after ${state.energyKwh.toFixed(2)} kWh`);
}

async function handleCommand(station, cmd) {
  if (cmd.type === 'announce') {
    log.info(`${station.id} 📢 received broadcast: "${cmd.message}"`);
    return;
  }

  if (cmd.type === 'start') {
    if (active.has(station.id)) {
      await emitEvent(station.id, 'rejected', { sessionId: cmd.sessionId, reason: 'station_busy' });
      return;
    }
    startCharging(station, cmd.sessionId);
    await emitEvent(station.id, 'started', { sessionId: cmd.sessionId });
    log.info(`${station.id} started session ${cmd.sessionId.slice(0, 8)}`);
    return;
  }

  if (cmd.type === 'stop') {
    // Idempotent: stopping a session that isn't running is a no-op.
    if (active.get(station.id)?.sessionId === cmd.sessionId) {
      await finishCharging(station.id, 'user_requested');
    }
    return;
  }

  log.warn(`${station.id} unknown command`, cmd.type);
}

await ch.prefetch(1); // a charger handles one command at a time

for (const station of STATIONS) {
  await ch.consume(stationQueue(station.id), async (msg) => {
    if (!msg) return;
    const cmd = JSON.parse(msg.content.toString());

    // Simulate a flaky network: the station is unreachable and the command is rejected.
    // Rejected (nack, requeue=false) messages are routed to the dead-letter queue.
    if (cmd.type !== 'announce' && Math.random() < failRate) {
      log.warn(`${station.id} 📵 offline, "${cmd.type}" command dead-lettered`);
      ch.nack(msg, false, false);
      return;
    }

    try {
      await handleCommand(station, cmd);
      ch.ack(msg);
    } catch (err) {
      log.error(`${station.id} failed handling ${cmd.type}`, err.message);
      ch.nack(msg, false, false);
    }
  });
}
log.info(`online: ${STATIONS.map((s) => s.id).join(', ')} (fail rate ${failRate * 100}%)`);

const shutdown = async () => {
  for (const [stationId, state] of active) {
    clearInterval(state.timer);
    log.warn(`${stationId} lost power mid-session ${state.sessionId.slice(0, 8)}`);
  }
  await Promise.allSettled([producer.disconnect(), conn.close()]);
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
