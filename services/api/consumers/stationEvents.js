// Listens to what stations report back (via RabbitMQ) and moves the session state machine.
// Every UPDATE has a "WHERE status = ..." guard. That makes each handler IDEMPOTENT:
// if RabbitMQ redelivers the same event, the second update simply matches 0 rows.
import { randomUUID } from 'node:crypto';
import { query } from '../../../shared/db.js';
import { findStation } from '../../../shared/stations.js';
import {
  EXCHANGES,
  QUEUES,
  commandRoutingKey,
  publishJson,
} from '../../../shared/rabbit.js';
import { createLogger } from '../../../shared/logger.js';

const log = createLogger('api:events');

async function handleEvent(ch, event) {
  const short = event.sessionId.slice(0, 8);

  if (event.type === 'started') {
    const { rowCount } = await query(
      `UPDATE sessions SET status = 'CHARGING', started_at = $2
       WHERE id = $1 AND status = 'REQUESTED'`,
      [event.sessionId, event.at],
    );
    if (rowCount) return log.info(`session ${short} CHARGING`);

    // The station started, but we had already given up on this session (timeout).
    // Compensating action: tell the station to stop, so nobody charges for free.
    log.warn(`session ${short} started too late; sending compensating stop`);
    const station = findStation(event.stationId);
    await publishJson(ch, EXCHANGES.commands, commandRoutingKey(station.city, station.id, 'stop'), {
      messageId: randomUUID(),
      type: 'stop',
      sessionId: event.sessionId,
      stationId: station.id,
      issuedAt: new Date().toISOString(),
    });
    return;
  }

  if (event.type === 'stopped') {
    const { rowCount } = await query(
      `UPDATE sessions SET status = 'COMPLETED', stopped_at = $2, stop_reason = $3
       WHERE id = $1 AND status IN ('CHARGING', 'STOPPING')`,
      [event.sessionId, event.at, event.reason],
    );
    if (rowCount) log.info(`session ${short} COMPLETED (${event.reason})`);
    return;
  }

  if (event.type === 'rejected') {
    const { rowCount } = await query(
      `UPDATE sessions SET status = 'FAILED', failure_reason = $2
       WHERE id = $1 AND status = 'REQUESTED'`,
      [event.sessionId, event.reason],
    );
    if (rowCount) log.warn(`session ${short} FAILED (${event.reason})`);
    return;
  }

  log.warn('unknown event type', event.type);
}

export async function startStationEventsConsumer(ch) {
  await ch.prefetch(10); // at most 10 un-acked messages in flight to this consumer
  await ch.consume(QUEUES.apiStationEvents, async (msg) => {
    if (!msg) return;
    try {
      await handleEvent(ch, JSON.parse(msg.content.toString()));
      ch.ack(msg); // only now does RabbitMQ delete the message
    } catch (err) {
      log.error('failed to handle station event, dead-lettering it', err.message);
      ch.nack(msg, false, false); // requeue=false -> goes to the dead-letter exchange
    }
  });
  log.info(`consuming "${QUEUES.apiStationEvents}"`);
}
