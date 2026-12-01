// ─────────────────────────────────────────────────────────────────────────────
// RabbitMQ: COMMANDS to specific stations + EVENTS back from them.
//
//   API ──publish "pune.PUN-01.start"──▶ [station.commands]  (topic exchange)
//                                             │  routing by binding patterns
//                                             ▼
//                                   queue station.PUN-01.commands ──▶ simulator
//                                             │ nack / reject
//                                             ▼
//                                   [station.dlx] ──▶ queue station.commands.dead
//
//   simulator ──publish "PUN-01.started"──▶ [station.events] ──▶ queue api.station-events ──▶ API
// ─────────────────────────────────────────────────────────────────────────────
import amqp from 'amqplib';
import { config } from './config.js';
import { STATIONS } from './stations.js';

export const EXCHANGES = {
  commands: 'station.commands', // topic: <city>.<stationId|all>.<action>
  events: 'station.events', // topic: <stationId>.<eventType>
  deadLetter: 'station.dlx', // fanout: anything rejected ends up here
};

export const QUEUES = {
  deadLetters: 'station.commands.dead',
  apiStationEvents: 'api.station-events',
};

export const stationQueue = (stationId) => `station.${stationId}.commands`;
export const commandRoutingKey = (city, stationId, action) => `${city}.${stationId}.${action}`;

const deadLetterArgs = { 'x-dead-letter-exchange': EXCHANGES.deadLetter };

// Every service declares the topology it relies on. assert* is idempotent:
// it creates the thing if missing and does nothing if it already exists.
export async function assertTopology(ch) {
  await ch.assertExchange(EXCHANGES.commands, 'topic', { durable: true });
  await ch.assertExchange(EXCHANGES.events, 'topic', { durable: true });
  await ch.assertExchange(EXCHANGES.deadLetter, 'fanout', { durable: true });

  await ch.assertQueue(QUEUES.deadLetters, { durable: true });
  await ch.bindQueue(QUEUES.deadLetters, EXCHANGES.deadLetter, '');

  for (const station of STATIONS) {
    const queue = stationQueue(station.id);
    await ch.assertQueue(queue, { durable: true, arguments: deadLetterArgs });
    // 1) commands addressed to this exact station
    await ch.bindQueue(queue, EXCHANGES.commands, `${station.city}.${station.id}.*`);
    // 2) broadcasts to every station in this city   e.g. "pune.all.announce"
    await ch.bindQueue(queue, EXCHANGES.commands, `${station.city}.all.*`);
    // 3) broadcasts to the whole network            e.g. "all.all.announce"
    await ch.bindQueue(queue, EXCHANGES.commands, 'all.all.*');
  }

  await ch.assertQueue(QUEUES.apiStationEvents, { durable: true, arguments: deadLetterArgs });
  await ch.bindQueue(QUEUES.apiStationEvents, EXCHANGES.events, '#');
}

export async function connectRabbit(connectionName) {
  const conn = await amqp.connect(config.rabbitUrl, {
    clientProperties: { connection_name: connectionName }, // shows up in the management UI
  });
  // A *confirm* channel: the broker acknowledges every publish, so we know it was stored.
  const ch = await conn.createConfirmChannel();
  await assertTopology(ch);
  return { conn, ch };
}

export function publishJson(ch, exchange, routingKey, payload) {
  return new Promise((resolve, reject) => {
    ch.publish(
      exchange,
      routingKey,
      Buffer.from(JSON.stringify(payload)),
      {
        persistent: true, // survive a broker restart (queue must be durable too)
        contentType: 'application/json',
        messageId: payload.messageId,
        timestamp: Date.now(),
      },
      (err) => (err ? reject(err) : resolve()),
    );
  });
}
