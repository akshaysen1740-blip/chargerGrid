import express from 'express';
import { randomUUID } from 'node:crypto';
import { createBullBoard } from '@bull-board/api';
import { BullMQAdapter } from '@bull-board/api/bullMQAdapter';
import { ExpressAdapter } from '@bull-board/express';

import { config } from '../../shared/config.js';
import { STATIONS } from '../../shared/stations.js';
import { connectRabbit, publishJson, EXCHANGES } from '../../shared/rabbit.js';
import { getReceiptsQueue, getSessionTimeoutQueue } from '../../shared/queues.js';
import { createLogger } from '../../shared/logger.js';
import { sessionsRouter } from './routes/sessions.js';
import { startStationEventsConsumer } from './consumers/stationEvents.js';

const log = createLogger('api');

const { conn, ch } = await connectRabbit('api');
const timeoutQueue = getSessionTimeoutQueue();
const receiptsQueue = getReceiptsQueue();

const app = express();
app.use(express.json());

// Bull Board: a web UI for BullMQ queues -> http://localhost:3000/admin/queues
const boardAdapter = new ExpressAdapter();
boardAdapter.setBasePath('/admin/queues');
createBullBoard({
  queues: [new BullMQAdapter(receiptsQueue), new BullMQAdapter(timeoutQueue)],
  serverAdapter: boardAdapter,
});
app.use('/admin/queues', boardAdapter.getRouter());

app.get('/health', (_req, res) => res.json({ ok: true }));
app.get('/stations', (_req, res) => res.json(STATIONS));

// RabbitMQ topic-exchange demo: one message, many stations.
// { "city": "pune", "message": "Firmware update tonight" }  -> routing key "pune.all.announce"
// { "message": "..." }                                       -> routing key "all.all.announce"
app.post('/stations/broadcast', async (req, res, next) => {
  try {
    const { city = 'all', message = 'Hello stations' } = req.body ?? {};
    const routingKey = `${city}.all.announce`;
    await publishJson(ch, EXCHANGES.commands, routingKey, {
      messageId: randomUUID(),
      type: 'announce',
      message,
      issuedAt: new Date().toISOString(),
    });
    res.status(202).json({ routingKey, message });
  } catch (err) {
    next(err);
  }
});

app.use('/sessions', sessionsRouter({ ch, timeoutQueue }));

app.use((err, _req, res, _next) => {
  log.error(err);
  res.status(500).json({ error: 'Internal error', detail: err.message });
});

await startStationEventsConsumer(ch);

const server = app.listen(config.apiPort, () => {
  log.info(`listening on http://localhost:${config.apiPort}`);
  log.info(`Bull Board: http://localhost:${config.apiPort}/admin/queues`);
});

const shutdown = async () => {
  server.close();
  await Promise.allSettled([conn.close(), timeoutQueue.close(), receiptsQueue.close()]);
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
