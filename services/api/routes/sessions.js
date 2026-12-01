import { randomUUID } from 'node:crypto';
import { Router } from 'express';
import { query } from '../../../shared/db.js';
import { config } from '../../../shared/config.js';
import { findStation } from '../../../shared/stations.js';
import { EXCHANGES, commandRoutingKey, publishJson } from '../../../shared/rabbit.js';
import { createLogger } from '../../../shared/logger.js';

const log = createLogger('api');
const ACTIVE = ['REQUESTED', 'CHARGING', 'STOPPING'];

export function sessionsRouter({ ch, timeoutQueue }) {
  const router = Router();

  // ── Start charging ─────────────────────────────────────────────────────────
  // Note the 202 Accepted: we have NOT started charging yet. We only recorded the
  // request and sent a command. The station confirms later, asynchronously.
  router.post('/', async (req, res, next) => {
    try {
      const { stationId, userEmail } = req.body ?? {};
      const station = findStation(stationId);
      if (!station || !userEmail) {
        return res.status(400).json({ error: 'Valid stationId and userEmail are required' });
      }

      const busy = await query(
        'SELECT id FROM sessions WHERE station_id = $1 AND status = ANY($2) LIMIT 1',
        [stationId, ACTIVE],
      );
      if (busy.rowCount) {
        return res.status(409).json({ error: 'Station is busy', sessionId: busy.rows[0].id });
      }

      const sessionId = randomUUID();
      const { rows } = await query(
        `INSERT INTO sessions (id, station_id, user_email, status)
         VALUES ($1, $2, $3, 'REQUESTED') RETURNING *`,
        [sessionId, stationId, userEmail],
      );

      // ⚠️ DUAL-WRITE PROBLEM (on purpose, fixed in ROADMAP Phase 2 with the Outbox pattern):
      // if the process crashes right here, the DB row exists but the command was never sent.
      // RabbitMQ: send a COMMAND to exactly one station.
      await publishJson(ch, EXCHANGES.commands, commandRoutingKey(station.city, station.id, 'start'), {
        messageId: randomUUID(),
        type: 'start',
        sessionId,
        stationId,
        issuedAt: new Date().toISOString(),
      });

      // BullMQ: a DELAYED job. If the station hasn't confirmed by then, fail the session.
      await timeoutQueue.add(
        'start-timeout',
        { sessionId },
        { delay: config.startTimeoutMs, jobId: `timeout-${sessionId}` },
      );

      log.info(`session ${sessionId.slice(0, 8)} REQUESTED on ${stationId}`);
      res.status(202).json({
        session: rows[0],
        message: `Start command sent to ${stationId}. Poll GET /sessions/${sessionId} for status.`,
      });
    } catch (err) {
      next(err);
    }
  });

  // ── Stop charging ──────────────────────────────────────────────────────────
  router.post('/:id/stop', async (req, res, next) => {
    try {
      const { rows } = await query(
        `UPDATE sessions SET status = 'STOPPING'
         WHERE id = $1 AND status = 'CHARGING' RETURNING *`,
        [req.params.id],
      );
      if (!rows.length) {
        return res.status(409).json({ error: 'Session not found or not currently charging' });
      }
      const session = rows[0];
      const station = findStation(session.station_id);

      await publishJson(ch, EXCHANGES.commands, commandRoutingKey(station.city, station.id, 'stop'), {
        messageId: randomUUID(),
        type: 'stop',
        sessionId: session.id,
        stationId: station.id,
        issuedAt: new Date().toISOString(),
      });

      log.info(`session ${session.id.slice(0, 8)} STOPPING`);
      res.status(202).json({ session, message: 'Stop command sent.' });
    } catch (err) {
      next(err);
    }
  });

  router.get('/', async (_req, res, next) => {
    try {
      const { rows } = await query(
        `SELECT s.*, r.amount, r.currency, r.emailed_at
         FROM sessions s LEFT JOIN receipts r ON r.session_id = s.id
         ORDER BY s.created_at DESC LIMIT 20`,
      );
      res.json(rows);
    } catch (err) {
      next(err);
    }
  });

  router.get('/:id', async (req, res, next) => {
    try {
      const { rows } = await query(
        `SELECT s.*, r.amount, r.currency, r.emailed_at
         FROM sessions s LEFT JOIN receipts r ON r.session_id = s.id
         WHERE s.id = $1`,
        [req.params.id],
      );
      if (!rows.length) return res.status(404).json({ error: 'Not found' });
      res.json(rows[0]);
    } catch (err) {
      next(err);
    }
  });

  return router;
}
