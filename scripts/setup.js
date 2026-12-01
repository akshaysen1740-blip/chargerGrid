// One-time setup: database tables, seed stations, Kafka topic.
// Safe to run again; everything is "create if not exists".
import { pool, query } from '../shared/db.js';
import { kafka, TOPICS } from '../shared/kafka.js';
import { STATIONS } from '../shared/stations.js';

const schema = `
CREATE TABLE IF NOT EXISTS stations (
  id            TEXT PRIMARY KEY,
  city          TEXT NOT NULL,
  power_kw      NUMERIC NOT NULL,
  rate_per_kwh  NUMERIC NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
  id                UUID PRIMARY KEY,
  station_id        TEXT NOT NULL REFERENCES stations(id),
  user_email        TEXT NOT NULL,
  -- REQUESTED -> CHARGING -> STOPPING -> COMPLETED   (or FAILED)
  status            TEXT NOT NULL,
  energy_kwh        NUMERIC NOT NULL DEFAULT 0,
  last_reading_seq  INT NOT NULL DEFAULT 0,
  stop_reason       TEXT,
  failure_reason    TEXT,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at        TIMESTAMPTZ,
  stopped_at        TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS sessions_station_status_idx ON sessions (station_id, status);

CREATE TABLE IF NOT EXISTS receipts (
  session_id  UUID PRIMARY KEY REFERENCES sessions(id),
  energy_kwh  NUMERIC NOT NULL,
  amount      NUMERIC NOT NULL,
  currency    TEXT NOT NULL DEFAULT 'INR',
  emailed_at  TIMESTAMPTZ,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
`;

async function setupDatabase() {
  await query(schema);
  for (const s of STATIONS) {
    await query(
      `INSERT INTO stations (id, city, power_kw, rate_per_kwh) VALUES ($1, $2, $3, $4)
       ON CONFLICT (id) DO UPDATE SET city = $2, power_kw = $3, rate_per_kwh = $4`,
      [s.id, s.city, s.powerKw, s.ratePerKwh],
    );
  }
  console.log(`✔ Postgres: tables ready, ${STATIONS.length} stations seeded`);
}

async function setupKafka() {
  const admin = kafka.admin();
  await admin.connect();
  const created = await admin.createTopics({
    topics: [{ topic: TOPICS.telemetry, numPartitions: 3, replicationFactor: 1 }],
  });
  console.log(
    created
      ? `✔ Kafka: topic "${TOPICS.telemetry}" created with 3 partitions`
      : `✔ Kafka: topic "${TOPICS.telemetry}" already exists`,
  );
  await admin.disconnect();
}

try {
  await setupDatabase();
  await setupKafka();
  console.log('✔ RabbitMQ: exchanges & queues are declared by each service on startup');
  console.log('\nAll set. Now run: npm run dev');
} catch (err) {
  console.error('Setup failed. Is `docker compose up -d` running and healthy?\n', err.message);
  process.exitCode = 1;
} finally {
  await pool.end();
}
