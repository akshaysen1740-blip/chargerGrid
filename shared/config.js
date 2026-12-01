// Central config. Every value can be overridden with an env var (see .env.example).
import 'dotenv/config';

const num = (value, fallback) => (value === undefined || value === '' ? fallback : Number(value));

export const config = {
  apiPort: num(process.env.API_PORT, 3000),

  databaseUrl:
    process.env.DATABASE_URL ?? 'postgres://chargegrid:chargegrid@localhost:5432/chargegrid',

  redis: {
    host: process.env.REDIS_HOST ?? 'localhost',
    port: num(process.env.REDIS_PORT, 6379),
    // BullMQ workers block on Redis; ioredis must not give up after N retries.
    maxRetriesPerRequest: null,
  },

  rabbitUrl: process.env.RABBITMQ_URL ?? 'amqp://chargegrid:chargegrid@localhost:5672',

  kafkaBrokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),

  // How long the API waits for a station to confirm "started" before failing the session.
  startTimeoutMs: num(process.env.START_TIMEOUT_MS, 15000),

  simulator: {
    // Chance that a station is "offline" and rejects a command into the dead-letter queue.
    failRate: num(process.env.STATION_FAIL_RATE, 0.1),
    // Real seconds before a car is "full" and the station stops on its own.
    maxChargeSeconds: num(process.env.MAX_CHARGE_SECONDS, 30),
    tickMs: num(process.env.TELEMETRY_TICK_MS, 1000),
    // 1 real second = 60 simulated seconds, so a 30s demo = 30 min of charging.
    timeScale: num(process.env.SIM_TIME_SCALE, 60),
  },

  worker: {
    // Chance that "sending the email" fails, so you can watch BullMQ retries.
    emailFailRate: num(process.env.EMAIL_FAIL_RATE, 0.3),
  },
};
