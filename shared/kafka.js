// ─────────────────────────────────────────────────────────────────────────────
// Kafka: the high-volume TELEMETRY STREAM (meter readings every second).
//
//   simulator ──▶ topic charger.telemetry (3 partitions, key = stationId)
//                    ├──▶ consumer group "metering"   (billing-grade kWh)
//                    └──▶ consumer group "analytics"  (live network stats)
//
// Both groups read the SAME messages independently. Messages are not deleted
// after being read; each group just tracks its own offset.
// ─────────────────────────────────────────────────────────────────────────────
import { Kafka, Partitioners, logLevel } from 'kafkajs';
import { config } from './config.js';

export const TOPICS = {
  telemetry: 'charger.telemetry',
};

export const kafka = new Kafka({
  clientId: 'chargegrid',
  brokers: config.kafkaBrokers,
  logLevel: logLevel.WARN,
});

export const createProducer = () =>
  kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });
