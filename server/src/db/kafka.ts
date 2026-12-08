import path from 'node:path';
import dotenv from 'dotenv';
import { Kafka, logLevel, type Producer } from 'kafkajs';

dotenv.config({ path: path.resolve(process.cwd(), '../.env') });
dotenv.config();

export const EXTERNAL_ALERTS_TOPIC = 'external.alerts';

export interface ExternalAlertPayload {
  alertId: string;
  lat: number;
  lng: number;
  radiusKm: number;
  hazardType: string;
  rawText: string;
  timestamp: string;
}

function getKafkaBrokers(): string[] {
  const raw = process.env.KAFKA_BROKERS ?? 'localhost:9092';
  return raw
    .split(',')
    .map((broker) => broker.trim())
    .filter(Boolean);
}

const kafka = new Kafka({
  clientId: 'fleet-disruption-server',
  brokers: getKafkaBrokers(),
  logLevel: logLevel.WARN,
});

const producer: Producer = kafka.producer();
let isConnected = false;

async function ensureTopicExists(topic: string): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const existing = await admin.listTopics();
    if (!existing.includes(topic)) {
      await admin.createTopics({
        waitForLeaders: true,
        topics: [{ topic, numPartitions: 3, replicationFactor: 1 }],
      });
      console.log(`[server:kafka] Created Kafka topic "${topic}"`);
    }
  } finally {
    await admin.disconnect();
  }
}

/**
 * Ensure external.alerts exists and connect the shared Kafka producer.
 */
export async function connectKafkaProducer(): Promise<void> {
  if (isConnected) {
    return;
  }
  await ensureTopicExists(EXTERNAL_ALERTS_TOPIC);
  await producer.connect();
  isConnected = true;
}

export async function disconnectKafkaProducer(): Promise<void> {
  if (!isConnected) {
    return;
  }
  await producer.disconnect();
  isConnected = false;
}

/**
 * Publish a simulated or external disruption alert to Kafka external.alerts.
 */
export async function publishExternalAlert(alert: ExternalAlertPayload): Promise<void> {
  if (!isConnected) {
    await connectKafkaProducer();
  }
  await producer.send({
    topic: EXTERNAL_ALERTS_TOPIC,
    messages: [
      {
        key: alert.alertId,
        value: JSON.stringify(alert),
      },
    ],
  });
}
