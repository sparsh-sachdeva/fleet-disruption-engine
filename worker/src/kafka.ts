import { Kafka, logLevel } from 'kafkajs';

export const KAFKA_TOPICS = {
  TELEMETRY: 'fleet.telemetry',
  EXTERNAL_ALERTS: 'external.alerts',
  AI_TRIAGE: 'ai.triage',
} as const;

export interface ExternalAlertEvent {
  alertId: string;
  lat: number;
  lng: number;
  radiusKm: number;
  hazardType: string;
  rawText: string;
  timestamp: string;
}

export interface AiTriageEvent {
  triageId: string;
  alertId: string;
  vehicleId: string;
  vehicleCode: string | null;
  distanceKm: number;
  alert: {
    lat: number;
    lng: number;
    radiusKm: number;
    hazardType: string;
    rawText: string;
    timestamp: string;
  };
  vehicleTelemetry: {
    speedKmph: number | null;
    heading: number | null;
    updatedAt: string | null;
  };
  detectedAt: string;
}

export function getKafkaBrokers(): string[] {
  const raw = process.env.KAFKA_BROKERS ?? 'localhost:9092';
  return raw
    .split(',')
    .map((broker) => broker.trim())
    .filter(Boolean);
}

export function createKafkaClient(clientId: string): Kafka {
  return new Kafka({
    clientId,
    brokers: getKafkaBrokers(),
    logLevel: logLevel.WARN,
  });
}

/**
 * Ensure all requested Kafka topics exist before consumers subscribe or producers send.
 */
export async function ensureTopicsExist(
  kafka: Kafka,
  topics: string[],
  label: string,
): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const existing = await admin.listTopics();
    const missing = topics.filter((topic) => !existing.includes(topic));
    if (missing.length > 0) {
      await admin.createTopics({
        waitForLeaders: true,
        topics: missing.map((topic) => ({
          topic,
          numPartitions: 3,
          replicationFactor: 1,
        })),
      });
      console.log(`[${label}] Created Kafka topic(s): ${missing.join(', ')}`);
    }
  } finally {
    await admin.disconnect();
  }
}
