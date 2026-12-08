import path from 'node:path';
import { fileURLToPath } from 'node:url';
import dotenv from 'dotenv';
import { Kafka, logLevel } from 'kafkajs';
import type { TelemetryMessage } from './producers/telemetry.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

dotenv.config({ path: path.resolve(__dirname, '../../.env') });
dotenv.config();

const TELEMETRY_TOPIC = 'fleet.telemetry';

function getKafkaBrokers(): string[] {
  const raw = process.env.KAFKA_BROKERS ?? 'localhost:9092';
  return raw
    .split(',')
    .map((broker) => broker.trim())
    .filter(Boolean);
}

async function main(): Promise<void> {
  const brokers = getKafkaBrokers();
  const kafka = new Kafka({
    clientId: 'fleet-telemetry-verifier',
    brokers,
    logLevel: logLevel.WARN,
  });

  const consumer = kafka.consumer({
    groupId: `fleet-telemetry-verifier-${process.pid}`,
  });

  await consumer.connect();
  await consumer.subscribe({ topic: TELEMETRY_TOPIC, fromBeginning: false });

  console.log(
    `[verify-telemetry] Listening on "${TELEMETRY_TOPIC}" (${brokers.join(', ')}). Press Ctrl+C to stop.`,
  );

  let isShuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (isShuttingDown) {
      return;
    }
    isShuttingDown = true;
    console.log(`\n[verify-telemetry] Received ${signal}. Disconnecting consumer...`);
    await consumer.disconnect().catch((err) => console.error('[verify-telemetry] Disconnect error:', err));
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      if (!message.value) {
        return;
      }

      try {
        const data = JSON.parse(message.value.toString('utf8')) as TelemetryMessage;
        console.log(
          `[p${partition}] ${data.timestamp} | ${data.code} (${data.vehicleId.slice(0, 8)}) | lat=${data.lat.toFixed(5)}, lng=${data.lng.toFixed(5)} | speed=${data.speedKmph.toFixed(1)} km/h | heading=${data.heading.toFixed(1)}°`,
        );
      } catch {
        console.log(`[p${partition}] Raw message: ${message.value.toString('utf8')}`);
      }
    },
  });
}

main().catch((error) => {
  console.error('[verify-telemetry] Fatal error:', error);
  process.exit(1);
});
