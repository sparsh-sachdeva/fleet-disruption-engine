import type { TelemetryMessage } from '../producers/telemetry.js';
import {
  createKafkaClient,
  ensureTopicsExist,
  getKafkaBrokers,
  KAFKA_TOPICS,
} from '../kafka.js';
import {
  createRedisClient,
  FLEET_LOCATIONS_KEY,
  vehicleMetaKey,
} from '../redis.js';

const CONSUMER_GROUP_ID = 'fleet-telemetry-redis-sync';

function isValidTelemetry(payload: unknown): payload is TelemetryMessage {
  if (!payload || typeof payload !== 'object') {
    return false;
  }
  const msg = payload as Partial<TelemetryMessage>;
  return (
    typeof msg.vehicleId === 'string' &&
    msg.vehicleId.length > 0 &&
    typeof msg.code === 'string' &&
    typeof msg.lat === 'number' &&
    Number.isFinite(msg.lat) &&
    typeof msg.lng === 'number' &&
    Number.isFinite(msg.lng) &&
    typeof msg.speedKmph === 'number' &&
    Number.isFinite(msg.speedKmph) &&
    typeof msg.heading === 'number' &&
    Number.isFinite(msg.heading) &&
    typeof msg.timestamp === 'string'
  );
}

/**
 * Consume fleet.telemetry events from Kafka and update live truck coordinates
 * and metadata in Redis.
 */
async function main(): Promise<void> {
  const redis = createRedisClient('telemetryConsumer');
  const kafka = createKafkaClient('fleet-telemetry-consumer');

  await ensureTopicsExist(kafka, [KAFKA_TOPICS.TELEMETRY], 'telemetryConsumer');

  const consumer = kafka.consumer({ groupId: CONSUMER_GROUP_ID });
  await consumer.connect();
  await consumer.subscribe({ topic: KAFKA_TOPICS.TELEMETRY, fromBeginning: false });

  console.log(
    `[telemetryConsumer] Connected to Kafka (${getKafkaBrokers().join(', ')}) and Redis. Listening on "${KAFKA_TOPICS.TELEMETRY}"...`,
  );

  let isShuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (isShuttingDown) {
      return;
    }
    isShuttingDown = true;
    console.log(`\n[telemetryConsumer] Received ${signal}. Shutting down cleanly...`);
    await consumer
      .disconnect()
      .catch((err) => console.error('[telemetryConsumer] Kafka disconnect error:', err));
    await redis
      .quit()
      .catch((err) => console.error('[telemetryConsumer] Redis quit error:', err));
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) {
        return;
      }

      let parsed: unknown;
      try {
        parsed = JSON.parse(message.value.toString('utf8'));
      } catch (error) {
        console.warn('[telemetryConsumer] Skipping invalid JSON message:', error);
        return;
      }

      if (!isValidTelemetry(parsed)) {
        console.warn('[telemetryConsumer] Skipping malformed telemetry payload:', parsed);
        return;
      }

      const pipeline = redis.pipeline();
      pipeline.geoadd(FLEET_LOCATIONS_KEY, parsed.lng, parsed.lat, parsed.vehicleId);
      pipeline.hset(vehicleMetaKey(parsed.vehicleId), {
        code: parsed.code,
        speedKmph: String(parsed.speedKmph),
        heading: String(parsed.heading),
        updatedAt: parsed.timestamp,
      });

      const results = await pipeline.exec();
      const firstErr = results?.find(([err]) => err !== null)?.[0];
      if (firstErr) {
        console.error('[telemetryConsumer] Redis pipeline error:', firstErr);
        return;
      }

      console.log(
        `[telemetryConsumer] Updated ${parsed.code} (${parsed.vehicleId.slice(0, 8)}) -> (${parsed.lat.toFixed(5)}, ${parsed.lng.toFixed(5)}) | ${parsed.speedKmph} km/h`,
      );
    },
  });
}

main().catch((error) => {
  console.error('[telemetryConsumer] Fatal error:', error);
  process.exit(1);
});
