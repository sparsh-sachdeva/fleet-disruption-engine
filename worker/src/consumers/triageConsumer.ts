import { pool } from '../db.js';
import {
  createKafkaClient,
  ensureTopicsExist,
  getKafkaBrokers,
  KAFKA_TOPICS,
  type AiTriageEvent,
} from '../kafka.js';
import { createRedisClient } from '../redis.js';
import { runGeminiTriage } from '../services/geminiTriage.js';

const CONSUMER_GROUP_ID = 'fleet-ai-triage';

function isValidAiTriageEvent(payload: unknown): payload is AiTriageEvent {
  if (!payload || typeof payload !== 'object') {
    return false;
  }

  const msg = payload as Partial<AiTriageEvent>;
  if (
    typeof msg.triageId !== 'string' ||
    msg.triageId.length === 0 ||
    typeof msg.alertId !== 'string' ||
    msg.alertId.length === 0 ||
    typeof msg.vehicleId !== 'string' ||
    msg.vehicleId.length === 0 ||
    typeof msg.distanceKm !== 'number' ||
    !Number.isFinite(msg.distanceKm) ||
    typeof msg.detectedAt !== 'string' ||
    !msg.alert ||
    typeof msg.alert !== 'object'
  ) {
    return false;
  }

  return (
    typeof msg.alert.lat === 'number' &&
    Number.isFinite(msg.alert.lat) &&
    typeof msg.alert.lng === 'number' &&
    Number.isFinite(msg.alert.lng) &&
    typeof msg.alert.radiusKm === 'number' &&
    Number.isFinite(msg.alert.radiusKm) &&
    typeof msg.alert.hazardType === 'string' &&
    typeof msg.alert.rawText === 'string' &&
    typeof msg.alert.timestamp === 'string'
  );
}

/**
 * Consume collision events from ai.triage, execute two-step Gemini 2.5 Flash
 * triage orchestration, and persist disruption alerts, reroute proposals,
 * and order delay updates atomically in PostgreSQL.
 */
async function main(): Promise<void> {
  if (!process.env.GEMINI_API_KEY?.trim()) {
    console.warn(
      '[triageConsumer] Warning: GEMINI_API_KEY is not set in environment. Triage calls will fail until configured in .env.',
    );
  }

  const redis = createRedisClient('triageConsumer');
  const kafka = createKafkaClient('fleet-triage-consumer');

  await ensureTopicsExist(kafka, [KAFKA_TOPICS.AI_TRIAGE], 'triageConsumer');

  const consumer = kafka.consumer({
    groupId: CONSUMER_GROUP_ID,
    sessionTimeout: 90_000,
    heartbeatInterval: 10_000,
  });
  await consumer.connect();
  await consumer.subscribe({ topic: KAFKA_TOPICS.AI_TRIAGE, fromBeginning: false });

  console.log(
    `[triageConsumer] Connected to Kafka (${getKafkaBrokers().join(', ')}) and Redis. Listening on "${KAFKA_TOPICS.AI_TRIAGE}"...`,
  );

  let isShuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (isShuttingDown) {
      return;
    }
    isShuttingDown = true;
    console.log(`\n[triageConsumer] Received ${signal}. Shutting down cleanly...`);
    await consumer
      .disconnect()
      .catch((err) => console.error('[triageConsumer] Kafka disconnect error:', err));
    await redis
      .quit()
      .catch((err) => console.error('[triageConsumer] Redis quit error:', err));
    await pool
      .end()
      .catch((err) => console.error('[triageConsumer] PostgreSQL pool close error:', err));
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));

  await consumer.run({
    eachMessage: async ({ message, heartbeat }) => {
      if (!message.value) {
        return;
      }

      let parsed: unknown;
      try {
        parsed = JSON.parse(message.value.toString('utf8'));
      } catch (error) {
        console.warn('[triageConsumer] Skipping invalid JSON message:', error);
        return;
      }

      if (!isValidAiTriageEvent(parsed)) {
        console.warn('[triageConsumer] Skipping malformed ai.triage payload:', parsed);
        return;
      }

      console.log(
        `[triageConsumer] Processing triage=${parsed.triageId} | alert=${parsed.alertId} (${parsed.alert.hazardType}) | vehicle=${parsed.vehicleCode ?? parsed.vehicleId}`,
      );

      const heartbeatTimer = setInterval(() => {
        void heartbeat().catch(() => undefined);
      }, 10_000);

      try {
        const result = await runGeminiTriage(parsed, { redis, heartbeat });
        console.log(
          `[triageConsumer] Persisted triage=${result.triageId} | proposal=${result.proposalId} | severity=${result.decision.severity} | delay=+${result.decision.delayMinutes}m | impactedOrders=${result.impactedOrderIds.length} | routePoints=${result.proposedRoute.coordinates.length}`,
        );
      } catch (error) {
        console.error(
          `[triageConsumer] Failed triage=${parsed.triageId} (alert=${parsed.alertId}, vehicle=${parsed.vehicleId}):`,
          error,
        );
      } finally {
        clearInterval(heartbeatTimer);
      }
    },
  });
}

main().catch((error) => {
  console.error('[triageConsumer] Fatal error:', error);
  process.exit(1);
});
