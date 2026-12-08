import crypto from 'node:crypto';
import {
  createKafkaClient,
  ensureTopicsExist,
  getKafkaBrokers,
  KAFKA_TOPICS,
  type AiTriageEvent,
  type ExternalAlertEvent,
} from '../kafka.js';
import {
  ALERT_LOCK_TTL_SECONDS,
  alertLockKey,
  createRedisClient,
  FLEET_LOCATIONS_KEY,
  vehicleMetaKey,
} from '../redis.js';

const CONSUMER_GROUP_ID = 'fleet-alert-geofence';

interface GeoMatch {
  vehicleId: string;
  distanceKm: number;
}

function isValidExternalAlert(payload: unknown): payload is ExternalAlertEvent {
  if (!payload || typeof payload !== 'object') {
    return false;
  }
  const msg = payload as Partial<ExternalAlertEvent>;
  return (
    typeof msg.alertId === 'string' &&
    msg.alertId.length > 0 &&
    typeof msg.lat === 'number' &&
    Number.isFinite(msg.lat) &&
    typeof msg.lng === 'number' &&
    Number.isFinite(msg.lng) &&
    typeof msg.radiusKm === 'number' &&
    Number.isFinite(msg.radiusKm) &&
    msg.radiusKm > 0 &&
    typeof msg.hazardType === 'string' &&
    typeof msg.rawText === 'string' &&
    typeof msg.timestamp === 'string'
  );
}

function parseGeoSearchMatches(rawMatches: unknown[]): GeoMatch[] {
  const matches: GeoMatch[] = [];
  for (const item of rawMatches) {
    if (!Array.isArray(item) || item.length < 2) {
      continue;
    }
    const [vehicleId, distanceRaw] = item;
    const distanceKm = Number(distanceRaw);
    if (typeof vehicleId === 'string' && Number.isFinite(distanceKm)) {
      matches.push({ vehicleId, distanceKm });
    }
  }
  return matches;
}

function parseOptionalNumber(raw: string | undefined): number | null {
  if (raw === undefined) {
    return null;
  }
  const num = Number(raw);
  return Number.isFinite(num) ? num : null;
}

/**
 * Consume external.alerts from Kafka, run Redis GEOSEARCH against live fleet
 * positions, deduplicate per vehicle/alert, and publish triage events to ai.triage.
 */
async function main(): Promise<void> {
  const redis = createRedisClient('alertConsumer');
  const kafka = createKafkaClient('fleet-alert-consumer');

  await ensureTopicsExist(
    kafka,
    [KAFKA_TOPICS.EXTERNAL_ALERTS, KAFKA_TOPICS.AI_TRIAGE],
    'alertConsumer',
  );

  const producer = kafka.producer();
  await producer.connect();

  const consumer = kafka.consumer({ groupId: CONSUMER_GROUP_ID });
  await consumer.connect();
  await consumer.subscribe({ topic: KAFKA_TOPICS.EXTERNAL_ALERTS, fromBeginning: false });

  console.log(
    `[alertConsumer] Connected to Kafka (${getKafkaBrokers().join(', ')}) and Redis. Listening on "${KAFKA_TOPICS.EXTERNAL_ALERTS}"...`,
  );

  let isShuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (isShuttingDown) {
      return;
    }
    isShuttingDown = true;
    console.log(`\n[alertConsumer] Received ${signal}. Shutting down cleanly...`);
    await consumer
      .disconnect()
      .catch((err) => console.error('[alertConsumer] Consumer disconnect error:', err));
    await producer
      .disconnect()
      .catch((err) => console.error('[alertConsumer] Producer disconnect error:', err));
    await redis
      .quit()
      .catch((err) => console.error('[alertConsumer] Redis quit error:', err));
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
        console.warn('[alertConsumer] Skipping invalid JSON message:', error);
        return;
      }

      if (!isValidExternalAlert(parsed)) {
        console.warn('[alertConsumer] Skipping malformed external alert payload:', parsed);
        return;
      }

      const rawMatches = await redis.geosearch(
        FLEET_LOCATIONS_KEY,
        'FROMLONLAT',
        parsed.lng,
        parsed.lat,
        'BYRADIUS',
        parsed.radiusKm,
        'km',
        'WITHDIST',
      );

      const matches = parseGeoSearchMatches(rawMatches);
      if (matches.length === 0) {
        console.log(
          `[alertConsumer] Alert ${parsed.alertId} (${parsed.hazardType}, r=${parsed.radiusKm}km @ ${parsed.lat.toFixed(4)},${parsed.lng.toFixed(4)}) -> 0 trucks matched.`,
        );
        return;
      }

      const triageMessages: Array<{ key: string; value: string }> = [];

      for (const match of matches) {
        const lockKey = alertLockKey(match.vehicleId, parsed.alertId);
        const lockResult = await redis.set(
          lockKey,
          '1',
          'EX',
          ALERT_LOCK_TTL_SECONDS,
          'NX',
        );

        if (lockResult !== 'OK') {
          console.log(
            `[alertConsumer] Deduplicated collision skipped for vehicle=${match.vehicleId} alert=${parsed.alertId}`,
          );
          continue;
        }

        const meta = await redis.hgetall(vehicleMetaKey(match.vehicleId));
        const vehicleCode = meta.code ?? null;
        const distanceKm = Number(match.distanceKm.toFixed(3));

        console.log(
          `[alertConsumer] COLLISION detected | alert=${parsed.alertId} (${parsed.hazardType}) | vehicle=${vehicleCode ?? match.vehicleId} (${match.vehicleId}) | distance=${distanceKm} km`,
        );

        const triageEvent: AiTriageEvent = {
          triageId: crypto.randomUUID(),
          alertId: parsed.alertId,
          vehicleId: match.vehicleId,
          vehicleCode,
          distanceKm,
          alert: {
            lat: parsed.lat,
            lng: parsed.lng,
            radiusKm: parsed.radiusKm,
            hazardType: parsed.hazardType,
            rawText: parsed.rawText,
            timestamp: parsed.timestamp,
          },
          vehicleTelemetry: {
            speedKmph: parseOptionalNumber(meta.speedKmph),
            heading: parseOptionalNumber(meta.heading),
            updatedAt: meta.updatedAt ?? null,
          },
          detectedAt: new Date().toISOString(),
        };

        triageMessages.push({
          key: match.vehicleId,
          value: JSON.stringify(triageEvent),
        });
      }

      if (triageMessages.length > 0) {
        await producer.send({
          topic: KAFKA_TOPICS.AI_TRIAGE,
          messages: triageMessages,
        });
        console.log(
          `[alertConsumer] Published ${triageMessages.length} triage event(s) to "${KAFKA_TOPICS.AI_TRIAGE}" for alert=${parsed.alertId}`,
        );
      }
    },
  });
}

main().catch((error) => {
  console.error('[alertConsumer] Fatal error:', error);
  process.exit(1);
});
