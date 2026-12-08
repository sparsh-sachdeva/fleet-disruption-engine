import { Kafka, logLevel } from 'kafkajs';
import { db, pool, schema } from '../db.js';
import type { RoutePoint } from '../../../server/src/db/schema.js';

const TELEMETRY_TOPIC = 'fleet.telemetry';
const TICK_INTERVAL_MS = 2000;

export interface TelemetryMessage {
  vehicleId: string;
  code: string;
  lat: number;
  lng: number;
  speedKmph: number;
  heading: number;
  timestamp: string;
}

interface VehicleSimState {
  vehicleId: string;
  code: string;
  route: RoutePoint[];
  index: number;
  speedKmph: number;
  heading: number;
}

function toRadians(deg: number): number {
  return (deg * Math.PI) / 180;
}

function toDegrees(rad: number): number {
  return (rad * 180) / Math.PI;
}

function calculateBearing(from: RoutePoint, to: RoutePoint): number {
  if (from.lat === to.lat && from.lng === to.lng) {
    return 0;
  }

  const lat1 = toRadians(from.lat);
  const lat2 = toRadians(to.lat);
  const dLng = toRadians(to.lng - from.lng);

  const y = Math.sin(dLng) * Math.cos(lat2);
  const x =
    Math.cos(lat1) * Math.sin(lat2) - Math.sin(lat1) * Math.cos(lat2) * Math.cos(dLng);
  const bearing = (toDegrees(Math.atan2(y, x)) + 360) % 360;
  return Number(bearing.toFixed(1));
}

function nextRealisticSpeed(currentSpeed: number): number {
  const delta = (Math.random() - 0.5) * 4.5;
  const clamped = Math.min(82, Math.max(52, currentSpeed + delta));
  return Number(clamped.toFixed(1));
}

function getKafkaBrokers(): string[] {
  const raw = process.env.KAFKA_BROKERS ?? 'localhost:9092';
  return raw
    .split(',')
    .map((broker) => broker.trim())
    .filter(Boolean);
}

async function ensureTopicExists(kafka: Kafka, topic: string): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const existing = await admin.listTopics();
    if (!existing.includes(topic)) {
      await admin.createTopics({
        waitForLeaders: true,
        topics: [{ topic, numPartitions: 3, replicationFactor: 1 }],
      });
      console.log(`[telemetry] Created Kafka topic "${topic}"`);
    }
  } finally {
    await admin.disconnect();
  }
}

async function loadVehicleStates(): Promise<VehicleSimState[]> {
  const rows = await db.select().from(schema.vehicles);

  return rows
    .filter((row) => Array.isArray(row.routeGeometry) && row.routeGeometry.length >= 2)
    .map((row) => {
      const route = row.routeGeometry as RoutePoint[];
      const initialHeading =
        row.heading && row.heading > 0
          ? row.heading
          : calculateBearing(route[0], route[1]);

      return {
        vehicleId: row.id,
        code: row.code,
        route,
        index: 0,
        speedKmph: row.speedKmh > 0 ? row.speedKmh : 65,
        heading: initialHeading,
      };
    });
}

async function main(): Promise<void> {
  const states = await loadVehicleStates();
  if (states.length === 0) {
    throw new Error(
      'No seeded vehicles with routeGeometry found. Run `npm --prefix server run db:seed` first.',
    );
  }

  const brokers = getKafkaBrokers();
  const kafka = new Kafka({
    clientId: 'fleet-telemetry-producer',
    brokers,
    logLevel: logLevel.WARN,
  });

  await ensureTopicExists(kafka, TELEMETRY_TOPIC);

  const producer = kafka.producer();
  await producer.connect();

  console.log(
    `[telemetry] Connected to Kafka (${brokers.join(', ')}). Streaming ${states.length} vehicles to "${TELEMETRY_TOPIC}" every ${TICK_INTERVAL_MS / 1000}s...`,
  );

  let isShuttingDown = false;
  let isTicking = false;

  const publishTick = async (): Promise<void> => {
    if (isShuttingDown || isTicking) {
      return;
    }
    isTicking = true;

    try {
      const timestamp = new Date().toISOString();
      const messages = states.map((state) => {
        const prevIndex = state.index;
        const nextIndex = (state.index + 1) % state.route.length;
        const prevPoint = state.route[prevIndex];
        const currPoint = state.route[nextIndex];

        state.index = nextIndex;
        state.speedKmph = nextRealisticSpeed(state.speedKmph);

        if (prevPoint.lat !== currPoint.lat || prevPoint.lng !== currPoint.lng) {
          state.heading = calculateBearing(prevPoint, currPoint);
        }

        const payload: TelemetryMessage = {
          vehicleId: state.vehicleId,
          code: state.code,
          lat: currPoint.lat,
          lng: currPoint.lng,
          speedKmph: state.speedKmph,
          heading: state.heading,
          timestamp,
        };

        return {
          key: state.vehicleId,
          value: JSON.stringify(payload),
        };
      });

      await producer.send({
        topic: TELEMETRY_TOPIC,
        messages,
      });

      const summary = states
        .map((s) => `${s.code}[${s.index}/${s.route.length - 1}]`)
        .join(' ');
      console.log(`[telemetry] Published ${messages.length} events @ ${timestamp} | ${summary}`);
    } catch (error) {
      console.error('[telemetry] Publish tick failed:', error);
    } finally {
      isTicking = false;
    }
  };

  // Emit initial tick immediately, then every 2 seconds
  await publishTick();
  const interval = setInterval(() => {
    void publishTick();
  }, TICK_INTERVAL_MS);

  const shutdown = async (signal: string): Promise<void> => {
    if (isShuttingDown) {
      return;
    }
    isShuttingDown = true;
    console.log(`\n[telemetry] Received ${signal}. Shutting down cleanly...`);
    clearInterval(interval);
    await producer.disconnect().catch((err) => console.error('[telemetry] Producer disconnect error:', err));
    await pool.end().catch((err) => console.error('[telemetry] DB pool end error:', err));
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch(async (error) => {
  console.error('[telemetry] Fatal error:', error);
  await pool.end().catch(() => {});
  process.exit(1);
});
