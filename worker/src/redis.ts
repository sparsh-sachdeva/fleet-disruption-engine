import path from 'node:path';
import { fileURLToPath } from 'node:url';
import dotenv from 'dotenv';
import { Redis } from 'ioredis';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

dotenv.config({ path: path.resolve(__dirname, '../../.env') });
dotenv.config();

export const FLEET_LOCATIONS_KEY = 'fleet:locations';
export const VEHICLE_META_KEY_PREFIX = 'vehicle:meta:';
export const ALERT_LOCK_KEY_PREFIX = 'lock:alert:';
export const ALERT_LOCK_TTL_SECONDS = 900;

export function vehicleMetaKey(vehicleId: string): string {
  return `${VEHICLE_META_KEY_PREFIX}${vehicleId}`;
}

export function alertLockKey(vehicleId: string, alertId: string): string {
  return `${ALERT_LOCK_KEY_PREFIX}${vehicleId}:${alertId}`;
}

/**
 * Create a configured ioredis client connected to REDIS_URL.
 */
export function createRedisClient(label: string): Redis {
  const redisUrl = process.env.REDIS_URL ?? 'redis://localhost:6379';
  const client = new Redis(redisUrl, {
    maxRetriesPerRequest: null,
  });

  client.on('error', (error: Error) => {
    console.error(`[${label}] Redis error:`, error.message);
  });

  return client;
}
