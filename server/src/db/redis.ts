import path from 'node:path';
import dotenv from 'dotenv';
import { Redis } from 'ioredis';

dotenv.config({ path: path.resolve(process.cwd(), '../.env') });
dotenv.config();

export const FLEET_LOCATIONS_KEY = 'fleet:locations';

const redisUrl = process.env.REDIS_URL ?? 'redis://localhost:6379';

export const redis = new Redis(redisUrl, {
  maxRetriesPerRequest: null,
});

redis.on('error', (error: Error) => {
  console.error('[server:redis] Connection error:', error.message);
});
