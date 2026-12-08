import crypto from 'node:crypto';
import { eq } from 'drizzle-orm';
import type { NextFunction, Request, Response } from 'express';
import { z } from 'zod';
import { db } from '../db/index.js';
import {
  EXTERNAL_ALERTS_TOPIC,
  publishExternalAlert,
  type ExternalAlertPayload,
} from '../db/kafka.js';
import { FLEET_LOCATIONS_KEY, redis } from '../db/redis.js';
import { vehicles } from '../db/schema.js';
import { AppError } from '../middlewares/errorHandler.js';

const simulateAlertSchema = z
  .object({
    lat: z.number().finite().min(-90).max(90).optional(),
    lng: z.number().finite().min(-180).max(180).optional(),
    vehicleCode: z.string().trim().min(1).optional(),
    radiusKm: z.number().finite().positive().max(500).default(15),
    hazardType: z
      .enum(['weather', 'flood', 'accident', 'road_closure', 'storm'])
      .default('storm'),
    rawText: z.string().trim().min(1, 'rawText is required'),
  })
  .refine(
    (data) =>
      (data.lat === undefined && data.lng === undefined) ||
      (data.lat !== undefined && data.lng !== undefined),
    {
      message: 'Both lat and lng must be provided together.',
      path: ['lat'],
    },
  )
  .refine(
    (data) =>
      (data.lat !== undefined && data.lng !== undefined) ||
      data.vehicleCode !== undefined,
    {
      message: 'Either lat/lng or vehicleCode must be provided.',
      path: ['vehicleCode'],
    },
  );

async function resolveCoordinatesFromVehicleCode(
  vehicleCode: string,
): Promise<{ lat: number; lng: number; vehicleId: string }> {
  const [vehicle] = await db
    .select({ id: vehicles.id, code: vehicles.code })
    .from(vehicles)
    .where(eq(vehicles.code, vehicleCode))
    .limit(1);

  if (!vehicle) {
    throw new AppError(404, `Vehicle with code "${vehicleCode}" not found.`);
  }

  const positions = await redis.geopos(FLEET_LOCATIONS_KEY, vehicle.id);
  const pos = positions[0];
  if (!pos) {
    throw new AppError(
      409,
      `No live coordinates in Redis for vehicle "${vehicle.code}" (${vehicle.id}). Ensure telemetry consumer is running.`,
    );
  }

  const [lngStr, latStr] = pos;
  const lng = Number(lngStr);
  const lat = Number(latStr);
  if (!Number.isFinite(lat) || !Number.isFinite(lng)) {
    throw new AppError(
      502,
      `Invalid coordinates returned by Redis for vehicle "${vehicle.code}".`,
    );
  }

  return { lat, lng, vehicleId: vehicle.id };
}

/**
 * POST /api/alerts/simulate
 * Resolves alert epicenter (directly or via live truck position in Redis) and
 * publishes an external alert event to Kafka topic external.alerts.
 */
export async function simulateAlert(
  req: Request,
  res: Response,
  next: NextFunction,
): Promise<void> {
  try {
    const input = simulateAlertSchema.parse(req.body);

    let lat: number;
    let lng: number;
    let resolvedVehicleId: string | undefined;

    if (input.lat !== undefined && input.lng !== undefined) {
      lat = input.lat;
      lng = input.lng;
    } else {
      const resolved = await resolveCoordinatesFromVehicleCode(input.vehicleCode!);
      lat = resolved.lat;
      lng = resolved.lng;
      resolvedVehicleId = resolved.vehicleId;
    }

    const alertEvent: ExternalAlertPayload = {
      alertId: crypto.randomUUID(),
      lat,
      lng,
      radiusKm: input.radiusKm,
      hazardType: input.hazardType,
      rawText: input.rawText,
      timestamp: new Date().toISOString(),
    };

    await publishExternalAlert(alertEvent);

    res.status(202).json({
      status: 'published',
      topic: EXTERNAL_ALERTS_TOPIC,
      ...(resolvedVehicleId ? { resolvedVehicleId, vehicleCode: input.vehicleCode } : {}),
      alert: alertEvent,
    });
  } catch (error) {
    next(error);
  }
}
