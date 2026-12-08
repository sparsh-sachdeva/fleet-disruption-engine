import { db, pool } from './index.js';
import { orders, vehicles, type RoutePoint } from './schema.js';

const OSRM_BASE_URL = 'https://router.project-osrm.org/route/v1/driving';
const OSRM_TIMEOUT_MS = 8000;
const TARGET_ROUTE_POINTS = 250;

interface CorridorSeed {
  code: string;
  name: string;
  driverName: string;
  originCity: string;
  destinationCity: string;
  origin: RoutePoint;
  destination: RoutePoint;
  initialSpeedKmh: number;
  fallbackWaypoints: RoutePoint[];
  orderCount: number;
}

const CORRIDORS: CorridorSeed[] = [
  {
    code: 'TRK-101',
    name: 'Delhi–Jaipur (NH-48)',
    driverName: 'Rajesh Sharma',
    originCity: 'New Delhi Logistics Hub, Delhi',
    destinationCity: 'Vishwakarma Industrial Area, Jaipur',
    origin: { lat: 28.6139, lng: 77.209 },
    destination: { lat: 26.9124, lng: 75.7873 },
    initialSpeedKmh: 68,
    orderCount: 5,
    fallbackWaypoints: [
      { lat: 28.6139, lng: 77.209 },
      { lat: 28.4595, lng: 77.0266 },
      { lat: 28.3547, lng: 76.935 },
      { lat: 28.209, lng: 76.792 },
      { lat: 27.8825, lng: 76.2806 },
      { lat: 27.7024, lng: 76.197 },
      { lat: 27.3869, lng: 75.9597 },
      { lat: 26.9124, lng: 75.7873 },
    ],
  },
  {
    code: 'TRK-102',
    name: 'Panipat–Chandigarh (NH-44)',
    driverName: 'Gurpreet Singh',
    originCity: 'Panipat Freight Terminal, Haryana',
    destinationCity: 'Industrial Area Phase II, Chandigarh',
    origin: { lat: 29.3909, lng: 76.9635 },
    destination: { lat: 30.7333, lng: 76.7794 },
    initialSpeedKmh: 72,
    orderCount: 4,
    fallbackWaypoints: [
      { lat: 29.3909, lng: 76.9635 },
      { lat: 29.6857, lng: 76.9905 },
      { lat: 29.9695, lng: 76.8783 },
      { lat: 30.3752, lng: 76.7821 },
      { lat: 30.6425, lng: 76.8173 },
      { lat: 30.7333, lng: 76.7794 },
    ],
  },
  {
    code: 'TRK-103',
    name: 'Mumbai–Pune Expressway',
    driverName: 'Vikram Deshmukh',
    originCity: 'JNPT Container Yard, Navi Mumbai',
    destinationCity: 'Chakan Auto Corridor, Pune',
    origin: { lat: 19.076, lng: 72.8777 },
    destination: { lat: 18.5204, lng: 73.8567 },
    initialSpeedKmh: 64,
    orderCount: 4,
    fallbackWaypoints: [
      { lat: 19.076, lng: 72.8777 },
      { lat: 19.033, lng: 73.0297 },
      { lat: 18.9894, lng: 73.1175 },
      { lat: 18.7858, lng: 73.346 },
      { lat: 18.7557, lng: 73.4091 },
      { lat: 18.7376, lng: 73.675 },
      { lat: 18.5204, lng: 73.8567 },
    ],
  },
  {
    code: 'TRK-104',
    name: 'Bengaluru–Chennai (NH-48)',
    driverName: 'Karthik Subramanian',
    originCity: 'Peenya Industrial Estate, Bengaluru',
    destinationCity: 'Sriperumbudur Depot, Chennai',
    origin: { lat: 12.9716, lng: 77.5946 },
    destination: { lat: 13.0827, lng: 80.2707 },
    initialSpeedKmh: 66,
    orderCount: 4,
    fallbackWaypoints: [
      { lat: 12.9716, lng: 77.5946 },
      { lat: 12.7409, lng: 77.8253 },
      { lat: 12.5186, lng: 78.2137 },
      { lat: 12.7824, lng: 78.7166 },
      { lat: 12.9165, lng: 79.1325 },
      { lat: 12.9349, lng: 79.333 },
      { lat: 12.9675, lng: 79.9419 },
      { lat: 13.0827, lng: 80.2707 },
    ],
  },
  {
    code: 'TRK-105',
    name: 'Ahmedabad–Surat (NH-48)',
    driverName: 'Mehul Patel',
    originCity: 'Narol Logistics Park, Ahmedabad',
    destinationCity: 'Hazira Port Gate, Surat',
    origin: { lat: 23.0225, lng: 72.5714 },
    destination: { lat: 21.1702, lng: 72.8311 },
    initialSpeedKmh: 70,
    orderCount: 4,
    fallbackWaypoints: [
      { lat: 23.0225, lng: 72.5714 },
      { lat: 22.6916, lng: 72.8634 },
      { lat: 22.5645, lng: 72.9289 },
      { lat: 22.3072, lng: 73.1812 },
      { lat: 21.7051, lng: 72.9959 },
      { lat: 21.6264, lng: 73.0152 },
      { lat: 21.1702, lng: 72.8311 },
    ],
  },
  {
    code: 'TRK-106',
    name: 'Hyderabad–Vijayawada (NH-65)',
    driverName: 'Srinivas Rao',
    originCity: 'Shamshabad Cargo Zone, Hyderabad',
    destinationCity: 'Autonagar Freight Hub, Vijayawada',
    origin: { lat: 17.385, lng: 78.4867 },
    destination: { lat: 16.5062, lng: 80.648 },
    initialSpeedKmh: 67,
    orderCount: 4,
    fallbackWaypoints: [
      { lat: 17.385, lng: 78.4867 },
      { lat: 17.2473, lng: 78.9022 },
      { lat: 17.1684, lng: 79.429 },
      { lat: 17.1314, lng: 79.6336 },
      { lat: 16.9949, lng: 79.9746 },
      { lat: 16.7745, lng: 80.2896 },
      { lat: 16.5062, lng: 80.648 },
    ],
  },
];

const CUSTOMER_NAMES = [
  'Reliance Retail Supply',
  'Tata Consumer Goods',
  'Mahindra Logistics Ltd',
  'Hindustan Unilever Depot',
  'Flipkart Fulfillment Hub',
  'Asian Paints Distribution',
  'ITC Agro Cargo',
  'Maruti Spares India',
  'Bajaj Auto Components',
  'Britannia Cold Chain',
  'Delhivery Express Freight',
  'Blue Dart Surface Line',
  'Godrej Consumer Warehouse',
  'Cipla Pharma Logistics',
  'Sun Pharma Distribution',
  'Amul Dairy Cold Transit',
  'Larsen & Toubro Heavy',
  'JSW Steel Dispatch',
  'Dabur India Supply',
  'Nestle Regional Hub',
  'Hero MotoCorp Parts',
  'Bosch Automotive India',
  'Havells Electricals Hub',
  'Crompton Greaves Cargo',
  'Pidilite Industries',
];

interface OsrmRouteResponse {
  code: string;
  routes?: Array<{
    geometry?: {
      coordinates?: [number, number][];
    };
  }>;
}

function toRadians(deg: number): number {
  return (deg * Math.PI) / 180;
}

function toDegrees(rad: number): number {
  return (rad * 180) / Math.PI;
}

function haversineDistanceMeters(a: RoutePoint, b: RoutePoint): number {
  const earthRadiusMeters = 6371000;
  const dLat = toRadians(b.lat - a.lat);
  const dLng = toRadians(b.lng - a.lng);
  const lat1 = toRadians(a.lat);
  const lat2 = toRadians(b.lat);

  const sinLat = Math.sin(dLat / 2);
  const sinLng = Math.sin(dLng / 2);
  const h = sinLat * sinLat + Math.cos(lat1) * Math.cos(lat2) * sinLng * sinLng;
  return 2 * earthRadiusMeters * Math.atan2(Math.sqrt(h), Math.sqrt(1 - h));
}

function calculateBearing(from: RoutePoint, to: RoutePoint): number {
  const lat1 = toRadians(from.lat);
  const lat2 = toRadians(to.lat);
  const dLng = toRadians(to.lng - from.lng);

  const y = Math.sin(dLng) * Math.cos(lat2);
  const x =
    Math.cos(lat1) * Math.sin(lat2) - Math.sin(lat1) * Math.cos(lat2) * Math.cos(dLng);
  const bearing = (toDegrees(Math.atan2(y, x)) + 360) % 360;
  return Number(bearing.toFixed(2));
}

/**
 * Resamples a polyline to `targetCount` arc-length-equidistant points so
 * 2-second simulation ticks produce smooth, uniform highway movement.
 */
function interpolateRoute(points: RoutePoint[], targetCount = TARGET_ROUTE_POINTS): RoutePoint[] {
  if (points.length === 0) {
    throw new Error('Cannot interpolate an empty route');
  }
  if (points.length === 1 || targetCount <= 1) {
    return [points[0]];
  }

  const cumulativeDistances: number[] = [0];
  for (let i = 1; i < points.length; i++) {
    const prev = points[i - 1];
    const curr = points[i];
    cumulativeDistances.push(cumulativeDistances[i - 1] + haversineDistanceMeters(prev, curr));
  }

  const totalDistance = cumulativeDistances[cumulativeDistances.length - 1];
  if (totalDistance === 0) {
    return Array.from({ length: targetCount }, () => ({ ...points[0] }));
  }

  const resampled: RoutePoint[] = [];
  let segmentIdx = 0;

  for (let i = 0; i < targetCount; i++) {
    const targetDistance = (i / (targetCount - 1)) * totalDistance;

    while (
      segmentIdx < cumulativeDistances.length - 2 &&
      cumulativeDistances[segmentIdx + 1] < targetDistance
    ) {
      segmentIdx++;
    }

    const segStartDist = cumulativeDistances[segmentIdx];
    const segEndDist = cumulativeDistances[segmentIdx + 1];
    const segLength = segEndDist - segStartDist;
    const t = segLength > 0 ? (targetDistance - segStartDist) / segLength : 0;

    const p1 = points[segmentIdx];
    const p2 = points[segmentIdx + 1];

    resampled.push({
      lat: Number((p1.lat + (p2.lat - p1.lat) * t).toFixed(6)),
      lng: Number((p1.lng + (p2.lng - p1.lng) * t).toFixed(6)),
    });
  }

  return resampled;
}

async function fetchOsrmRoute(corridor: CorridorSeed): Promise<{
  points: RoutePoint[];
  source: 'osrm' | 'fallback';
}> {
  const url = `${OSRM_BASE_URL}/${corridor.origin.lng},${corridor.origin.lat};${corridor.destination.lng},${corridor.destination.lat}?overview=full&geometries=geojson`;

  try {
    const response = await fetch(url, {
      signal: AbortSignal.timeout(OSRM_TIMEOUT_MS),
      headers: {
        Accept: 'application/json',
      },
    });

    if (!response.ok) {
      throw new Error(`OSRM responded with HTTP ${response.status}`);
    }

    const data = (await response.json()) as OsrmRouteResponse;
    const rawCoordinates = data.routes?.[0]?.geometry?.coordinates;
    if (data.code !== 'Ok' || !rawCoordinates || rawCoordinates.length < 2) {
      throw new Error(`Unexpected OSRM payload (code=${data.code})`);
    }

    // Convert OSRM's [lng, lat] order into normalized { lat, lng } objects
    const normalized: RoutePoint[] = rawCoordinates.map(([lng, lat]) => ({ lat, lng }));
    return {
      points: interpolateRoute(normalized, TARGET_ROUTE_POINTS),
      source: 'osrm',
    };
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    console.warn(
      `[seed] OSRM fetch failed for ${corridor.code} (${corridor.name}): ${message}. Using fallback polyline.`,
    );
    return {
      points: interpolateRoute(corridor.fallbackWaypoints, TARGET_ROUTE_POINTS),
      source: 'fallback',
    };
  }
}

async function seed(): Promise<void> {
  console.log('[seed] Starting idempotent Phase 2 seed...');

  let orderCounter = 1;
  const now = Date.now();
  let totalOrdersSeeded = 0;

  for (const corridor of CORRIDORS) {
    const { points: routeGeometry, source } = await fetchOsrmRoute(corridor);
    const startPoint = routeGeometry[0];
    const nextPoint = routeGeometry[1] ?? routeGeometry[0];
    const endPoint = routeGeometry[routeGeometry.length - 1];
    const initialHeading = calculateBearing(startPoint, nextPoint);

    const [upsertedVehicle] = await db
      .insert(vehicles)
      .values({
        code: corridor.code,
        driverName: corridor.driverName,
        status: 'en_route',
        currentLat: startPoint.lat,
        currentLng: startPoint.lng,
        originLat: startPoint.lat,
        originLng: startPoint.lng,
        destinationLat: endPoint.lat,
        destinationLng: endPoint.lng,
        speedKmh: corridor.initialSpeedKmh,
        heading: initialHeading,
        routeGeometry,
        updatedAt: new Date(),
      })
      .onConflictDoUpdate({
        target: vehicles.code,
        set: {
          driverName: corridor.driverName,
          status: 'en_route',
          currentLat: startPoint.lat,
          currentLng: startPoint.lng,
          originLat: startPoint.lat,
          originLng: startPoint.lng,
          destinationLat: endPoint.lat,
          destinationLng: endPoint.lng,
          speedKmh: corridor.initialSpeedKmh,
          heading: initialHeading,
          routeGeometry,
          updatedAt: new Date(),
        },
      })
      .returning();

    console.log(
      `[seed] Vehicle ${upsertedVehicle.code} (${corridor.name}) -> ${routeGeometry.length} points [${source}]`,
    );

    for (let i = 0; i < corridor.orderCount; i++) {
      const trackingCode = `ORD-${String(1000 + orderCounter).padStart(4, '0')}`;
      const customerName = CUSTOMER_NAMES[(orderCounter - 1) % CUSTOMER_NAMES.length];
      const etaOffsetHours = 3 + ((orderCounter + i) % 6);
      const eta = new Date(now + etaOffsetHours * 60 * 60 * 1000);

      // Place delivery drop-offs along the final quarter of the corridor route
      const dropIndex = Math.min(
        routeGeometry.length - 1,
        Math.floor(routeGeometry.length * (0.75 + i * 0.05)),
      );
      const dropPoint = routeGeometry[dropIndex] ?? endPoint;

      await db
        .insert(orders)
        .values({
          trackingCode,
          vehicleId: upsertedVehicle.id,
          customerName,
          originAddress: corridor.originCity,
          destinationAddress: `${corridor.destinationCity} (Bay ${i + 1})`,
          destinationLat: dropPoint.lat,
          destinationLng: dropPoint.lng,
          status: i === 0 ? 'in_transit' : 'pending',
          originalEta: eta,
          currentEta: eta,
          delayMinutes: 0,
          updatedAt: new Date(),
        })
        .onConflictDoUpdate({
          target: orders.trackingCode,
          set: {
            vehicleId: upsertedVehicle.id,
            customerName,
            originAddress: corridor.originCity,
            destinationAddress: `${corridor.destinationCity} (Bay ${i + 1})`,
            destinationLat: dropPoint.lat,
            destinationLng: dropPoint.lng,
            status: i === 0 ? 'in_transit' : 'pending',
            originalEta: eta,
            currentEta: eta,
            delayMinutes: 0,
            updatedAt: new Date(),
          },
        });

      orderCounter++;
      totalOrdersSeeded++;
    }
  }

  console.log(
    `[seed] Done. Seeded ${CORRIDORS.length} vehicles and ${totalOrdersSeeded} orders.`,
  );
}

seed()
  .catch((error) => {
    console.error('[seed] Failed:', error);
    process.exitCode = 1;
  })
  .finally(async () => {
    await pool.end();
  });
