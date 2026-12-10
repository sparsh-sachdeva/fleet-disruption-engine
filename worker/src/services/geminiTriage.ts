import {
  createPartFromFunctionResponse,
  GoogleGenAI,
  Type,
  type Content,
  type FunctionCall,
  type FunctionDeclaration,
  type Part,
  type Schema,
} from '@google/genai';
import { and, db, eq, inArray, schema } from '../db.js';
import type { AiTriageEvent } from '../kafka.js';
import { createRedisClient, FLEET_LOCATIONS_KEY } from '../redis.js';
import type { Redis } from 'ioredis';
import type {
  CustomerNotificationDraft,
  ProposedRoutePayload,
} from '../../../server/src/db/schema.js';

const GEMINI_MODEL = process.env.GEMINI_MODEL?.trim() || 'gemini-3.5-flash-lite';
const GEMINI_MAX_ATTEMPTS = 4;
const GEMINI_RETRY_BASE_DELAY_MS = 1500;
const OSRM_BASE_URL = 'https://router.project-osrm.org/route/v1/driving';
const OSRM_TIMEOUT_MS = 8000;
const MAX_TOOL_LOOP_ITERATIONS = 6;
const DEFAULT_CRUISE_SPEED_KMH = 65;

const VALID_SEVERITIES = ['low', 'medium', 'high', 'critical'] as const;
type AlertSeverity = (typeof VALID_SEVERITIES)[number];

const VALID_HAZARD_TYPES = [
  'weather',
  'flood',
  'accident',
  'road_closure',
  'storm',
] as const;
type HazardType = (typeof VALID_HAZARD_TYPES)[number];

const ACTIVE_ORDER_STATUSES = ['pending', 'in_transit', 'delayed'] as const;

export interface TriageStructuredDecision {
  severity: AlertSeverity;
  delayMinutes: number;
  reasoningSummary: string;
  recommendedAction: string;
  customerNotifications: CustomerNotificationDraft[];
}

export interface TriageExecutionResult {
  triageId: string;
  alertId: string;
  disruptionAlertId: string;
  proposalId: string;
  vehicleId: string;
  decision: TriageStructuredDecision;
  impactedOrderIds: string[];
  proposedRoute: ProposedRoutePayload;
}

interface AlternativeRouteToolArgs {
  originLat: number;
  originLng: number;
  destLat: number;
  destLng: number;
  avoidLat: number;
  avoidLng: number;
}

interface AlternativeRouteToolResult {
  source: 'osrm' | 'fallback';
  proposedRoute: ProposedRoutePayload;
  estimatedExtraMinutes: number;
  detourWaypoint: { lat: number; lng: number };
}

interface ImpactedOrderSummary {
  id: string;
  trackingCode: string;
  customerName: string;
  status: string;
  destinationAddress: string;
  originalEta: string;
  currentEta: string;
  delayMinutes: number;
}

interface ImpactedOrderRecord {
  id: string;
  trackingCode: string;
  customerName: string;
  status: string;
  destinationAddress: string;
  originalEta: Date;
  currentEta: Date;
  delayMinutes: number;
}

const fetchAlternativeRouteDeclaration: FunctionDeclaration = {
  name: 'fetchAlternativeRoute',
  description:
    'Computes an alternative detour route around a hazard zone from the vehicle current position to its destination using OSRM (with fallback polyline on timeout) and estimates extra travel minutes.',
  parameters: {
    type: Type.OBJECT,
    properties: {
      originLat: { type: Type.NUMBER, description: 'Vehicle current latitude' },
      originLng: { type: Type.NUMBER, description: 'Vehicle current longitude' },
      destLat: { type: Type.NUMBER, description: 'Vehicle destination latitude' },
      destLng: { type: Type.NUMBER, description: 'Vehicle destination longitude' },
      avoidLat: { type: Type.NUMBER, description: 'Hazard epicenter latitude to avoid' },
      avoidLng: { type: Type.NUMBER, description: 'Hazard epicenter longitude to avoid' },
    },
    required: ['originLat', 'originLng', 'destLat', 'destLng', 'avoidLat', 'avoidLng'],
  },
};

const getImpactedOrdersDeclaration: FunctionDeclaration = {
  name: 'getImpactedOrders',
  description:
    'Queries PostgreSQL for all active (pending, in_transit, or delayed) customer orders currently assigned to a given vehicleId.',
  parameters: {
    type: Type.OBJECT,
    properties: {
      vehicleId: { type: Type.STRING, description: 'UUID of the impacted vehicle' },
    },
    required: ['vehicleId'],
  },
};

const TRIAGE_TOOLS = [
  {
    functionDeclarations: [fetchAlternativeRouteDeclaration, getImpactedOrdersDeclaration],
  },
];

const TRIAGE_RESPONSE_SCHEMA: Schema = {
  type: Type.OBJECT,
  properties: {
    severity: {
      type: Type.STRING,
      format: 'enum',
      enum: ['low', 'medium', 'high', 'critical'],
      description: 'Assessed severity of the disruption for this vehicle and its cargo.',
    },
    delayMinutes: {
      type: Type.INTEGER,
      minimum: 0,
      description: 'Total expected delay in minutes relative to original ETA.',
    },
    reasoningSummary: {
      type: Type.STRING,
      description: 'Concise operational assessment explaining hazard proximity, route detour, and order impact.',
    },
    recommendedAction: {
      type: Type.STRING,
      description: 'Actionable dispatch recommendation for the fleet operator.',
    },
    customerNotifications: {
      type: Type.ARRAY,
      description: 'Personalized SMS drafts for each impacted active order.',
      items: {
        type: Type.OBJECT,
        properties: {
          orderId: {
            type: Type.STRING,
            description: 'UUID of the impacted order returned by getImpactedOrders.',
          },
          smsText: {
            type: Type.STRING,
            description: 'Concise, polite customer SMS update including tracking code and delay info.',
          },
        },
        required: ['orderId', 'smsText'],
      },
    },
  },
  required: [
    'severity',
    'delayMinutes',
    'reasoningSummary',
    'recommendedAction',
    'customerNotifications',
  ],
};

function getGenAIClient(): GoogleGenAI {
  const apiKey = process.env.GEMINI_API_KEY?.trim();
  if (!apiKey) {
    throw new Error('GEMINI_API_KEY environment variable is not set.');
  }
  return new GoogleGenAI({ apiKey });
}

function haversineMeters(lat1: number, lng1: number, lat2: number, lng2: number): number {
  const earthRadiusMeters = 6371000;
  const toRad = (deg: number) => (deg * Math.PI) / 180;
  const dLat = toRad(lat2 - lat1);
  const dLng = toRad(lng2 - lng1);
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLng / 2) ** 2;
  return 2 * earthRadiusMeters * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
}

function computeDetourWaypoint(args: AlternativeRouteToolArgs): { lat: number; lng: number } {
  // Offset perpendicular to the origin -> destination corridor so the detour routes around the hazard
  const dLat = args.destLat - args.originLat;
  const dLng = args.destLng - args.originLng;
  const norm = Math.hypot(dLat, dLng) || 1;
  const offsetDegrees = 0.22; // ~24 km lateral clearance around typical road closures/storms
  const perpLat = -dLng / norm;
  const perpLng = dLat / norm;

  return {
    lat: Number((args.avoidLat + perpLat * offsetDegrees).toFixed(6)),
    lng: Number((args.avoidLng + perpLng * offsetDegrees).toFixed(6)),
  };
}

function buildFallbackDetourRoute(
  args: AlternativeRouteToolArgs,
  detourWaypoint: { lat: number; lng: number },
): AlternativeRouteToolResult {
  const waypoints: [number, number][] = [
    [args.originLat, args.originLng],
    [
      Number(((args.originLat + detourWaypoint.lat) / 2).toFixed(6)),
      Number(((args.originLng + detourWaypoint.lng) / 2).toFixed(6)),
    ],
    [detourWaypoint.lat, detourWaypoint.lng],
    [
      Number(((detourWaypoint.lat + args.destLat) / 2).toFixed(6)),
      Number(((detourWaypoint.lng + args.destLng) / 2).toFixed(6)),
    ],
    [args.destLat, args.destLng],
  ];

  let detourDistanceMeters = 0;
  for (let i = 1; i < waypoints.length; i++) {
    detourDistanceMeters += haversineMeters(
      waypoints[i - 1][0],
      waypoints[i - 1][1],
      waypoints[i][0],
      waypoints[i][1],
    );
  }

  const directDistanceMeters = haversineMeters(
    args.originLat,
    args.originLng,
    args.destLat,
    args.destLng,
  );
  const metersPerSecond = (DEFAULT_CRUISE_SPEED_KMH * 1000) / 3600;
  const detourDurationSeconds = Math.round(detourDistanceMeters / metersPerSecond);
  const directDurationSeconds = Math.round(directDistanceMeters / metersPerSecond);
  const estimatedExtraMinutes = Math.max(
    12,
    Math.round((detourDurationSeconds - directDurationSeconds) / 60) + 8,
  );

  return {
    source: 'fallback',
    detourWaypoint,
    estimatedExtraMinutes,
    proposedRoute: {
      // Stored as [lat, lng] pairs for direct Leaflet Polyline rendering
      coordinates: waypoints,
      distanceMeters: Math.round(detourDistanceMeters),
      durationSeconds: detourDurationSeconds,
    },
  };
}

interface OsrmResponse {
  code: string;
  routes?: Array<{
    distance?: number;
    duration?: number;
    geometry?: {
      coordinates?: [number, number][];
    };
  }>;
}

async function queryOsrmRoute(coordsParam: string): Promise<{
  coordinates: [number, number][];
  distanceMeters: number;
  durationSeconds: number;
}> {
  const url = `${OSRM_BASE_URL}/${coordsParam}?overview=full&geometries=geojson`;
  const response = await fetch(url, {
    signal: AbortSignal.timeout(OSRM_TIMEOUT_MS),
    headers: { Accept: 'application/json' },
  });

  if (!response.ok) {
    throw new Error(`OSRM HTTP ${response.status}`);
  }

  const data = (await response.json()) as OsrmResponse;
  const route = data.routes?.[0];
  const rawCoords = route?.geometry?.coordinates;
  if (
    data.code !== 'Ok' ||
    !route ||
    !rawCoords ||
    rawCoords.length < 2 ||
    typeof route.distance !== 'number' ||
    typeof route.duration !== 'number'
  ) {
    throw new Error(`Unexpected OSRM response (code=${data.code})`);
  }

  return {
    // Convert GeoJSON [lng, lat] -> [lat, lng] for Leaflet compatibility
    coordinates: rawCoords.map(([lng, lat]) => [lat, lng]),
    distanceMeters: Math.round(route.distance),
    durationSeconds: Math.round(route.duration),
  };
}

/**
 * Tool handler: fetchAlternativeRoute
 */
async function executeFetchAlternativeRoute(
  args: AlternativeRouteToolArgs,
): Promise<AlternativeRouteToolResult> {
  const detourWaypoint = computeDetourWaypoint(args);
  const detourCoordsParam = `${args.originLng},${args.originLat};${detourWaypoint.lng},${detourWaypoint.lat};${args.destLng},${args.destLat}`;
  const directCoordsParam = `${args.originLng},${args.originLat};${args.destLng},${args.destLat}`;

  try {
    const [detourRoute, directRoute] = await Promise.all([
      queryOsrmRoute(detourCoordsParam),
      queryOsrmRoute(directCoordsParam).catch(() => null),
    ]);

    const baselineDurationSeconds =
      directRoute?.durationSeconds ??
      Math.round(
        haversineMeters(args.originLat, args.originLng, args.destLat, args.destLng) /
          ((DEFAULT_CRUISE_SPEED_KMH * 1000) / 3600),
      );

    const deltaMinutes = Math.round(
      (detourRoute.durationSeconds - baselineDurationSeconds) / 60,
    );
    const estimatedExtraMinutes = Math.max(5, deltaMinutes);

    return {
      source: 'osrm',
      detourWaypoint,
      estimatedExtraMinutes,
      proposedRoute: detourRoute,
    };
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    console.warn(
      `[geminiTriage] OSRM detour lookup failed (${reason}). Using fallback detour polyline.`,
    );
    return buildFallbackDetourRoute(args, detourWaypoint);
  }
}

/**
 * Tool handler: getImpactedOrders
 */
async function executeGetImpactedOrders(vehicleId: string): Promise<ImpactedOrderRecord[]> {
  return db
    .select({
      id: schema.orders.id,
      trackingCode: schema.orders.trackingCode,
      customerName: schema.orders.customerName,
      status: schema.orders.status,
      destinationAddress: schema.orders.destinationAddress,
      originalEta: schema.orders.originalEta,
      currentEta: schema.orders.currentEta,
      delayMinutes: schema.orders.delayMinutes,
    })
    .from(schema.orders)
    .where(
      and(
        eq(schema.orders.vehicleId, vehicleId),
        inArray(schema.orders.status, [...ACTIVE_ORDER_STATUSES]),
      ),
    );
}

function serializeOrdersForPrompt(rows: ImpactedOrderRecord[]): ImpactedOrderSummary[] {
  return rows.map((row) => ({
    id: row.id,
    trackingCode: row.trackingCode,
    customerName: row.customerName,
    status: row.status,
    destinationAddress: row.destinationAddress,
    originalEta: row.originalEta.toISOString(),
    currentEta: row.currentEta.toISOString(),
    delayMinutes: row.delayMinutes,
  }));
}

function normalizeHazardType(raw: string): HazardType {
  const normalized = raw.trim().toLowerCase();
  return (VALID_HAZARD_TYPES as readonly string[]).includes(normalized)
    ? (normalized as HazardType)
    : 'weather';
}

function normalizeSeverity(raw: string): AlertSeverity {
  const normalized = raw.trim().toLowerCase();
  return (VALID_SEVERITIES as readonly string[]).includes(normalized)
    ? (normalized as AlertSeverity)
    : 'medium';
}

function parseFiniteNumber(value: unknown, fallback: number): number {
  const num = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(num) ? num : fallback;
}

function buildInitialPrompt(
  event: AiTriageEvent,
  vehicle: {
    id: string;
    code: string;
    driverName: string;
    currentLat: number;
    currentLng: number;
    destinationLat: number;
    destinationLng: number;
    speedKmh: number;
  },
): string {
  return [
    'You are an autonomous logistics disruption triage coordinator.',
    'A live geofence collision has occurred between an active fleet truck and a disruption hazard.',
    '',
    'Collision Context:',
    `- Triage ID: ${event.triageId}`,
    `- Alert ID: ${event.alertId}`,
    `- Vehicle ID: ${vehicle.id} (Code: ${vehicle.code}, Driver: ${vehicle.driverName})`,
    `- Vehicle Current Position: (${vehicle.currentLat}, ${vehicle.currentLng})`,
    `- Vehicle Destination: (${vehicle.destinationLat}, ${vehicle.destinationLng})`,
    `- Current Speed: ${event.vehicleTelemetry.speedKmph ?? vehicle.speedKmh} km/h`,
    `- Distance to Hazard Center: ${event.distanceKm} km`,
    `- Hazard Type: ${event.alert.hazardType}`,
    `- Hazard Center: (${event.alert.lat}, ${event.alert.lng}), Radius: ${event.alert.radiusKm} km`,
    `- Hazard Report: "${event.alert.rawText}"`,
    '',
    'Required Step 1 Actions:',
    '1. Call fetchAlternativeRoute using the vehicle current position, destination, and hazard coordinates.',
    '2. Call getImpactedOrders for this vehicleId to inspect all active shipments onboard.',
    'After both tools return, summarize your findings cleanly so we can finalize the structured triage output.',
  ].join('\n');
}

function sanitizeStructuredDecision(
  rawText: string,
  impactedOrders: ImpactedOrderRecord[],
): TriageStructuredDecision {
  const parsed = JSON.parse(rawText) as Partial<TriageStructuredDecision>;
  const validOrderIds = new Set(impactedOrders.map((order) => order.id));

  const delayMinutes = Math.max(
    0,
    Math.round(parseFiniteNumber(parsed.delayMinutes, 0)),
  );
  const severity = normalizeSeverity(String(parsed.severity ?? 'medium'));
  const reasoningSummary =
    typeof parsed.reasoningSummary === 'string' && parsed.reasoningSummary.trim().length > 0
      ? parsed.reasoningSummary.trim()
      : 'Route disruption detected within active hazard perimeter; detour recommended.';
  const recommendedAction =
    typeof parsed.recommendedAction === 'string' && parsed.recommendedAction.trim().length > 0
      ? parsed.recommendedAction.trim()
      : 'Approve detour route and notify impacted customers of updated ETA.';

  const notificationsMap = new Map<string, string>();
  if (Array.isArray(parsed.customerNotifications)) {
    for (const item of parsed.customerNotifications) {
      if (
        item &&
        typeof item.orderId === 'string' &&
        validOrderIds.has(item.orderId) &&
        typeof item.smsText === 'string' &&
        item.smsText.trim().length > 0
      ) {
        notificationsMap.set(item.orderId, item.smsText.trim());
      }
    }
  }

  const customerNotifications: CustomerNotificationDraft[] = impactedOrders.map((order) => ({
    orderId: order.id,
    smsText:
      notificationsMap.get(order.id) ??
      `Shipment ${order.trackingCode} is experiencing an estimated ${delayMinutes} min weather/traffic delay. We are rerouting safely and will keep you updated.`,
  }));

  return {
    severity,
    delayMinutes,
    reasoningSummary,
    recommendedAction,
    customerNotifications,
  };
}

async function resolveLiveVehiclePosition(
  vehicleId: string,
  fallbackLat: number,
  fallbackLng: number,
  sharedRedis?: Redis,
): Promise<{ lat: number; lng: number }> {
  const redis = sharedRedis ?? createRedisClient('geminiTriage');
  try {
    const positions = await redis.geopos(FLEET_LOCATIONS_KEY, vehicleId);
    const pos = positions[0];
    if (pos) {
      const lng = Number(pos[0]);
      const lat = Number(pos[1]);
      if (Number.isFinite(lat) && Number.isFinite(lng)) {
        return { lat, lng };
      }
    }
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    console.warn(`[geminiTriage] Redis GEOPOS fallback to PostgreSQL for ${vehicleId}: ${reason}`);
  } finally {
    if (!sharedRedis) {
      await redis.quit().catch(() => undefined);
    }
  }
  return { lat: fallbackLat, lng: fallbackLng };
}

function isRetryableGeminiError(error: unknown): boolean {
  if (!error || typeof error !== 'object') {
    return false;
  }
  const status = (error as { status?: unknown }).status;
  if (typeof status === 'number' && [429, 500, 502, 503, 504].includes(status)) {
    return true;
  }
  const message = error instanceof Error ? error.message : String(error);
  return /503|429|UNAVAILABLE|RESOURCE_EXHAUSTED|high demand|overloaded|ETIMEDOUT|ECONNRESET/i.test(
    message,
  );
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function generateContentWithRetry(
  ai: GoogleGenAI,
  params: Parameters<GoogleGenAI['models']['generateContent']>[0],
  heartbeat?: () => Promise<void>,
) {
  let lastError: unknown;
  for (let attempt = 1; attempt <= GEMINI_MAX_ATTEMPTS; attempt++) {
    try {
      await heartbeat?.().catch(() => undefined);
      return await ai.models.generateContent(params);
    } catch (error) {
      lastError = error;
      if (!isRetryableGeminiError(error) || attempt === GEMINI_MAX_ATTEMPTS) {
        throw error;
      }
      const backoffMs = GEMINI_RETRY_BASE_DELAY_MS * 2 ** (attempt - 1);
      const reason = error instanceof Error ? error.message : String(error);
      console.warn(
        `[geminiTriage] Transient Gemini API error (attempt ${attempt}/${GEMINI_MAX_ATTEMPTS}): ${reason}. Retrying in ${backoffMs}ms...`,
      );
      await sleep(backoffMs);
    }
  }
  throw lastError;
}

/**
 * Run the two-step Gemini triage orchestration (Function Calling loop -> Structured Output)
 * and atomically persist the disruption alert, reroute proposal, and delayed order ETAs.
 */
export async function runGeminiTriage(
  event: AiTriageEvent,
  options?: { redis?: Redis; heartbeat?: () => Promise<void> },
): Promise<TriageExecutionResult> {
  const ai = getGenAIClient();

  const [vehicleRow] = await db
    .select({
      id: schema.vehicles.id,
      code: schema.vehicles.code,
      driverName: schema.vehicles.driverName,
      currentLat: schema.vehicles.currentLat,
      currentLng: schema.vehicles.currentLng,
      destinationLat: schema.vehicles.destinationLat,
      destinationLng: schema.vehicles.destinationLng,
      speedKmh: schema.vehicles.speedKmh,
    })
    .from(schema.vehicles)
    .where(eq(schema.vehicles.id, event.vehicleId))
    .limit(1);

  if (!vehicleRow) {
    throw new Error(`Vehicle ${event.vehicleId} not found in PostgreSQL.`);
  }

  const livePos = await resolveLiveVehiclePosition(
    vehicleRow.id,
    vehicleRow.currentLat,
    vehicleRow.currentLng,
    options?.redis,
  );
  const vehicle = {
    ...vehicleRow,
    currentLat: livePos.lat,
    currentLng: livePos.lng,
  };

  let capturedRouteResult: AlternativeRouteToolResult | null = null;
  let capturedOrders: ImpactedOrderRecord[] | null = null;

  const contents: Content[] = [
    {
      role: 'user',
      parts: [{ text: buildInitialPrompt(event, vehicle) }],
    },
  ];

  // Step 1: Function Calling Loop
  for (let iteration = 0; iteration < MAX_TOOL_LOOP_ITERATIONS; iteration++) {
    const response = await generateContentWithRetry(
      ai,
      {
        model: GEMINI_MODEL,
        contents,
        config: {
          tools: TRIAGE_TOOLS,
        },
      },
      options?.heartbeat,
    );

    const modelContent = response.candidates?.[0]?.content;
    if (modelContent) {
      contents.push(modelContent);
    }

    const functionCalls: FunctionCall[] = response.functionCalls ?? [];
    if (functionCalls.length === 0) {
      break;
    }

    const responseParts: Part[] = [];

    for (const call of functionCalls) {
      const callName = call.name ?? '';
      const callId = call.id ?? callName;
      const args = (call.args ?? {}) as Record<string, unknown>;

      if (callName === 'fetchAlternativeRoute') {
        const routeArgs: AlternativeRouteToolArgs = {
          originLat: parseFiniteNumber(args.originLat, vehicle.currentLat),
          originLng: parseFiniteNumber(args.originLng, vehicle.currentLng),
          destLat: parseFiniteNumber(args.destLat, vehicle.destinationLat),
          destLng: parseFiniteNumber(args.destLng, vehicle.destinationLng),
          avoidLat: parseFiniteNumber(args.avoidLat, event.alert.lat),
          avoidLng: parseFiniteNumber(args.avoidLng, event.alert.lng),
        };

        const routeResult = await executeFetchAlternativeRoute(routeArgs);
        capturedRouteResult = routeResult;

        // Provide compact route summary to Gemini (coordinate count + metrics) to keep context lean
        responseParts.push(
          createPartFromFunctionResponse(callId, callName, {
            source: routeResult.source,
            detourWaypoint: routeResult.detourWaypoint,
            distanceMeters: routeResult.proposedRoute.distanceMeters,
            durationSeconds: routeResult.proposedRoute.durationSeconds,
            estimatedExtraMinutes: routeResult.estimatedExtraMinutes,
            polylinePointCount: routeResult.proposedRoute.coordinates.length,
          }),
        );
      } else if (callName === 'getImpactedOrders') {
        const targetVehicleId =
          typeof args.vehicleId === 'string' && args.vehicleId.length > 0
            ? args.vehicleId
            : vehicle.id;

        const orders = await executeGetImpactedOrders(targetVehicleId);
        capturedOrders = orders;

        responseParts.push(
          createPartFromFunctionResponse(callId, callName, {
            vehicleId: targetVehicleId,
            activeOrderCount: orders.length,
            orders: serializeOrdersForPrompt(orders),
          }),
        );
      } else {
        responseParts.push(
          createPartFromFunctionResponse(callId, callName, {
            error: `Unknown tool "${callName}"`,
          }),
        );
      }
    }

    contents.push({
      role: 'user',
      parts: responseParts,
    });
  }

  // Ensure both tool datasets exist even if the model exited early
  if (!capturedRouteResult) {
    capturedRouteResult = await executeFetchAlternativeRoute({
      originLat: vehicle.currentLat,
      originLng: vehicle.currentLng,
      destLat: vehicle.destinationLat,
      destLng: vehicle.destinationLng,
      avoidLat: event.alert.lat,
      avoidLng: event.alert.lng,
    });
  }
  if (!capturedOrders) {
    capturedOrders = await executeGetImpactedOrders(vehicle.id);
  }

  // Step 2: Structured Output Synthesis (no tools attached)
  const synthesisContents: Content[] = [
    ...contents,
    {
      role: 'user',
      parts: [
        {
          text: [
            'Based on the hazard report, alternative route metrics, and impacted active orders above, produce the final structured disruption triage JSON.',
            'Requirements:',
            '- severity must be one of: low, medium, high, critical.',
            `- delayMinutes must be an integer >= 0 (route detour extra estimate is ~${capturedRouteResult.estimatedExtraMinutes} minutes).`,
            '- reasoningSummary must clearly explain the disruption impact and detour.',
            '- recommendedAction must state the dispatch action for the human operator.',
            '- customerNotifications must include one tailored SMS entry for each active order ID returned by getImpactedOrders.',
          ].join('\n'),
        },
      ],
    },
  ];

  const synthesisResponse = await generateContentWithRetry(
    ai,
    {
      model: GEMINI_MODEL,
      contents: synthesisContents,
      config: {
        responseMimeType: 'application/json',
        responseSchema: TRIAGE_RESPONSE_SCHEMA,
      },
    },
    options?.heartbeat,
  );

  const rawJson = synthesisResponse.text;
  if (!rawJson) {
    throw new Error('Gemini structured synthesis returned an empty response.');
  }

  const decision = sanitizeStructuredDecision(rawJson, capturedOrders);
  const impactedOrderIds = capturedOrders.map((order) => order.id);
  const proposedRoute = capturedRouteResult.proposedRoute;
  const hazardType = normalizeHazardType(event.alert.hazardType);
  const detectedAt = new Date(event.detectedAt);
  const validDetectedAt = Number.isNaN(detectedAt.getTime()) ? new Date() : detectedAt;

  // Step 3: Atomic persistence in PostgreSQL
  const persisted = await db.transaction(async (tx) => {
    const [alertRow] = await tx
      .insert(schema.disruptionAlerts)
      .values({
        externalAlertId: event.alertId,
        title: `${hazardType.replace('_', ' ').toUpperCase()} Alert (${event.vehicleCode ?? vehicle.code})`,
        description: event.alert.rawText,
        hazardType,
        severity: decision.severity,
        centerLat: event.alert.lat,
        centerLng: event.alert.lng,
        radiusMeters: Math.max(100, Math.round(event.alert.radiusKm * 1000)),
        status: 'active',
        metadata: {
          triageId: event.triageId,
          alertTimestamp: event.alert.timestamp,
          distanceKm: event.distanceKm,
          routeSource: capturedRouteResult.source,
        },
        detectedAt: validDetectedAt,
      })
      .onConflictDoUpdate({
        target: schema.disruptionAlerts.externalAlertId,
        set: {
          severity: decision.severity,
          description: event.alert.rawText,
          centerLat: event.alert.lat,
          centerLng: event.alert.lng,
          radiusMeters: Math.max(100, Math.round(event.alert.radiusKm * 1000)),
          status: 'active',
          metadata: {
            triageId: event.triageId,
            alertTimestamp: event.alert.timestamp,
            distanceKm: event.distanceKm,
            routeSource: capturedRouteResult.source,
          },
        },
      })
      .returning({ id: schema.disruptionAlerts.id });

    const [proposalRow] = await tx
      .insert(schema.rerouteProposals)
      .values({
        vehicleId: vehicle.id,
        disruptionAlertId: alertRow.id,
        severityAssessment: decision.severity,
        aiSummary: `${decision.reasoningSummary}\n\nRecommended Action: ${decision.recommendedAction}`,
        proposedRoute,
        estimatedDelayMinutes: decision.delayMinutes,
        impactedOrderIds,
        customerNotifications: decision.customerNotifications,
        status: 'pending_approval',
      })
      .returning({ id: schema.rerouteProposals.id });

    const now = new Date();
    for (const order of capturedOrders) {
      const updatedCurrentEta = new Date(
        order.originalEta.getTime() + decision.delayMinutes * 60_000,
      );

      await tx
        .update(schema.orders)
        .set({
          currentEta: updatedCurrentEta,
          delayMinutes: decision.delayMinutes,
          status: 'delayed',
          updatedAt: now,
        })
        .where(eq(schema.orders.id, order.id));
    }

    return {
      disruptionAlertId: alertRow.id,
      proposalId: proposalRow.id,
    };
  });

  return {
    triageId: event.triageId,
    alertId: event.alertId,
    disruptionAlertId: persisted.disruptionAlertId,
    proposalId: persisted.proposalId,
    vehicleId: vehicle.id,
    decision,
    impactedOrderIds,
    proposedRoute,
  };
}
