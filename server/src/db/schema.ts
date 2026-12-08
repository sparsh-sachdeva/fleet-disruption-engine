import { relations } from 'drizzle-orm';
import {
  doublePrecision,
  index,
  integer,
  jsonb,
  pgEnum,
  pgTable,
  text,
  timestamp,
  uuid,
  varchar,
} from 'drizzle-orm/pg-core';

export const vehicleStatusEnum = pgEnum('vehicle_status', [
  'idle',
  'en_route',
  'delayed',
  'rerouted',
  'offline',
]);

export const orderStatusEnum = pgEnum('order_status', [
  'pending',
  'in_transit',
  'delayed',
  'delivered',
  'cancelled',
]);

export const hazardTypeEnum = pgEnum('hazard_type', [
  'weather',
  'flood',
  'accident',
  'road_closure',
  'storm',
]);

export const alertSeverityEnum = pgEnum('alert_severity', [
  'low',
  'medium',
  'high',
  'critical',
]);

export const alertStatusEnum = pgEnum('alert_status', [
  'active',
  'resolved',
  'expired',
]);

export const proposalStatusEnum = pgEnum('proposal_status', [
  'pending_approval',
  'approved',
  'rejected',
  'applied',
]);

export interface RoutePoint {
  lat: number;
  lng: number;
}

export interface ProposedRoutePayload {
  coordinates: [number, number][];
  distanceMeters: number;
  durationSeconds: number;
}

export interface CustomerNotificationDraft {
  orderId: string;
  smsText: string;
}

export const vehicles = pgTable('vehicles', {
  id: uuid('id').defaultRandom().primaryKey(),
  code: varchar('code', { length: 32 }).notNull().unique(),
  driverName: varchar('driver_name', { length: 128 }).notNull(),
  status: vehicleStatusEnum('status').notNull().default('idle'),
  currentLat: doublePrecision('current_lat').notNull(),
  currentLng: doublePrecision('current_lng').notNull(),
  originLat: doublePrecision('origin_lat').notNull(),
  originLng: doublePrecision('origin_lng').notNull(),
  destinationLat: doublePrecision('destination_lat').notNull(),
  destinationLng: doublePrecision('destination_lng').notNull(),
  speedKmh: doublePrecision('speed_kmh').notNull().default(0),
  heading: doublePrecision('heading').notNull().default(0),
  routeGeometry: jsonb('route_geometry').$type<RoutePoint[]>(),
  createdAt: timestamp('created_at', { withTimezone: true }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { withTimezone: true }).defaultNow().notNull(),
});

export const orders = pgTable(
  'orders',
  {
    id: uuid('id').defaultRandom().primaryKey(),
    trackingCode: varchar('tracking_code', { length: 64 }).notNull().unique(),
    vehicleId: uuid('vehicle_id')
      .notNull()
      .references(() => vehicles.id, { onDelete: 'cascade' }),
    customerName: varchar('customer_name', { length: 128 }).notNull(),
    originAddress: text('origin_address').notNull(),
    destinationAddress: text('destination_address').notNull(),
    destinationLat: doublePrecision('destination_lat').notNull(),
    destinationLng: doublePrecision('destination_lng').notNull(),
    status: orderStatusEnum('status').notNull().default('pending'),
    originalEta: timestamp('original_eta', { withTimezone: true }).notNull(),
    currentEta: timestamp('current_eta', { withTimezone: true }).notNull(),
    delayMinutes: integer('delay_minutes').notNull().default(0),
    createdAt: timestamp('created_at', { withTimezone: true }).defaultNow().notNull(),
    updatedAt: timestamp('updated_at', { withTimezone: true }).defaultNow().notNull(),
  },
  (table) => [index('orders_vehicle_id_idx').on(table.vehicleId)],
);

export const disruptionAlerts = pgTable(
  'disruption_alerts',
  {
    id: uuid('id').defaultRandom().primaryKey(),
    externalAlertId: varchar('external_alert_id', { length: 128 }).notNull().unique(),
    title: varchar('title', { length: 256 }).notNull(),
    description: text('description').notNull(),
    hazardType: hazardTypeEnum('hazard_type').notNull(),
    severity: alertSeverityEnum('severity').notNull(),
    centerLat: doublePrecision('center_lat').notNull(),
    centerLng: doublePrecision('center_lng').notNull(),
    radiusMeters: integer('radius_meters').notNull(),
    status: alertStatusEnum('status').notNull().default('active'),
    metadata: jsonb('metadata').$type<Record<string, unknown>>(),
    detectedAt: timestamp('detected_at', { withTimezone: true }).defaultNow().notNull(),
    resolvedAt: timestamp('resolved_at', { withTimezone: true }),
    createdAt: timestamp('created_at', { withTimezone: true }).defaultNow().notNull(),
  },
  (table) => [index('disruption_alerts_status_idx').on(table.status)],
);

export const rerouteProposals = pgTable(
  'reroute_proposals',
  {
    id: uuid('id').defaultRandom().primaryKey(),
    vehicleId: uuid('vehicle_id')
      .notNull()
      .references(() => vehicles.id, { onDelete: 'cascade' }),
    disruptionAlertId: uuid('disruption_alert_id')
      .notNull()
      .references(() => disruptionAlerts.id, { onDelete: 'cascade' }),
    severityAssessment: alertSeverityEnum('severity_assessment').notNull(),
    aiSummary: text('ai_summary').notNull(),
    proposedRoute: jsonb('proposed_route').$type<ProposedRoutePayload>(),
    estimatedDelayMinutes: integer('estimated_delay_minutes').notNull(),
    estimatedSavedMinutes: integer('estimated_saved_minutes').notNull().default(0),
    impactedOrderIds: jsonb('impacted_order_ids').$type<string[]>().notNull().default([]),
    customerNotifications: jsonb('customer_notifications')
      .$type<CustomerNotificationDraft[]>()
      .notNull()
      .default([]),
    status: proposalStatusEnum('status').notNull().default('pending_approval'),
    decidedBy: varchar('decided_by', { length: 128 }),
    decidedAt: timestamp('decided_at', { withTimezone: true }),
    createdAt: timestamp('created_at', { withTimezone: true }).defaultNow().notNull(),
    updatedAt: timestamp('updated_at', { withTimezone: true }).defaultNow().notNull(),
  },
  (table) => [
    index('reroute_proposals_vehicle_id_idx').on(table.vehicleId),
    index('reroute_proposals_alert_id_idx').on(table.disruptionAlertId),
  ],
);

export const vehiclesRelations = relations(vehicles, ({ many }) => ({
  orders: many(orders),
  rerouteProposals: many(rerouteProposals),
}));

export const ordersRelations = relations(orders, ({ one }) => ({
  vehicle: one(vehicles, {
    fields: [orders.vehicleId],
    references: [vehicles.id],
  }),
}));

export const disruptionAlertsRelations = relations(disruptionAlerts, ({ many }) => ({
  rerouteProposals: many(rerouteProposals),
}));

export const rerouteProposalsRelations = relations(rerouteProposals, ({ one }) => ({
  vehicle: one(vehicles, {
    fields: [rerouteProposals.vehicleId],
    references: [vehicles.id],
  }),
  disruptionAlert: one(disruptionAlerts, {
    fields: [rerouteProposals.disruptionAlertId],
    references: [disruptionAlerts.id],
  }),
}));
