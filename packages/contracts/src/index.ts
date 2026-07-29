import { z } from "zod";

/**
 * The contract layer. Every message crossing a service boundary is defined
 * here and nowhere else.
 *
 * Services depend on this package, never on each other — that is what keeps
 * them independently deployable. If a change here is not backwards compatible,
 * it is a new event version, not an edit.
 */

/** Envelope fields every event carries, regardless of type. */
export const envelopeSchema = z.object({
  /** Unique per event. Consumers dedupe on this — see idempotency in @ordersys/platform. */
  id: z.string().uuid(),
  type: z.string().min(1),
  /** Schema version. Bumped for breaking payload changes; consumers may support several. */
  version: z.literal(1),
  occurredAt: z.string().datetime(),
  /** Threads a single business transaction across every service that touches it. */
  correlationId: z.string().uuid(),
});

export const orderLineSchema = z.object({
  sku: z.string().min(1),
  quantity: z.number().int().positive(),
});

export const orderPlacedSchema = envelopeSchema.extend({
  type: z.literal("order.placed"),
  payload: z.object({
    orderId: z.string().uuid(),
    customerId: z.string().min(1),
    lines: z.array(orderLineSchema).min(1),
  }),
});

export const stockReservedSchema = envelopeSchema.extend({
  type: z.literal("inventory.stock_reserved"),
  payload: z.object({
    orderId: z.string().uuid(),
    reservationId: z.string().uuid(),
  }),
});

export const stockRejectedSchema = envelopeSchema.extend({
  type: z.literal("inventory.stock_rejected"),
  payload: z.object({
    orderId: z.string().uuid(),
    reason: z.enum(["insufficient_stock", "unknown_sku"]),
    sku: z.string().min(1),
  }),
});

export const orderConfirmedSchema = envelopeSchema.extend({
  type: z.literal("order.confirmed"),
  payload: z.object({ orderId: z.string().uuid() }),
});

export const orderCancelledSchema = envelopeSchema.extend({
  type: z.literal("order.cancelled"),
  payload: z.object({ orderId: z.string().uuid(), reason: z.string().min(1) }),
});

/** Discriminated union of everything that can travel on the bus. */
export const domainEventSchema = z.discriminatedUnion("type", [
  orderPlacedSchema,
  stockReservedSchema,
  stockRejectedSchema,
  orderConfirmedSchema,
  orderCancelledSchema,
]);

export type OrderLine = z.infer<typeof orderLineSchema>;
export type OrderPlaced = z.infer<typeof orderPlacedSchema>;
export type StockReserved = z.infer<typeof stockReservedSchema>;
export type StockRejected = z.infer<typeof stockRejectedSchema>;
export type OrderConfirmed = z.infer<typeof orderConfirmedSchema>;
export type OrderCancelled = z.infer<typeof orderCancelledSchema>;
export type DomainEvent = z.infer<typeof domainEventSchema>;
export type EventType = DomainEvent["type"];

/**
 * Parse an untrusted payload off the wire. Producers can be older or newer than
 * consumers, so nothing is trusted until it has been through this.
 */
export function parseDomainEvent(raw: unknown): DomainEvent {
  return domainEventSchema.parse(raw);
}

export interface NewEvent<T extends DomainEvent> {
  type: T["type"];
  payload: T["payload"];
  correlationId: string;
}

/** Build a fully-formed event, stamping the envelope fields. */
export function createEvent<T extends DomainEvent>(input: NewEvent<T>): DomainEvent {
  return parseDomainEvent({
    id: crypto.randomUUID(),
    type: input.type,
    version: 1,
    occurredAt: new Date().toISOString(),
    correlationId: input.correlationId,
    payload: input.payload,
  });
}
