import type { DomainEvent } from "@ordersys/contracts";
import type { EventHandler } from "./broker.js";
import type { Logger } from "./logger.js";

/**
 * Idempotent consumption — see ADR 0005.
 *
 * Every broker worth using delivers at-least-once, so duplicates are normal
 * operation, not an error. Handlers must therefore be safe to run twice on the
 * same event. Recording processed event IDs is the cheapest way to get that.
 *
 * The store is scoped per consumer: two services seeing the same event must
 * each process it once, not race each other for the single right to do so.
 */
export interface ProcessedEventStore {
  /** True if this consumer has already completed this event. */
  hasProcessed(consumer: string, eventId: string): Promise<boolean>;
  markProcessed(consumer: string, eventId: string): Promise<void>;
}

export class InMemoryProcessedEventStore implements ProcessedEventStore {
  private readonly seen = new Set<string>();

  private key(consumer: string, eventId: string): string {
    return `${consumer}:${eventId}`;
  }

  async hasProcessed(consumer: string, eventId: string): Promise<boolean> {
    return this.seen.has(this.key(consumer, eventId));
  }

  async markProcessed(consumer: string, eventId: string): Promise<void> {
    this.seen.add(this.key(consumer, eventId));
  }
}

/**
 * Wrap a handler so duplicates are skipped.
 *
 * The event is marked processed *after* the handler succeeds. A crash midway
 * therefore replays rather than silently skipping — losing work is worse than
 * repeating it, and repeating is what the handler is built to tolerate.
 */
export function idempotent(
  consumer: string,
  store: ProcessedEventStore,
  logger: Logger,
  handler: EventHandler,
): EventHandler {
  return async (event: DomainEvent): Promise<void> => {
    if (await store.hasProcessed(consumer, event.id)) {
      logger.info("duplicate event skipped", {
        consumer,
        eventId: event.id,
        eventType: event.type,
        correlationId: event.correlationId,
      });
      return;
    }

    await handler(event);
    await store.markProcessed(consumer, event.id);
  };
}
