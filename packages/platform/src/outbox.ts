import type { DomainEvent } from "@ordersys/contracts";
import type { Broker } from "./broker.js";
import type { Logger } from "./logger.js";

/**
 * Transactional outbox — see ADR 0004.
 *
 * The problem: a service must both persist state and publish an event. Those
 * are two systems, so a crash between them loses one. Writing to the DB and
 * then publishing means a crash drops the event; publishing first means a
 * crash announces something that never happened.
 *
 * The fix: write state and event in the *same* transaction, to the same
 * database. A separate relay reads the outbox and publishes. Delivery becomes
 * at-least-once rather than maybe-once, which consumers already handle because
 * they are idempotent.
 */
export interface OutboxRecord {
  event: DomainEvent;
  publishedAt: string | null;
}

export interface OutboxStore {
  /** Must run inside the same transaction as the caller's state change. */
  enqueue(event: DomainEvent): Promise<void>;
  pendingBatch(limit: number): Promise<OutboxRecord[]>;
  markPublished(eventId: string): Promise<void>;
}

export class InMemoryOutboxStore implements OutboxStore {
  private readonly records = new Map<string, OutboxRecord>();

  async enqueue(event: DomainEvent): Promise<void> {
    this.records.set(event.id, { event, publishedAt: null });
  }

  async pendingBatch(limit: number): Promise<OutboxRecord[]> {
    const pending: OutboxRecord[] = [];
    for (const record of this.records.values()) {
      if (record.publishedAt === null) pending.push(record);
      if (pending.length >= limit) break;
    }
    return pending;
  }

  async markPublished(eventId: string): Promise<void> {
    const record = this.records.get(eventId);
    if (record) record.publishedAt = new Date().toISOString();
  }

  get size(): number {
    return this.records.size;
  }
}

/**
 * Drains the outbox onto the broker. Runs on an interval in production; call
 * `drainOnce()` directly in tests to keep them deterministic.
 */
export class OutboxRelay {
  private timer: NodeJS.Timeout | undefined;

  constructor(
    private readonly store: OutboxStore,
    private readonly broker: Broker,
    private readonly logger: Logger,
    private readonly batchSize = 50,
  ) {}

  async drainOnce(): Promise<number> {
    const batch = await this.store.pendingBatch(this.batchSize);
    let published = 0;

    for (const record of batch) {
      try {
        await this.broker.publish(record.event);
        // Marking after a successful publish is what makes this at-least-once:
        // a crash here republishes on restart rather than losing the event.
        await this.store.markPublished(record.event.id);
        published++;
      } catch (error) {
        this.logger.error("outbox publish failed, will retry next tick", {
          eventId: record.event.id,
          correlationId: record.event.correlationId,
          error: error instanceof Error ? error.message : String(error),
        });
        break; // preserve ordering — do not skip ahead past a stuck event
      }
    }

    return published;
  }

  start(intervalMs = 200): void {
    this.timer = setInterval(() => {
      void this.drainOnce();
    }, intervalMs);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
  }
}
