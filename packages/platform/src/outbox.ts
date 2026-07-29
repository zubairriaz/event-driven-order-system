import type { DomainEvent } from "@ordersys/contracts";
import type { Broker } from "./broker.js";
import type { Logger } from "./logger.js";

/**
 * Transactional outbox — see docs/adr/0004-transactional-outbox.md.
 *
 * The problem: a service must both persist state and publish an event. Those
 * are two systems, so a crash between them loses one. Writing to the DB and
 * then publishing means a crash drops the event; publishing first means a
 * crash announces something that never happened.
 *
 * The fix: write state and event in the *same* transaction, to the same
 * database. A separate relay polls the outbox and publishes. Delivery becomes
 * at-least-once rather than maybe-once, which consumers already handle because
 * they are idempotent.
 */
export interface OutboxRecord {
  event: DomainEvent;
  publishedAt: string | null;
  /** Publishes that succeeded but whose bookkeeping write then failed. */
  markAttempts: number;
  /** Set once a record is parked and no longer eligible for relaying. */
  quarantinedAt: string | null;
  quarantineReason: string | null;
}

export interface OutboxStore {
  /** Must run inside the same transaction as the caller's state change. */
  enqueue(event: DomainEvent): Promise<void>;
  /** Unpublished, non-quarantined records in insertion order. */
  pendingBatch(limit: number): Promise<OutboxRecord[]>;
  markPublished(eventId: string): Promise<void>;
  /** Records a failed mark and returns the new attempt count. */
  recordMarkFailure(eventId: string): Promise<number>;
  quarantine(eventId: string, reason: string): Promise<void>;
  quarantined(): Promise<OutboxRecord[]>;
}

export class InMemoryOutboxStore implements OutboxStore {
  private readonly records = new Map<string, OutboxRecord>();

  async enqueue(event: DomainEvent): Promise<void> {
    this.records.set(event.id, {
      event,
      publishedAt: null,
      markAttempts: 0,
      quarantinedAt: null,
      quarantineReason: null,
    });
  }

  async pendingBatch(limit: number): Promise<OutboxRecord[]> {
    const pending: OutboxRecord[] = [];
    for (const record of this.records.values()) {
      if (record.publishedAt === null && record.quarantinedAt === null) pending.push(record);
      if (pending.length >= limit) break;
    }
    return pending;
  }

  async markPublished(eventId: string): Promise<void> {
    const record = this.records.get(eventId);
    if (record) record.publishedAt = new Date().toISOString();
  }

  async recordMarkFailure(eventId: string): Promise<number> {
    const record = this.records.get(eventId);
    if (!record) return 0;
    record.markAttempts += 1;
    return record.markAttempts;
  }

  async quarantine(eventId: string, reason: string): Promise<void> {
    const record = this.records.get(eventId);
    if (!record) return;
    record.quarantinedAt = new Date().toISOString();
    record.quarantineReason = reason;
  }

  async quarantined(): Promise<OutboxRecord[]> {
    return [...this.records.values()].filter((record) => record.quarantinedAt !== null);
  }

  get size(): number {
    return this.records.size;
  }
}

export interface OutboxRelayOptions {
  batchSize?: number;
  /**
   * How many times a record may be published-but-not-marked before it is
   * quarantined. Without a ceiling, one un-markable row is republished on every
   * tick forever while blocking everything behind it.
   */
  maxMarkAttempts?: number;
}

/**
 * Drains the outbox onto the broker. Runs on an interval in production; call
 * `drainOnce()` directly in tests to keep them deterministic.
 */
export class OutboxRelay {
  private timer: NodeJS.Timeout | undefined;
  private readonly batchSize: number;
  private readonly maxMarkAttempts: number;

  constructor(
    private readonly store: OutboxStore,
    private readonly broker: Broker,
    private readonly logger: Logger,
    options: OutboxRelayOptions = {},
  ) {
    this.batchSize = options.batchSize ?? 50;
    this.maxMarkAttempts = options.maxMarkAttempts ?? 5;
  }

  /**
   * Publish one batch. Returns how many records were fully handled
   * (published *and* marked).
   *
   * On any failure we stop rather than skip ahead — advancing past a stuck
   * record would reorder the stream for every consumer downstream.
   */
  async drainOnce(): Promise<number> {
    const batch = await this.store.pendingBatch(this.batchSize);
    let published = 0;

    for (const record of batch) {
      if (!(await this.tryPublish(record))) break;
      if (!(await this.tryMark(record))) break;
      published++;
    }

    return published;
  }

  /** Send to the broker. Returns false if the broker is unavailable. */
  private async tryPublish(record: OutboxRecord): Promise<boolean> {
    try {
      await this.broker.publish(record.event);
      return true;
    } catch (error) {
      this.logger.error("broker publish failed, will retry next tick", {
        eventId: record.event.id,
        correlationId: record.event.correlationId,
        error: message(error),
      });
      return false;
    }
  }

  /**
   * Record that the event was sent. Returns false if the bookkeeping failed.
   *
   * Publishing and marking fail for different reasons, so they are handled
   * separately — a single shared catch would log "publish failed" for a
   * database fault and send on-call to inspect a healthy broker.
   */
  private async tryMark(record: OutboxRecord): Promise<boolean> {
    try {
      await this.store.markPublished(record.event.id);
      return true;
    } catch (error) {
      await this.handleMarkFailure(record, error);
      return false;
    }
  }

  /**
   * The event is already on the bus; only the bookkeeping failed. Retrying
   * republishes it, so the retry is bounded: after `maxMarkAttempts` the record
   * is quarantined, which stops the duplicates and unblocks everything queued
   * behind it.
   */
  private async handleMarkFailure(record: OutboxRecord, error: unknown): Promise<void> {
    const attempts = await this.store.recordMarkFailure(record.event.id);
    const context = {
      eventId: record.event.id,
      correlationId: record.event.correlationId,
      attempts,
      error: message(error),
    };

    if (attempts < this.maxMarkAttempts) {
      this.logger.error("outbox mark failed — event WAS published, will re-publish next tick", context);
      return;
    }

    await this.store.quarantine(record.event.id, `mark failed ${attempts}x: ${message(error)}`);
    this.logger.error("outbox record quarantined — published but cannot be marked", context);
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

function message(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
