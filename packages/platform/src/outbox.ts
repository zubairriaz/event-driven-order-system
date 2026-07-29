import type { DomainEvent } from "@ordersys/contracts";
import type { Broker } from "./broker.js";
import { errorMessage } from "./errors.js";
import type { Logger } from "./logger.js";

/**
 * Transactional outbox — see docs/adr/0004-transactional-outbox.md.
 *
 * A service must both save state and publish an event. Those are two systems,
 * so a crash between them loses one of the two, silently. Instead, the event is
 * written into an outbox table in the *same transaction* as the state change,
 * and a relay publishes it afterwards.
 */
export interface OutboxRecord {
  event: DomainEvent;
  publishedAt: string | null;
  /** Publishes that succeeded but whose bookkeeping write then failed. */
  markAttempts: number;
  /** Set once a record is parked and no longer relayed. */
  quarantinedAt: string | null;
  quarantineReason: string | null;
}

export interface OutboxStore {
  /** Must run inside the same transaction as the caller's state change. */
  enqueue(event: DomainEvent): Promise<void>;
  /** Unpublished, non-quarantined records, oldest first. */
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
    const isPending = (r: OutboxRecord): boolean => r.publishedAt === null && r.quarantinedAt === null;
    return [...this.records.values()].filter(isPending).slice(0, limit);
  }

  async markPublished(eventId: string): Promise<void> {
    const record = this.records.get(eventId);
    if (record) record.publishedAt = new Date().toISOString();
  }

  async recordMarkFailure(eventId: string): Promise<number> {
    const record = this.records.get(eventId);
    if (!record) return 0;
    return ++record.markAttempts;
  }

  async quarantine(eventId: string, reason: string): Promise<void> {
    const record = this.records.get(eventId);
    if (!record) return;
    record.quarantinedAt = new Date().toISOString();
    record.quarantineReason = reason;
  }

  async quarantined(): Promise<OutboxRecord[]> {
    return [...this.records.values()].filter((r) => r.quarantinedAt !== null);
  }

  get size(): number {
    return this.records.size;
  }
}

export interface OutboxRelayOptions {
  batchSize?: number;
  /**
   * How many times a record may be published-but-not-marked before it is
   * quarantined. Without a ceiling, one un-markable row republishes on every
   * tick forever while blocking everything behind it.
   */
  maxMarkAttempts?: number;
}

/** Polls the outbox and publishes to the broker. */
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
   * Publish one batch. Returns how many records were fully handled.
   *
   * On failure we stop rather than skip — advancing past a stuck record would
   * reorder the stream for every consumer downstream.
   */
  async drainOnce(): Promise<number> {
    const batch = await this.store.pendingBatch(this.batchSize);
    let published = 0;

    for (const record of batch) {
      if (!(await this.sendToBroker(record))) break;
      if (!(await this.markSent(record))) break;
      published++;
    }

    return published;
  }

  /** Returns false if the broker is unavailable. */
  private async sendToBroker(record: OutboxRecord): Promise<boolean> {
    try {
      await this.broker.publish(record.event);
      return true;
    } catch (error) {
      this.logger.error("broker publish failed, will retry next tick", {
        eventId: record.event.id,
        correlationId: record.event.correlationId,
        error: errorMessage(error),
      });
      return false;
    }
  }

  /**
   * Record that the event was sent. Returns false if that write failed.
   *
   * Publishing and marking fail for different reasons, so they are handled
   * separately — one shared catch would log "publish failed" for a database
   * fault and send on-call to inspect a healthy broker.
   *
   * The event is already on the bus at this point, so retrying republishes it.
   * That makes the retry bounded: past the ceiling the record is quarantined,
   * which stops the duplicates and unblocks the queue.
   */
  private async markSent(record: OutboxRecord): Promise<boolean> {
    try {
      await this.store.markPublished(record.event.id);
      return true;
    } catch (error) {
      const attempts = await this.store.recordMarkFailure(record.event.id);
      const context = {
        eventId: record.event.id,
        correlationId: record.event.correlationId,
        attempts,
        error: errorMessage(error),
      };

      if (attempts < this.maxMarkAttempts) {
        this.logger.error("outbox mark failed — event WAS published, will re-publish next tick", context);
      } else {
        await this.store.quarantine(record.event.id, `mark failed ${attempts}x: ${errorMessage(error)}`);
        this.logger.error("outbox record quarantined — published but cannot be marked", context);
      }

      return false;
    }
  }

  start(intervalMs = 200): void {
    this.timer = setInterval(() => void this.drainOnce(), intervalMs);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
  }
}
