import { parseDomainEvent, type DomainEvent, type EventType } from "@ordersys/contracts";
import type { Logger } from "./logger.js";

export type EventHandler = (event: DomainEvent) => Promise<void>;

/**
 * The port every service talks to. Nothing above this interface knows whether
 * messages travel through memory, NATS, or SNS/SQS — see ADR 0003.
 */
export interface Broker {
  publish(event: DomainEvent): Promise<void>;
  subscribe(consumer: string, types: readonly EventType[], handler: EventHandler): Promise<void>;
  close(): Promise<void>;
}

export interface RetryPolicy {
  maxAttempts: number;
  baseDelayMs: number;
}

const DEFAULT_RETRY: RetryPolicy = { maxAttempts: 3, baseDelayMs: 25 };

interface Subscription {
  consumer: string;
  types: ReadonlySet<EventType>;
  handler: EventHandler;
}

export interface DeadLetter {
  event: DomainEvent;
  consumer: string;
  error: string;
  attempts: number;
}

/**
 * In-process broker. Real delivery semantics (per-consumer fan-out, bounded
 * retry with backoff, dead-lettering) without any infrastructure — so the
 * system runs and is testable with `npm run dev` and nothing installed.
 *
 * Delivery is at-least-once, exactly as the production brokers are: a handler
 * that throws is retried, so consumers must be idempotent regardless of which
 * adapter is wired in.
 */
export class InMemoryBroker implements Broker {
  private readonly subscriptions: Subscription[] = [];
  private readonly inflight = new Set<Promise<void>>();
  private readonly retry: RetryPolicy;
  readonly deadLetters: DeadLetter[] = [];

  constructor(
    private readonly logger: Logger,
    retry: Partial<RetryPolicy> = {},
  ) {
    this.retry = { ...DEFAULT_RETRY, ...retry };
  }

  async publish(event: DomainEvent): Promise<void> {
    // Round-trip through the schema so a producer bug surfaces here, at the
    // boundary, rather than inside an unrelated consumer later.
    const validated = parseDomainEvent(JSON.parse(JSON.stringify(event)));

    const targets = this.subscriptions.filter((s) => s.types.has(validated.type));
    this.logger.info("event published", {
      eventId: validated.id,
      eventType: validated.type,
      correlationId: validated.correlationId,
      consumers: targets.length,
    });

    for (const subscription of targets) {
      // Deliberately not awaited: publishing must not block on consumers.
      // Tracked in `inflight` so `drain()` can await quiescence in tests.
      const task = this.deliver(subscription, validated).finally(() => {
        this.inflight.delete(task);
      });
      this.inflight.add(task);
    }
  }

  async subscribe(consumer: string, types: readonly EventType[], handler: EventHandler): Promise<void> {
    this.subscriptions.push({ consumer, types: new Set(types), handler });
    this.logger.info("consumer subscribed", { consumer, types: [...types] });
  }

  private async deliver(subscription: Subscription, event: DomainEvent): Promise<void> {
    for (let attempt = 1; attempt <= this.retry.maxAttempts; attempt++) {
      try {
        await subscription.handler(event);
        return;
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);

        if (attempt === this.retry.maxAttempts) {
          // Give up and park it. A poison message must never block the stream
          // for every other order — see docs/failure-modes.md.
          this.deadLetters.push({ event, consumer: subscription.consumer, error: message, attempts: attempt });
          this.logger.error("dead-lettered after exhausting retries", {
            consumer: subscription.consumer,
            eventId: event.id,
            eventType: event.type,
            correlationId: event.correlationId,
            attempts: attempt,
            error: message,
          });
          return;
        }

        this.logger.warn("handler failed, retrying", {
          consumer: subscription.consumer,
          eventId: event.id,
          correlationId: event.correlationId,
          attempt,
          error: message,
        });
        await sleep(this.retry.baseDelayMs * 2 ** (attempt - 1));
      }
    }
  }

  /** Await delivery of everything published so far. Test affordance, not production API. */
  async drain(): Promise<void> {
    while (this.inflight.size > 0) {
      await Promise.all([...this.inflight]);
    }
  }

  async close(): Promise<void> {
    await this.drain();
    this.subscriptions.length = 0;
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
