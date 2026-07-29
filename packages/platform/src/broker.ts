import { parseDomainEvent, type DomainEvent, type EventType } from "@ordersys/contracts";
import { errorMessage } from "./errors.js";
import type { Logger } from "./logger.js";

export type EventHandler = (event: DomainEvent) => Promise<void>;

/**
 * The port every service talks to. Nothing above this interface knows whether
 * messages travel through memory, NATS, or SNS/SQS.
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

export interface DeadLetter {
  event: DomainEvent;
  consumer: string;
  error: string;
  attempts: number;
}

interface Subscription {
  consumer: string;
  types: ReadonlySet<EventType>;
  handler: EventHandler;
}

const DEFAULT_RETRY: RetryPolicy = { maxAttempts: 3, baseDelayMs: 25 };

/**
 * In-process broker with the delivery semantics of a real one: per-consumer
 * fan-out, bounded retry with backoff, and dead-lettering — but no
 * infrastructure, so `npm run dev` works with nothing installed.
 *
 * Delivery is at-least-once, exactly like the production adapters. A handler
 * that throws is retried, so consumers must be idempotent either way.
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

  async subscribe(consumer: string, types: readonly EventType[], handler: EventHandler): Promise<void> {
    this.subscriptions.push({ consumer, types: new Set(types), handler });
    this.logger.info("consumer subscribed", { consumer, types: [...types] });
  }

  async publish(event: DomainEvent): Promise<void> {
    // Round-trip through the schema so a producer bug surfaces here, at the
    // boundary, instead of inside an unrelated consumer later.
    const validated = parseDomainEvent(JSON.parse(JSON.stringify(event)));
    const targets = this.subscriptions.filter((s) => s.types.has(validated.type));

    this.logger.info("event published", {
      eventId: validated.id,
      eventType: validated.type,
      correlationId: validated.correlationId,
      consumers: targets.length,
    });

    // Not awaited: publishing must not block on consumers. Tracked so that
    // `drain()` can wait for quiescence in tests.
    for (const target of targets) {
      const delivery = this.deliver(target, validated);
      this.inflight.add(delivery);
      void delivery.finally(() => this.inflight.delete(delivery));
    }
  }

  /** Deliver to one consumer, retrying with backoff before dead-lettering. */
  private async deliver(subscription: Subscription, event: DomainEvent): Promise<void> {
    for (let attempt = 1; attempt <= this.retry.maxAttempts; attempt++) {
      try {
        await subscription.handler(event);
        return;
      } catch (error) {
        const isLastAttempt = attempt === this.retry.maxAttempts;
        const context = {
          consumer: subscription.consumer,
          eventId: event.id,
          eventType: event.type,
          correlationId: event.correlationId,
          attempt,
          error: errorMessage(error),
        };

        if (isLastAttempt) {
          // Park it. A poison message must never block the stream for every
          // other order.
          this.deadLetters.push({
            event,
            consumer: subscription.consumer,
            error: errorMessage(error),
            attempts: attempt,
          });
          this.logger.error("dead-lettered after exhausting retries", context);
          return;
        }

        this.logger.warn("handler failed, retrying", context);
        await sleep(this.retry.baseDelayMs * 2 ** (attempt - 1));
      }
    }
  }

  /** Wait for everything published so far to finish. Test affordance. */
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
