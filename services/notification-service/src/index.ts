import type { DomainEvent } from "@ordersys/contracts";
import { idempotent, type Broker, type Logger, type ProcessedEventStore } from "@ordersys/platform";

const CONSUMER = "notification-service";

export interface Notification {
  orderId: string;
  channel: "email";
  subject: string;
  correlationId: string;
}

export interface NotificationSink {
  send(notification: Notification): Promise<void>;
}

/** Records instead of sending. A real adapter would call SES, Twilio, etc. */
export class RecordingNotificationSink implements NotificationSink {
  readonly sent: Notification[] = [];

  async send(notification: Notification): Promise<void> {
    this.sent.push(notification);
  }
}

export interface NotificationServiceDeps {
  sink: NotificationSink;
  broker: Broker;
  processedEvents: ProcessedEventStore;
  logger: Logger;
}

/**
 * Pure consumer — subscribes to terminal order events and notifies the customer.
 *
 * Adding it required no change to order-service or inventory-service. That is
 * the property event-driven design is bought for; if adding a consumer meant
 * editing a producer, the architecture would not be earning its complexity.
 */
export class NotificationService {
  constructor(private readonly deps: NotificationServiceDeps) {}

  async start(): Promise<void> {
    const { broker, processedEvents, logger } = this.deps;

    await broker.subscribe(
      CONSUMER,
      ["order.confirmed", "order.cancelled"],
      idempotent(CONSUMER, processedEvents, logger, (event) => this.handle(event)),
    );
  }

  private async handle(event: DomainEvent): Promise<void> {
    switch (event.type) {
      case "order.confirmed":
        await this.deps.sink.send({
          orderId: event.payload.orderId,
          channel: "email",
          subject: "Your order is confirmed",
          correlationId: event.correlationId,
        });
        break;
      case "order.cancelled":
        await this.deps.sink.send({
          orderId: event.payload.orderId,
          channel: "email",
          subject: `Your order could not be completed: ${event.payload.reason}`,
          correlationId: event.correlationId,
        });
        break;
      default:
        throw new Error(`notification-service received unexpected event: ${event.type}`);
    }

    this.deps.logger.info("notification sent", {
      orderId: event.payload.orderId,
      eventType: event.type,
      correlationId: event.correlationId,
    });
  }
}
