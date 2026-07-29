import { createEvent, type DomainEvent, type OrderLine } from "@ordersys/contracts";
import { idempotent, type Broker, type Logger, type ProcessedEventStore } from "@ordersys/platform";
import type { Order, OrderRepository } from "./repository.js";

export { InMemoryOrderRepository } from "./repository.js";
export type { Order, OrderRepository, OrderStatus, OrderTransaction } from "./repository.js";

const CONSUMER = "order-service";

export interface PlaceOrderCommand {
  customerId: string;
  lines: OrderLine[];
  correlationId?: string;
}

export interface OrderServiceDeps {
  repository: OrderRepository;
  broker: Broker;
  processedEvents: ProcessedEventStore;
  logger: Logger;
}

/**
 * Owns the order lifecycle: pending → confirmed | cancelled.
 *
 * It never calls inventory directly. It states that an order was placed, and
 * reacts to whatever inventory says back.
 */
export class OrderService {
  constructor(private readonly deps: OrderServiceDeps) {}

  async start(): Promise<void> {
    const { broker, processedEvents, logger } = this.deps;

    await broker.subscribe(
      CONSUMER,
      ["inventory.stock_reserved", "inventory.stock_rejected"],
      idempotent(CONSUMER, processedEvents, logger, (event) => this.handle(event)),
    );
  }

  /** Accepts an order. Returns once it is durably recorded, not once confirmed. */
  async placeOrder(command: PlaceOrderCommand): Promise<Order> {
    const orderId = crypto.randomUUID();
    const correlationId = command.correlationId ?? crypto.randomUUID();

    return this.deps.repository.transact(async (tx) => {
      const order: Order = {
        id: orderId,
        customerId: command.customerId,
        lines: command.lines,
        status: "pending",
      };

      tx.save(order);
      tx.emit(
        createEvent({
          type: "order.placed",
          correlationId,
          payload: { orderId, customerId: command.customerId, lines: command.lines },
        }),
      );

      this.deps.logger.info("order placed", { orderId, correlationId });
      return order;
    });
  }

  private async handle(event: DomainEvent): Promise<void> {
    switch (event.type) {
      case "inventory.stock_reserved":
        return this.settle(event.payload.orderId, event.correlationId, "confirmed");
      case "inventory.stock_rejected":
        return this.settle(event.payload.orderId, event.correlationId, "cancelled", event.payload.reason);
      default:
        // Subscribed to two types, so anything else means the subscription and
        // this switch have drifted apart.
        throw new Error(`order-service received unexpected event: ${event.type}`);
    }
  }

  /**
   * Move a pending order to a terminal state and announce it.
   *
   * Terminal states are absorbing: a replayed reservation must not resurrect an
   * order the customer already cancelled.
   */
  private async settle(
    orderId: string,
    correlationId: string,
    status: "confirmed" | "cancelled",
    reason?: string,
  ): Promise<void> {
    await this.deps.repository.transact(async (tx) => {
      const order = tx.get(orderId);
      if (!order) throw new Error(`order not found: ${orderId}`);

      if (order.status !== "pending") {
        this.deps.logger.warn("ignoring event for order that is already settled", {
          orderId,
          correlationId,
          currentStatus: order.status,
        });
        return;
      }

      tx.save(reason ? { ...order, status, cancellationReason: reason } : { ...order, status });
      tx.emit(
        status === "confirmed"
          ? createEvent({ type: "order.confirmed", correlationId, payload: { orderId } })
          : createEvent({
              type: "order.cancelled",
              correlationId,
              payload: { orderId, reason: reason ?? "unspecified" },
            }),
      );

      this.deps.logger.info(`order ${status}`, { orderId, correlationId, reason });
    });
  }
}
