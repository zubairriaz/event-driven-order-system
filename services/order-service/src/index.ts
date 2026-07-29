import { createEvent, type OrderLine, type DomainEvent } from "@ordersys/contracts";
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
 * Owns the order lifecycle. It never calls inventory directly — it states that
 * an order was placed and reacts to what inventory says back. See ADR 0002.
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

  /** Accepts an order. Returns once it is durably recorded, not once it is confirmed. */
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
        return this.confirm(event.payload.orderId, event.correlationId);
      case "inventory.stock_rejected":
        return this.cancel(event.payload.orderId, event.correlationId, event.payload.reason);
      default:
        // Subscribed to two types; anything else means the subscription and
        // this switch have drifted apart.
        throw new Error(`order-service received unexpected event: ${event.type}`);
    }
  }

  private async confirm(orderId: string, correlationId: string): Promise<void> {
    await this.deps.repository.transact(async (tx) => {
      const order = tx.get(orderId);
      if (!order) throw new Error(`order not found: ${orderId}`);

      // Terminal states are absorbing. A replayed reservation must not resurrect
      // an order the customer already cancelled.
      if (order.status !== "pending") {
        this.deps.logger.warn("ignoring confirmation for non-pending order", {
          orderId,
          correlationId,
          status: order.status,
        });
        return;
      }

      tx.save({ ...order, status: "confirmed" });
      tx.emit(createEvent({ type: "order.confirmed", correlationId, payload: { orderId } }));
      this.deps.logger.info("order confirmed", { orderId, correlationId });
    });
  }

  private async cancel(orderId: string, correlationId: string, reason: string): Promise<void> {
    await this.deps.repository.transact(async (tx) => {
      const order = tx.get(orderId);
      if (!order) throw new Error(`order not found: ${orderId}`);

      if (order.status !== "pending") {
        this.deps.logger.warn("ignoring cancellation for non-pending order", {
          orderId,
          correlationId,
          status: order.status,
        });
        return;
      }

      tx.save({ ...order, status: "cancelled", cancellationReason: reason });
      tx.emit(createEvent({ type: "order.cancelled", correlationId, payload: { orderId, reason } }));
      this.deps.logger.info("order cancelled", { orderId, correlationId, reason });
    });
  }
}
