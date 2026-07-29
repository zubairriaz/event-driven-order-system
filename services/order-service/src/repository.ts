import type { DomainEvent, OrderLine } from "@ordersys/contracts";
import type { OutboxStore, TransactionalRepository } from "@ordersys/platform";

export type OrderStatus = "pending" | "confirmed" | "cancelled";

export interface Order {
  id: string;
  customerId: string;
  lines: OrderLine[];
  status: OrderStatus;
  cancellationReason?: string;
}

/**
 * Stores orders and enqueues their events atomically.
 *
 * `transact(order, event)` is the only write path — see the interface it
 * implements in @ordersys/platform.
 */
export interface OrderRepository extends TransactionalRepository<Order> {
  findById(orderId: string): Promise<Order | undefined>;
  all(): Promise<Order[]>;
}

/**
 * In-memory implementation.
 *
 * A Postgres version implements the same interface: `transact` becomes one
 * BEGIN/COMMIT that both upserts the order and inserts the event into an
 * `outbox` table. No service code changes when you swap them.
 */
export class InMemoryOrderRepository implements OrderRepository {
  private readonly orders = new Map<string, Order>();

  constructor(private readonly outbox: OutboxStore) {}

  async transact(order: Order, event: DomainEvent): Promise<void> {
    // In a real database these two writes share one transaction. Here the Map
    // write is synchronous and cannot fail, so writing the order first and
    // enqueueing the event second is equivalent.
    this.orders.set(order.id, clone(order));
    await this.outbox.enqueue(event);
  }

  async findById(orderId: string): Promise<Order | undefined> {
    const order = this.orders.get(orderId);
    return order ? clone(order) : undefined;
  }

  async all(): Promise<Order[]> {
    return [...this.orders.values()].map(clone);
  }
}

/** Copy on the way in and out, so callers can never mutate stored state. */
function clone(order: Order): Order {
  return structuredClone(order);
}
