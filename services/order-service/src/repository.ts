import type { DomainEvent, OrderLine } from "@ordersys/contracts";
import type { OutboxStore } from "@ordersys/platform";

export type OrderStatus = "pending" | "confirmed" | "cancelled";

export interface Order {
  id: string;
  customerId: string;
  lines: OrderLine[];
  status: OrderStatus;
  cancellationReason?: string;
}

export interface OrderRepository {
  /**
   * Persist state changes and enqueue outbox events as one unit.
   *
   * This signature is the whole point of the outbox pattern: a caller cannot
   * save an order without its event, or emit an event without the order,
   * because there is no API to do either separately.
   */
  transact<T>(work: (tx: OrderTransaction) => Promise<T>): Promise<T>;
  findById(orderId: string): Promise<Order | undefined>;
  all(): Promise<Order[]>;
}

export interface OrderTransaction {
  save(order: Order): void;
  get(orderId: string): Order | undefined;
  emit(event: DomainEvent): void;
}

/**
 * In-memory implementation. A Postgres adapter implements the same interface —
 * `transact` maps to BEGIN/COMMIT and `emit` inserts into an `outbox` table in
 * that same transaction. Nothing above this file changes when you swap them.
 */
export class InMemoryOrderRepository implements OrderRepository {
  private readonly orders = new Map<string, Order>();

  constructor(private readonly outbox: OutboxStore) {}

  async transact<T>(work: (tx: OrderTransaction) => Promise<T>): Promise<T> {
    // Staged writes: nothing is visible until the unit of work succeeds, so a
    // thrown error leaves neither the order nor its event behind.
    const stagedOrders = new Map<string, Order>();
    const stagedEvents: DomainEvent[] = [];

    const tx: OrderTransaction = {
      save: (order) => stagedOrders.set(order.id, structuredClone(order)),
      get: (orderId) => {
        const staged = stagedOrders.get(orderId);
        if (staged) return structuredClone(staged);
        const committed = this.orders.get(orderId);
        return committed ? structuredClone(committed) : undefined;
      },
      emit: (event) => stagedEvents.push(event),
    };

    const result = await work(tx);

    for (const [id, order] of stagedOrders) this.orders.set(id, order);
    for (const event of stagedEvents) await this.outbox.enqueue(event);

    return result;
  }

  async findById(orderId: string): Promise<Order | undefined> {
    const order = this.orders.get(orderId);
    return order ? structuredClone(order) : undefined;
  }

  async all(): Promise<Order[]> {
    return [...this.orders.values()].map((order) => structuredClone(order));
  }
}
