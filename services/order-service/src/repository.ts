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

/** The three things you can do inside a transaction. */
export interface OrderTransaction {
  save(order: Order): void;
  emit(event: DomainEvent): void;
  get(orderId: string): Order | undefined;
}

export interface OrderRepository {
  /**
   * Run a unit of work. Orders saved and events emitted inside it are written
   * together, or not at all.
   *
   * This is the only way to write, which is what makes the outbox pattern hold:
   * there is no method that saves an order without its event, or emits an event
   * without its order.
   */
  transact<T>(work: (tx: OrderTransaction) => Promise<T>): Promise<T>;
  findById(orderId: string): Promise<Order | undefined>;
  all(): Promise<Order[]>;
}

/**
 * In-memory implementation.
 *
 * A Postgres version implements the same interface: `transact` becomes
 * BEGIN/COMMIT, and `emit` inserts into an `outbox` table inside that same
 * transaction. No service code changes when you swap them.
 */
export class InMemoryOrderRepository implements OrderRepository {
  private readonly orders = new Map<string, Order>();

  constructor(private readonly outbox: OutboxStore) {}

  async transact<T>(work: (tx: OrderTransaction) => Promise<T>): Promise<T> {
    // Writes are collected here first and applied only at the end.
    const newOrders = new Map<string, Order>();
    const newEvents: DomainEvent[] = [];

    const tx: OrderTransaction = {
      save: (order) => void newOrders.set(order.id, clone(order)),
      emit: (event) => void newEvents.push(event),
      // Read your own writes first, then committed state — otherwise a save
      // followed by a get in the same transaction would return stale data.
      get: (orderId) => {
        const order = newOrders.get(orderId) ?? this.orders.get(orderId);
        return order ? clone(order) : undefined;
      },
    };

    // If `work` throws, execution stops here and nothing below runs — so
    // neither the orders nor their events are written.
    const result = await work(tx);

    for (const order of newOrders.values()) this.orders.set(order.id, order);
    for (const event of newEvents) await this.outbox.enqueue(event);

    return result;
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
