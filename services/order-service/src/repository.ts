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
/** Writes buffered inside one `transact` call, applied only if it completes. */
class StagedWrites {
  readonly orders = new Map<string, Order>();
  readonly events: DomainEvent[] = [];
}

export class InMemoryOrderRepository implements OrderRepository {
  private readonly orders = new Map<string, Order>();

  constructor(private readonly outbox: OutboxStore) {}

  async transact<T>(work: (tx: OrderTransaction) => Promise<T>): Promise<T> {
    const staged = new StagedWrites();

    // If `work` throws, we never reach the commit below — so neither the order
    // nor its event is left behind. That is the atomicity the outbox needs.
    const result = await work(this.openTransaction(staged));

    this.commit(staged);
    await this.enqueueEvents(staged);

    return result;
  }

  private openTransaction(staged: StagedWrites): OrderTransaction {
    return {
      save: (order) => staged.orders.set(order.id, structuredClone(order)),
      emit: (event) => staged.events.push(event),
      // Reads see this transaction's own uncommitted writes first, then
      // committed state — otherwise a save followed by a get in the same unit
      // of work would return stale data.
      get: (orderId) => {
        const order = staged.orders.get(orderId) ?? this.orders.get(orderId);
        return order ? structuredClone(order) : undefined;
      },
    };
  }

  private commit(staged: StagedWrites): void {
    for (const [id, order] of staged.orders) this.orders.set(id, order);
  }

  private async enqueueEvents(staged: StagedWrites): Promise<void> {
    for (const event of staged.events) await this.outbox.enqueue(event);
  }

  async findById(orderId: string): Promise<Order | undefined> {
    const order = this.orders.get(orderId);
    return order ? structuredClone(order) : undefined;
  }

  async all(): Promise<Order[]> {
    return [...this.orders.values()].map((order) => structuredClone(order));
  }
}
