import { createEvent, type DomainEvent, type OrderLine } from "@ordersys/contracts";
import { idempotent, type Broker, type Logger, type ProcessedEventStore } from "@ordersys/platform";

const CONSUMER = "inventory-service";

export interface StockStore {
  /**
   * Atomically reserve every line or none. Partial reservation would strand
   * stock against an order that is about to be rejected anyway.
   */
  tryReserveAll(lines: readonly OrderLine[]): Promise<ReserveOutcome>;
  available(sku: string): Promise<number | undefined>;
}

export type ReserveOutcome =
  | { ok: true; reservationId: string }
  | { ok: false; reason: "insufficient_stock" | "unknown_sku"; sku: string };

export class InMemoryStockStore implements StockStore {
  private readonly stock: Map<string, number>;

  constructor(initial: Record<string, number>) {
    this.stock = new Map(Object.entries(initial));
  }

  async tryReserveAll(lines: readonly OrderLine[]): Promise<ReserveOutcome> {
    // Check everything before mutating anything — otherwise a failure on the
    // third line leaves the first two decremented.
    for (const line of lines) {
      const available = this.stock.get(line.sku);
      if (available === undefined) return { ok: false, reason: "unknown_sku", sku: line.sku };
      if (available < line.quantity) {
        return { ok: false, reason: "insufficient_stock", sku: line.sku };
      }
    }

    for (const line of lines) {
      this.stock.set(line.sku, (this.stock.get(line.sku) ?? 0) - line.quantity);
    }

    return { ok: true, reservationId: crypto.randomUUID() };
  }

  async available(sku: string): Promise<number | undefined> {
    return this.stock.get(sku);
  }
}

export interface InventoryServiceDeps {
  stock: StockStore;
  broker: Broker;
  processedEvents: ProcessedEventStore;
  logger: Logger;
}

/**
 * Reacts to placed orders by attempting a reservation, then reports the result.
 * It has no opinion about what an order *is* — it only knows SKUs and counts.
 */
export class InventoryService {
  constructor(private readonly deps: InventoryServiceDeps) {}

  async start(): Promise<void> {
    const { broker, processedEvents, logger } = this.deps;

    await broker.subscribe(
      CONSUMER,
      ["order.placed"],
      idempotent(CONSUMER, processedEvents, logger, (event) => this.handle(event)),
    );
  }

  private async handle(event: DomainEvent): Promise<void> {
    if (event.type !== "order.placed") {
      throw new Error(`inventory-service received unexpected event: ${event.type}`);
    }

    const { orderId, lines } = event.payload;
    const outcome = await this.deps.stock.tryReserveAll(lines);

    if (outcome.ok) {
      this.deps.logger.info("stock reserved", {
        orderId,
        correlationId: event.correlationId,
        reservationId: outcome.reservationId,
      });
      await this.deps.broker.publish(
        createEvent({
          type: "inventory.stock_reserved",
          correlationId: event.correlationId,
          payload: { orderId, reservationId: outcome.reservationId },
        }),
      );
      return;
    }

    this.deps.logger.warn("stock reservation rejected", {
      orderId,
      correlationId: event.correlationId,
      reason: outcome.reason,
      sku: outcome.sku,
    });
    await this.deps.broker.publish(
      createEvent({
        type: "inventory.stock_rejected",
        correlationId: event.correlationId,
        payload: { orderId, reason: outcome.reason, sku: outcome.sku },
      }),
    );
  }
}
