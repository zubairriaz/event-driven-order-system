import {
  InMemoryBroker,
  InMemoryOutboxStore,
  InMemoryProcessedEventStore,
  OutboxRelay,
  createLogger,
  type Logger,
} from "@ordersys/platform";
import { InMemoryOrderRepository, OrderService } from "@ordersys/order-service";
import { InMemoryStockStore, InventoryService } from "@ordersys/inventory-service";
import { NotificationService, RecordingNotificationSink } from "@ordersys/notification-service";

/**
 * Composition root.
 *
 * Every service is constructed from interfaces, so this one file decides
 * whether the system runs on in-memory adapters or real infrastructure. The
 * services themselves contain no wiring and read no environment variables.
 */
export interface SystemOptions {
  initialStock?: Record<string, number>;
  /** Suppress logs during tests. */
  silent?: boolean;
}

export interface System {
  orders: OrderService;
  orderRepository: InMemoryOrderRepository;
  broker: InMemoryBroker;
  outbox: InMemoryOutboxStore;
  relay: OutboxRelay;
  notifications: RecordingNotificationSink;
  /** Run until no work remains: drain the outbox, then in-flight handlers. */
  settle(): Promise<void>;
  stop(): Promise<void>;
}

const DEFAULT_STOCK = { "SKU-BLUE": 10, "SKU-RED": 1 };

/** Enough passes to finish any real chain; beyond that something is looping. */
const MAX_SETTLE_PASSES = 20;

const silentLogger: Logger = {
  info: () => {},
  warn: () => {},
  error: () => {},
  child: () => silentLogger,
};

export async function buildSystem(options: SystemOptions = {}): Promise<System> {
  const loggerFor = (name: string): Logger => (options.silent ? silentLogger : createLogger(name));

  const broker = new InMemoryBroker(loggerFor("broker"));
  const outbox = new InMemoryOutboxStore();
  const processedEvents = new InMemoryProcessedEventStore();
  const orderRepository = new InMemoryOrderRepository(outbox);
  const relay = new OutboxRelay(outbox, broker, loggerFor("outbox-relay"));

  const orders = new OrderService({
    repository: orderRepository,
    broker,
    processedEvents,
    logger: loggerFor("order-service"),
  });

  const inventory = new InventoryService({
    stock: new InMemoryStockStore(options.initialStock ?? DEFAULT_STOCK),
    broker,
    processedEvents,
    logger: loggerFor("inventory-service"),
  });

  const notifications = new RecordingNotificationSink();
  const notificationService = new NotificationService({
    sink: notifications,
    broker,
    processedEvents,
    logger: loggerFor("notification-service"),
  });

  await orders.start();
  await inventory.start();
  await notificationService.start();

  /**
   * One drain is not enough: relaying an event triggers handlers that emit
   * further events. Loop until nothing was published *and* the outbox is empty
   * — a publish whose mark failed reports zero progress while still leaving
   * work behind, so a zero count alone does not mean quiescence.
   */
  const settle = async (): Promise<void> => {
    for (let pass = 0; pass < MAX_SETTLE_PASSES; pass++) {
      const published = await relay.drainOnce();
      await broker.drain();

      const pending = await outbox.pendingBatch(1);
      if (published === 0 && pending.length === 0) return;
    }

    throw new Error("system did not settle — probable event cycle or stuck outbox record");
  };

  return {
    orders,
    orderRepository,
    broker,
    outbox,
    relay,
    notifications,
    settle,
    stop: async () => {
      relay.stop();
      await broker.close();
    },
  };
}
