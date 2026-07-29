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
 * Every service is constructed with interfaces, so this one file decides
 * whether the system runs on in-memory adapters or real infrastructure. The
 * services themselves contain no wiring and no environment lookups.
 */
export interface SystemOptions {
  initialStock?: Record<string, number>;
  /** Quiet logs during tests. */
  silent?: boolean;
}

export interface System {
  orders: OrderService;
  orderRepository: InMemoryOrderRepository;
  broker: InMemoryBroker;
  outbox: InMemoryOutboxStore;
  relay: OutboxRelay;
  notifications: RecordingNotificationSink;
  /** Push the system to quiescence: drain the outbox, then in-flight handlers. */
  settle(): Promise<void>;
  stop(): Promise<void>;
}

const silentLogger: Logger = {
  info: () => {},
  warn: () => {},
  error: () => {},
  child: () => silentLogger,
};

export async function buildSystem(options: SystemOptions = {}): Promise<System> {
  const logger = options.silent ? silentLogger : createLogger("system");

  const broker = new InMemoryBroker(options.silent ? silentLogger : createLogger("broker"));
  const outbox = new InMemoryOutboxStore();
  const processedEvents = new InMemoryProcessedEventStore();

  const orderRepository = new InMemoryOrderRepository(outbox);
  const relay = new OutboxRelay(outbox, broker, logger);

  const orders = new OrderService({
    repository: orderRepository,
    broker,
    processedEvents,
    logger: options.silent ? silentLogger : createLogger("order-service"),
  });

  const inventory = new InventoryService({
    stock: new InMemoryStockStore(options.initialStock ?? { "SKU-BLUE": 10, "SKU-RED": 1 }),
    broker,
    processedEvents,
    logger: options.silent ? silentLogger : createLogger("inventory-service"),
  });

  const notifications = new RecordingNotificationSink();
  const notificationService = new NotificationService({
    sink: notifications,
    broker,
    processedEvents,
    logger: options.silent ? silentLogger : createLogger("notification-service"),
  });

  await orders.start();
  await inventory.start();
  await notificationService.start();

  const settle = async (): Promise<void> => {
    // Draining once is not enough: relaying an event triggers handlers that
    // enqueue further events. Loop until nothing new appears *and* the outbox
    // is empty — a publish whose mark failed reports zero progress while still
    // leaving work behind, so `published === 0` alone is not quiescence.
    for (let pass = 0; pass < 20; pass++) {
      const published = await relay.drainOnce();
      await broker.drain();
      const stillPending = await outbox.pendingBatch(1);
      if (published === 0 && stillPending.length === 0) return;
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
