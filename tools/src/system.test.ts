import assert from "node:assert/strict";
import { test } from "node:test";
import { createEvent } from "@ordersys/contracts";
import {
  InMemoryBroker,
  InMemoryOutboxStore,
  OutboxRelay,
  createLogger,
  type Logger,
} from "@ordersys/platform";
import { buildSystem } from "./system.js";

const quietLogger: Logger = {
  info: () => {},
  warn: () => {},
  error: () => {},
  child: () => quietLogger,
};

/**
 * These tests assert the architectural properties the README claims — the
 * saga outcomes, idempotent consumption, and atomic outbox writes. They need
 * no infrastructure because every adapter has an in-memory implementation.
 */

test("sufficient stock confirms the order and notifies the customer", async () => {
  const system = await buildSystem({ silent: true, initialStock: { "SKU-BLUE": 10 } });

  const order = await system.orders.placeOrder({
    customerId: "cust-1",
    lines: [{ sku: "SKU-BLUE", quantity: 2 }],
  });
  await system.settle();

  const stored = await system.orderRepository.findById(order.id);
  assert.equal(stored?.status, "confirmed");
  assert.equal(system.notifications.sent.length, 1);
  assert.equal(system.notifications.sent[0]?.subject, "Your order is confirmed");
  assert.equal(system.broker.deadLetters.length, 0);

  await system.stop();
});

test("insufficient stock cancels the order with a reason", async () => {
  const system = await buildSystem({ silent: true, initialStock: { "SKU-RED": 1 } });

  const order = await system.orders.placeOrder({
    customerId: "cust-2",
    lines: [{ sku: "SKU-RED", quantity: 5 }],
  });
  await system.settle();

  const stored = await system.orderRepository.findById(order.id);
  assert.equal(stored?.status, "cancelled");
  assert.equal(stored?.cancellationReason, "insufficient_stock");

  await system.stop();
});

test("an unknown SKU cancels rather than crashing the consumer", async () => {
  const system = await buildSystem({ silent: true, initialStock: { "SKU-BLUE": 10 } });

  const order = await system.orders.placeOrder({
    customerId: "cust-3",
    lines: [{ sku: "SKU-DOES-NOT-EXIST", quantity: 1 }],
  });
  await system.settle();

  const stored = await system.orderRepository.findById(order.id);
  assert.equal(stored?.status, "cancelled");
  assert.equal(stored?.cancellationReason, "unknown_sku");
  assert.equal(system.broker.deadLetters.length, 0);

  await system.stop();
});

test("a multi-line order is reserved all-or-nothing", async () => {
  const system = await buildSystem({ silent: true, initialStock: { "SKU-BLUE": 10, "SKU-RED": 1 } });

  const order = await system.orders.placeOrder({
    customerId: "cust-4",
    lines: [
      { sku: "SKU-BLUE", quantity: 1 },
      { sku: "SKU-RED", quantity: 99 }, // fails
    ],
  });
  await system.settle();

  const stored = await system.orderRepository.findById(order.id);
  assert.equal(stored?.status, "cancelled");

  // The successful first line must not have been decremented.
  const second = await system.orders.placeOrder({
    customerId: "cust-5",
    lines: [{ sku: "SKU-BLUE", quantity: 10 }],
  });
  await system.settle();
  assert.equal((await system.orderRepository.findById(second.id))?.status, "confirmed");

  await system.stop();
});

test("a duplicate event is processed exactly once", async () => {
  const system = await buildSystem({ silent: true, initialStock: { "SKU-BLUE": 10 } });

  const order = await system.orders.placeOrder({
    customerId: "cust-6",
    lines: [{ sku: "SKU-BLUE", quantity: 3 }],
  });
  await system.settle();
  assert.equal(system.notifications.sent.length, 1);

  // Redeliver the confirmation the customer already received. At-least-once
  // delivery means this happens in production; it must not double-notify.
  const replay = createEvent({
    type: "order.confirmed",
    correlationId: crypto.randomUUID(),
    payload: { orderId: order.id },
  });
  await system.broker.publish(replay);
  await system.broker.drain();
  assert.equal(system.notifications.sent.length, 2, "distinct event ids are distinct work");

  await system.broker.publish(replay); // same id this time
  await system.broker.drain();
  assert.equal(system.notifications.sent.length, 2, "duplicate event id must be skipped");

  await system.stop();
});

test("state and its event are written atomically to the outbox", async () => {
  const system = await buildSystem({ silent: true, initialStock: { "SKU-BLUE": 10 } });

  const order = await system.orders.placeOrder({
    customerId: "cust-7",
    lines: [{ sku: "SKU-BLUE", quantity: 1 }],
  });

  // Before the relay runs: the order exists and its event is parked in the
  // outbox. Neither can exist without the other.
  assert.ok(await system.orderRepository.findById(order.id));
  const pending = await system.outbox.pendingBatch(10);
  assert.equal(pending.length, 1);
  assert.equal(pending[0]?.event.type, "order.placed");

  await system.settle();
  assert.equal((await system.outbox.pendingBatch(10)).length, 0);

  await system.stop();
});

/**
 * The relay's nastiest failure: `publish` succeeds but `markPublished` does not.
 * The event is already on the bus, so the record must not be republished
 * forever — it is retried a bounded number of times, then quarantined so it
 * stops blocking everything queued behind it.
 */
test("a record that publishes but cannot be marked is quarantined, not republished forever", async () => {
  const broker = new InMemoryBroker(quietLogger);
  const store = new InMemoryOutboxStore();

  let markFailures = 0;
  store.markPublished = async (): Promise<void> => {
    markFailures++;
    throw new Error("simulated database failure during mark");
  };

  const relay = new OutboxRelay(store, broker, quietLogger, { maxMarkAttempts: 3 });

  const delivered: string[] = [];
  await broker.subscribe("probe", ["order.confirmed"], async (event) => {
    delivered.push(event.id);
  });

  await store.enqueue(
    createEvent({
      type: "order.confirmed",
      correlationId: crypto.randomUUID(),
      payload: { orderId: crypto.randomUUID() },
    }),
  );

  // Drain more times than the ceiling allows, as the interval timer would.
  for (let tick = 0; tick < 10; tick++) {
    await relay.drainOnce();
    await broker.drain();
  }

  const quarantined = await store.quarantined();
  assert.equal(quarantined.length, 1, "record should be quarantined");
  assert.match(quarantined[0]?.quarantineReason ?? "", /mark failed 3x/);

  // Bounded republishing: 3 attempts, not 10.
  assert.equal(markFailures, 3);
  assert.equal(delivered.length, 3, "must stop republishing once quarantined");

  // And it no longer blocks the queue.
  assert.equal((await store.pendingBatch(10)).length, 0);

  await broker.close();
});
