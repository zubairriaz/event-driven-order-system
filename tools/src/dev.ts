import { buildSystem } from "./system.js";

/**
 * Runs the whole system in one process on in-memory adapters, walks it through
 * a happy path and a rejection path, and prints the resulting state.
 *
 * No Docker, no database, no broker — `npm run dev` and it works.
 */
async function main(): Promise<void> {
  const system = await buildSystem({ initialStock: { "SKU-BLUE": 10, "SKU-RED": 1 } });

  console.log("\n=== Scenario 1: sufficient stock -> order confirmed ===\n");
  const confirmed = await system.orders.placeOrder({
    customerId: "cust-1001",
    lines: [{ sku: "SKU-BLUE", quantity: 2 }],
  });
  await system.settle();

  console.log("\n=== Scenario 2: insufficient stock -> order cancelled ===\n");
  const cancelled = await system.orders.placeOrder({
    customerId: "cust-1002",
    lines: [{ sku: "SKU-RED", quantity: 5 }],
  });
  await system.settle();

  console.log("\n=== Final state ===\n");
  for (const order of await system.orderRepository.all()) {
    console.log(
      `  ${order.id}  ${order.status.padEnd(9)}  ${order.lines
        .map((l) => `${l.sku} x${l.quantity}`)
        .join(", ")}${order.cancellationReason ? `  (${order.cancellationReason})` : ""}`,
    );
  }

  console.log("\n  notifications sent:");
  for (const notification of system.notifications.sent) {
    console.log(`    ${notification.orderId} -> "${notification.subject}"`);
  }

  console.log(`\n  dead-lettered events: ${system.broker.deadLetters.length}`);
  console.log(`  confirmed order id:   ${confirmed.id}`);
  console.log(`  cancelled order id:   ${cancelled.id}\n`);

  await system.stop();
}

main().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
