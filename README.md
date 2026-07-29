# Event-Driven Order System

A reference microservice architecture in TypeScript — **transactional outbox**, **idempotent
consumers**, and **swappable infrastructure adapters**, with the design decisions written
down rather than implied.

It runs with **no infrastructure at all**: `npm install && npm run dev`. No Docker, no
database, no message broker.

## Why this exists

Most architecture examples either hand-wave the hard parts or bury them under so much
infrastructure you can't run them. This one implements the parts that actually break in
production — dual writes, duplicate delivery, partial failure — and stays runnable.

## The system

Three services communicating only through events. No service calls another directly.

```
  POST order
      │
      ▼
┌──────────────┐   order.placed    ┌──────────────────┐
│    order     │ ────────────────▶ │    inventory     │
│   service    │                   │     service      │
│              │ ◀──────────────── │                  │
└──────────────┘  stock_reserved   └──────────────────┘
      │           stock_rejected
      │
      │ order.confirmed / order.cancelled
      ▼
┌──────────────────┐
│  notification    │
│    service       │
└──────────────────┘
```

An order is `pending` until inventory answers. Reserved stock confirms it; a rejection
cancels it with a reason. Either terminal state notifies the customer.

## Running it

```bash
npm install
npm run dev     # walks a happy path and a rejection path
npm test        # 6 tests asserting the architectural properties
```

`npm run dev` prints the full event flow as structured logs. Follow one `correlationId`
through them and you can see a single order cross all three services.

## The three ideas worth stealing

### 1. Transactional outbox

A service must persist state *and* publish an event. Those are two systems, so a crash
between them loses one. Writing the database first drops the event on a crash; publishing
first announces something that never happened.

The fix: write state and event in the **same transaction**, to the same database. A relay
drains the outbox and publishes separately. The API makes the mistake impossible:

```ts
await repository.transact(async (tx) => {
  tx.save(order);                          // state
  tx.emit(createEvent({ ... }));           // event — same unit of work
});
```

There is no way to save an order without its event, because no method does only one.

A relay then polls the outbox and publishes. It publishes *before* marking the record
sent — so a crash in between republishes rather than loses. If the mark itself keeps
failing, the record is retried a bounded number of times and then **quarantined**, so one
un-markable row can't republish forever or block the queue behind it.

Full reasoning and trade-offs: [ADR 0004](docs/adr/0004-transactional-outbox.md).

### 2. Idempotent consumers

Every broker worth using delivers **at-least-once**. Duplicates are normal operation, not
an error. Consumers record processed event IDs and skip repeats:

```ts
broker.subscribe(CONSUMER, ["order.placed"], idempotent(CONSUMER, store, logger, handler));
```

Marking happens *after* the handler succeeds — a crash midway replays rather than silently
skipping. Losing work is worse than repeating it, and repeating is what the handler is
built to tolerate.

### 3. Ports and adapters

`Broker`, `OutboxStore`, `ProcessedEventStore`, and `OrderRepository` are interfaces. The
in-memory implementations are what make `npm run dev` work with nothing installed; a
NATS or SNS/SQS adapter satisfies the same interface without touching a single service.

The composition root (`tools/src/system.ts`) is the only file that knows which is wired in.

## Layout

```
packages/contracts/    versioned event schemas — the only shared dependency
packages/platform/     broker, outbox relay, idempotency, structured logging
services/              order · inventory · notification
tools/                 composition root, dev runner, tests
```

Services depend on `contracts` and `platform`, never on each other. That is what keeps
them independently deployable — and the dependency graph enforces it rather than a
convention doc.

## What the tests prove

| Test | Property |
| --- | --- |
| sufficient stock → confirmed | happy-path saga completes |
| insufficient stock → cancelled | compensating path, with reason |
| unknown SKU → cancelled | bad data doesn't crash a consumer |
| multi-line order | all-or-nothing reservation; no partial decrement |
| duplicate event | processed exactly once |
| outbox atomicity | state and event committed together |

## Deliberate scope limits

Honest about what this is and isn't:

- **In-memory adapters are the default.** Production adapters (Postgres, NATS/SQS) are the
  natural next step; the interfaces exist so they slot in without touching service code.
- **No HTTP layer.** Orders are placed through a method call. The transport is not the
  interesting part and would add noise.
- **Single process.** Services are separate modules with separate dependencies, not
  separate deployments. The boundaries are real; the process isolation is not.

## License

MIT
