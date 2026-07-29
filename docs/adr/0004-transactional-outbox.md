# ADR 0004 — Transactional outbox for reliable event publishing

**Status:** Accepted
**Related:** ADR 0002 (event-driven over synchronous), ADR 0005 (idempotent consumers)

## Context

Placing an order requires two effects:

1. persist the order
2. publish `order.placed` so other services can react

These live in two systems — a database and a message broker — and no
transaction spans both. Whichever order we pick, a crash in the gap leaves them
disagreeing, and **both failure modes are silent**:

| Order | Crash in the gap | Result |
| --- | --- | --- |
| DB first, then publish | event never sent | Order stuck `pending` forever. Nothing reserves stock, nothing cancels, no error is raised. **Lost work.** |
| Publish first, then DB | order never saved | Inventory reserves real stock for an order that does not exist. **Corrupt state.** |

Neither surfaces an exception, so neither triggers an alarm. They are found
weeks later by a customer complaint or a stock reconciliation.

## Options considered

**1. Publish inside the database transaction.** Does not help — the broker call
is not transactional, so a commit failure still leaves the event sent.

**2. Two-phase commit (XA) across database and broker.** Correct in theory.
Rejected: most brokers do not support it, it holds locks across a network round
trip, and a coordinator crash leaves participants blocked. Effectively abandoned
in modern systems.

**3. Transactional outbox.** Chosen.

**4. Change Data Capture (CDC).** Strong option, deferred — see Follow-ups.

## Decision

Do not attempt to make two systems atomic. **Reduce it to one system.**

The event is not published during the request. It is inserted into an `outbox`
table **in the same database, in the same transaction** as the state change:

```sql
BEGIN;
  INSERT INTO orders (id, customer_id, status) VALUES (...);
  INSERT INTO outbox (id, type, payload)       VALUES (...);
COMMIT;   -- one atomic commit
```

There is no gap, because there is no second system. The database's own
atomicity guarantee does the work.

A separate **relay** then polls the outbox and publishes to the broker,
marking each record once sent.

The guarantee is enforced in the API shape, not by convention
(`services/order-service/src/repository.ts`):

```ts
await repository.transact(async (tx) => {
  tx.save(order);                    // state
  tx.emit(createEvent({ ... }));     // event — same unit of work
});
```

No method saves without emitting, and none emits without saving. The broken
shape is not expressible.

## Consequences

### Delivery becomes at-least-once, not exactly-once

The relay publishes, then marks. A crash between those two steps means the
record is still unmarked on restart, so it publishes **again**.

This is deliberate. Marking *before* publishing would risk losing the event
entirely; marking *after* risks sending it twice. **Duplicates are recoverable;
loss is not.**

This is why ADR 0005 is not optional. The outbox produces duplicates by design,
and idempotent consumers are what make that safe. Adopting one without the other
trades silent loss for silent double-processing.

### The mark step is its own failure mode

`publish` succeeding and `markPublished` failing is the subtle case. The event
is already on the bus; only the bookkeeping failed. Republishing is pure
duplicate cost — what needs to succeed is the mark.

An earlier implementation handled both calls in a single `try/catch`. Three
problems followed:

- the log line named the wrong subsystem, sending on-call to inspect a healthy broker
- the success counter under-reported, so callers believed there was no work pending
- a permanently un-markable record was **republished on every tick forever**, while
  `break` (correct for ordering) held up every record behind it — head-of-line
  blocking plus a duplicate flood

The two operations now have separate error paths. Mark failures are counted, and
after `maxMarkAttempts` the record is **quarantined**: it stops being relayed,
stops blocking the queue, and raises an error log for a human. Covered by the
test *"a record that publishes but cannot be marked is quarantined, not
republished forever."*

### Other costs

| Cost | Detail |
| --- | --- |
| Latency | Events publish on the poll interval (200ms here), not instantly. |
| Ordering | The relay stops rather than skipping a stuck record, so a single failure delays the stream instead of reordering it. |
| Table growth | Published rows accumulate and need pruning. **Not implemented here.** |
| Moving parts | The relay is another process to run, monitor, and alert on. |

### What we get

Losing an event now requires losing the database itself. Every other failure —
broker down, relay crashed, network partition — is a delay, not a loss: the
record stays in the outbox until it can be sent.

## Follow-ups

- **Prune or archive published rows.** Unbounded growth is a real operational
  cost and is currently unhandled.
- **Consider CDC** (e.g. Debezium tailing the Postgres WAL) to replace polling.
  It removes the poll latency, the query load, *and* the entire mark-failure
  class above — the checkpoint becomes the WAL offset, managed by the
  replication protocol rather than by us. The trade is operating another piece
  of infrastructure, which usually wins at scale.
- **Alert on quarantined records.** Quarantine currently only writes an error
  log; it should page.
