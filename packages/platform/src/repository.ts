import type { DomainEvent } from "@ordersys/contracts";

/**
 * A repository that writes an entity and its outbox event as one atomic unit.
 *
 * `transact` is the only write path, and that is what upholds the outbox
 * guarantee (see docs/adr/0004): an entity can never be saved without its
 * event, nor an event emitted without its entity — because there is no method
 * that does only one.
 *
 * Every service that both persists state and publishes events implements this
 * for its own entity type.
 */
export interface TransactionalRepository<TEntity> {
  transact(entity: TEntity, event: DomainEvent): Promise<void>;
}
