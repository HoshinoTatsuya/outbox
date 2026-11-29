import type { OutboxPgExecutor } from './outbox-pg-executor.type';

/** The transaction `withPgTransaction` hands to the work: an `OutboxTransaction` over an `OutboxPgExecutor`. */
export interface OutboxPgTransaction extends OutboxPgExecutor {
  rollback(): never;
}
