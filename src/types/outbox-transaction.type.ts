import type { OutboxExecutor } from './outbox-executor.type';

/**
 * The caller's transaction for `enqueue`: an executor with `rollback()`, that is a
 * drizzle transaction (`db.transaction(tx => …)`), a nested transaction or
 * `withPgTransaction` from `@hoshinotatsuya/outbox/pg`. The root database (pool) does not
 * fit here, and this is checked both by the type and at runtime: without a transaction the event
 * is not atomic with the caller's record, an INSERT larger than a batch is written partially, and
 * the coalescing advisory lock is released right after its statement: two
 * writers of one key would open two windows.
 */
export interface OutboxTransaction extends OutboxExecutor {
  rollback(): never;
}
