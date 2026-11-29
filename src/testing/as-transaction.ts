import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxTransaction } from '../types/outbox-transaction.type';

/**
 * An executor with `rollback()` on top of a database, ONLY for "refused before the first
 * query" checks: there is no transaction under it, and a check that reached the write
 * would write in autocommit.
 */
export const asTransaction = (executor: OutboxExecutor): OutboxTransaction => ({
  // A new object, not the original one patched: the suite database must not become a "transaction" for neighbouring checks.
  execute: (query) => executor.execute(query),
  rollback: (): never => {
    throw new Error('asTransaction: there is no transaction');
  },
});
