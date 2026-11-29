import { OutboxDatabaseError } from '../errors/outbox-database.error';
import { outboxValueText } from '../errors/outbox-value-text';
import type { OutboxQueryResult } from '../types/outbox-executor.type';

/**
 * The number of rows affected by INSERT/UPDATE/DELETE, from `rowCount` of an answer of the
 * pg `QueryResult` shape. Not a number (an executor of another shape: `count` instead of
 * `rowCount`, a wrapper that lost the field) is refused, not 0: "do not know how many"
 * read as "none" made `OutboxInbox.once` silently skip processing the
 * message, and cut pruning off after the first batch.
 */
export const outboxAffectedRows = (operation: string, result: OutboxQueryResult): number => {
  const count: unknown = result.rowCount;
  if (typeof count !== 'number' || !Number.isInteger(count) || count < 0) {
    throw new OutboxDatabaseError(
      operation,
      undefined,
      `the executor did not report the number of affected rows (rowCount: ${outboxValueText(count)}); ` +
        'an answer of the pg QueryResult shape is required (drizzle over node-postgres, pgExecutor)',
      undefined,
    );
  }
  return count;
};
