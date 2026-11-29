import { OutboxDatabaseError } from '../errors/outbox-database.error';
import type { OutboxQueryResult } from '../types/outbox-executor.type';

/**
 * The one result of a one-statement query. A list (several statements in one text, typed by drizzle-orm 1.0 as a
 * possible raw answer of node-postgres) is refused instead of being read as a result without rows: `rows` of a
 * list is `undefined`, and the store would take "no rows" for an answer.
 */
export const singleQueryResult = (
  operation: string,
  result: OutboxQueryResult | readonly OutboxQueryResult[],
): OutboxQueryResult => {
  if (Array.isArray(result)) {
    throw new OutboxDatabaseError(
      operation,
      undefined,
      `the executor answered with ${result.length} results: one statement per query is required`,
      undefined,
    );
  }
  // `Array.isArray` does not narrow a READONLY array out of the union; the check above did.
  return result as OutboxQueryResult;
};
