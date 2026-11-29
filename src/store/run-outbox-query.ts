import type { SQL } from 'drizzle-orm';

import { asOutboxDatabaseError } from '../errors/as-outbox-database-error';
import type { OutboxExecutor, OutboxQueryResult } from '../types/outbox-executor.type';
import { singleQueryResult } from './single-query-result';

/** A store query: a database failure is an `OutboxDatabaseError` with the operation, not a bare driver error. */
export async function runOutboxQuery(
  operation: string,
  executor: OutboxExecutor,
  query: SQL,
): Promise<OutboxQueryResult> {
  let result: OutboxQueryResult | readonly OutboxQueryResult[];
  try {
    result = await executor.execute(query);
  } catch (error) {
    throw asOutboxDatabaseError(operation, error);
  }
  return singleQueryResult(operation, result);
}
