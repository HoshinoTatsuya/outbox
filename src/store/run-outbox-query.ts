import type { SQL } from 'drizzle-orm';

import { asOutboxDatabaseError } from '../errors/as-outbox-database-error';
import type { OutboxExecutor, OutboxQueryResult } from '../types/outbox-executor.type';

/** Запрос хранилища: отказ базы — `OutboxDatabaseError` с операцией, а не голая ошибка драйвера. */
export async function runOutboxQuery(
  operation: string,
  executor: OutboxExecutor,
  query: SQL,
): Promise<OutboxQueryResult> {
  try {
    return await executor.execute(query);
  } catch (error) {
    throw asOutboxDatabaseError(operation, error);
  }
}
