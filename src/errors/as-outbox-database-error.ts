import { OutboxDatabaseError } from './outbox-database.error';
import { outboxValueText } from './outbox-value-text';

/** Обёртка drizzle над отказом драйвера: несёт SQL и параметры, причина — в `cause`. */
const isQueryWrapper = (error: unknown): error is { cause: unknown } =>
  error instanceof Error && 'query' in error && 'params' in error && error.cause !== undefined;

/**
 * Отказ запроса → `OutboxDatabaseError` с причиной Postgres в `message`.
 * Обёртка drizzle (`DrizzleQueryError`) снимается по форме, а не `instanceof`:
 * копий drizzle-orm в монорепозитории может быть две.
 */
export const asOutboxDatabaseError = (operation: string, error: unknown): OutboxDatabaseError => {
  let reason: unknown = error;
  while (isQueryWrapper(reason)) {
    reason = reason.cause;
  }
  const code =
    reason instanceof Error && 'code' in reason && typeof reason.code === 'string' ? reason.code : undefined;
  const message = reason instanceof Error ? reason.message || reason.name : outboxValueText(reason);
  return new OutboxDatabaseError(operation, code, message, error);
};
