import { OutboxDatabaseError } from './outbox-database.error';
import { outboxValueText } from './outbox-value-text';

/** The drizzle wrapper around a driver failure: carries the SQL and parameters, the reason is in `cause`. */
const isQueryWrapper = (error: unknown): error is { cause: unknown } =>
  error instanceof Error && 'query' in error && 'params' in error && error.cause !== undefined;

/**
 * A query failure → `OutboxDatabaseError` with the Postgres reason in `message`.
 * The drizzle wrapper (`DrizzleQueryError`) is removed by shape, not by `instanceof`:
 * a monorepo can have two copies of drizzle-orm.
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
