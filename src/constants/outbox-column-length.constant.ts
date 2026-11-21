import { deepFreeze } from '../deep-freeze';

/**
 * Длины строковых колонок таблиц outbox и inbox (`varchar(n)`) — ОДИН список
 * для DDL, схемы drizzle и проверок до записи: три места, которые иначе
 * расходились бы по одному. Длина varchar — в знаках (кодовых точках), а не
 * в байтах и не в единицах UTF-16.
 */
export const OUTBOX_COLUMN_LENGTH = {
  aggregateType: 64,
  aggregateId: 128,
  eventType: 64,
  status: 16,
  claimedBy: 64,
  /** `consumer` и `message_id` таблицы inbox. */
  inboxKey: 128,
} as const;

deepFreeze(OUTBOX_COLUMN_LENGTH);
