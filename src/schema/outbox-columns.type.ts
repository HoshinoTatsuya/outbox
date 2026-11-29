import type { integer, jsonb, text, uuid, varchar } from 'drizzle-orm/pg-core';

import type { DefaultedColumn } from './defaulted-column.type';
import type { NotNullColumn } from './not-null-column.type';
import type { OutboxTimestampColumn } from './outbox-timestamp-column.type';

/**
 * The columns of the outbox table as the consumer's drizzle-orm types them (0.45 or 1.0): every builder is the
 * result type of the drizzle function that makes it, and `.notNull()`/`.default()` are taken from the builder's own
 * methods. The published declarations of `defineOutboxTable` are built from this type, so they name no drizzle type
 * that exists in only one line. Column names are `string` in the type (1.0 builders do not carry them); the
 * database names live in the runtime table.
 *
 * A type alias, not an interface: drizzle's `pgTable` needs the column map to be a `Record`.
 */
export type OutboxColumns = {
  id: DefaultedColumn<NotNullColumn<ReturnType<typeof uuid>>>;
  aggregateType: NotNullColumn<ReturnType<typeof varchar>>;
  aggregateId: NotNullColumn<ReturnType<typeof varchar>>;
  eventType: NotNullColumn<ReturnType<typeof varchar>>;
  payload: NotNullColumn<ReturnType<typeof jsonb>>;
  status: DefaultedColumn<NotNullColumn<ReturnType<typeof varchar>>>;
  attempts: DefaultedColumn<NotNullColumn<ReturnType<typeof integer>>>;
  maxAttempts: DefaultedColumn<NotNullColumn<ReturnType<typeof integer>>>;
  nextAttemptAt: NotNullColumn<ReturnType<OutboxTimestampColumn>>;
  claimedAt: ReturnType<OutboxTimestampColumn>;
  claimedBy: ReturnType<typeof varchar>;
  publishedAt: ReturnType<OutboxTimestampColumn>;
  lastError: ReturnType<typeof text>;
  createdAt: DefaultedColumn<NotNullColumn<ReturnType<OutboxTimestampColumn>>>;
};
