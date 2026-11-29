import { sql } from 'drizzle-orm';
import { index, pgSchema, pgTable, primaryKey, varchar } from 'drizzle-orm/pg-core';

import { identifier } from '../config/config-identifier';

import { OUTBOX_COLUMN_LENGTH } from '../constants/outbox-column-length.constant';
import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import { naiveLocalTimestamp, zonedTimestamp } from '../schema/outbox-timestamp-columns';
import type { InboxColumns } from './inbox-columns.type';
import { inboxNames } from './inbox-index-name';
import type { InboxTableOptions } from './inbox-table-options.type';

/**
 * The inbox table for the receiver's drizzle schema: the same as `inboxTableSql`.
 * A row means "message `message_id` was processed by consumer `consumer`". The result type is the consumer's
 * `pgTable` result for `InboxColumns`, so the published declarations fit drizzle-orm 0.45 and 1.0 alike.
 */
export const defineInboxTable = (
  options: InboxTableOptions,
): ReturnType<typeof pgTable<string, InboxColumns>> => {
  const names = inboxNames(options.name);
  const timestamp = options.timestamps === OUTBOX_TIMESTAMP.naiveLocal ? naiveLocalTimestamp : zonedTimestamp;
  const table =
    options.schema === undefined
      ? pgTable
      : (pgSchema(identifier('schema', options.schema)).table as unknown as typeof pgTable);
  const columns: InboxColumns = {
    consumer: varchar('consumer', { length: OUTBOX_COLUMN_LENGTH.inboxKey }).notNull(),
    messageId: varchar('message_id', { length: OUTBOX_COLUMN_LENGTH.inboxKey }).notNull(),
    processedAt: timestamp('processed_at').notNull().default(sql`now()`),
  };
  return table(names.table, columns, (t) => [
    primaryKey({ name: names.primaryKey, columns: [t.consumer, t.messageId] }),
    index(names.processedAt).on(t.processedAt),
  ]);
};
