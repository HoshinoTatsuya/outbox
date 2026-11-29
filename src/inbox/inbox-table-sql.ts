import { identifier } from '../config/config-identifier';
import { OUTBOX_COLUMN_LENGTH } from '../constants/outbox-column-length.constant';
import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import { inboxNames } from './inbox-index-name';
import type { InboxTableOptions } from './inbox-table-options.type';

/**
 * DDL of the inbox table for a manual migration: the PK `(consumer, message_id)` is the
 * deduplication itself, the `processed_at` index is for pruning. Statements are
 * separated by `--> statement-breakpoint`, as in drizzle-kit migrations.
 */
export const inboxTableSql = (options: InboxTableOptions): string => {
  const names = inboxNames(options.name);
  const key = OUTBOX_COLUMN_LENGTH.inboxKey;
  const time = options.timestamps === OUTBOX_TIMESTAMP.naiveLocal ? 'timestamp' : 'timestamp with time zone';
  const table =
    options.schema === undefined
      ? `"${names.table}"`
      : `"${identifier('schema', options.schema)}"."${names.table}"`;
  return [
    `CREATE TABLE ${table} (\n\t"consumer" varchar(${key}) NOT NULL,\n\t"message_id" varchar(${key}) NOT NULL,\n` +
      `\t"processed_at" ${time} DEFAULT now() NOT NULL,\n\tCONSTRAINT "${names.primaryKey}" PRIMARY KEY("consumer","message_id")\n);`,
    `CREATE INDEX "${names.processedAt}" ON ${table} USING btree ("processed_at");`,
  ]
    .join('\n--> statement-breakpoint\n')
    .concat('\n');
};
