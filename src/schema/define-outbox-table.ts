import { sql } from 'drizzle-orm';
import {
  type ExtraConfigColumn,
  index,
  integer,
  jsonb,
  pgSchema,
  pgTable,
  primaryKey,
  text,
  uuid,
  varchar,
} from 'drizzle-orm/pg-core';

import { identifier } from '../config/config-identifier';
import { OUTBOX_COLUMN_LENGTH } from '../constants/outbox-column-length.constant';
import { OUTBOX_DEFAULTS } from '../constants/outbox-defaults.constant';
import { OUTBOX_ID_DEFAULT } from '../constants/outbox-id-default.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import type { OutboxColumns } from './outbox-columns.type';
import type { OutboxColumnsWithHeaders } from './outbox-columns-with-headers.type';
import { outboxConstraintName } from './outbox-constraint-name';
import { outboxIndexSpecs } from './outbox-index-specs';
import type { OutboxTableOptions } from './outbox-table-options.type';
import { naiveLocalTimestamp, zonedTimestamp } from './outbox-timestamp-columns';

/**
 * Table columns. Typed as `OutboxColumns`, not inferred: an inferred type would be printed into the published
 * declarations with the builder types of the drizzle-orm line the package was built with.
 */
const columnsOf = (options: OutboxTableOptions): OutboxColumns => {
  const timestamp = options.timestamps === OUTBOX_TIMESTAMP.naiveLocal ? naiveLocalTimestamp : zonedTimestamp;
  const id = uuid('id')
    .notNull()
    .default(sql.raw(options.idDefault ?? OUTBOX_ID_DEFAULT.genRandomUuid));
  return {
    // PRIMARY KEY of a column changes only a builder flag; the type cast
    // leaves the table with one type for both ways of declaring the PK.
    id: options.primaryKeyName === undefined ? (id.primaryKey() as unknown as typeof id) : id,
    aggregateType: varchar('aggregate_type', { length: OUTBOX_COLUMN_LENGTH.aggregateType }).notNull(),
    aggregateId: varchar('aggregate_id', { length: OUTBOX_COLUMN_LENGTH.aggregateId }).notNull(),
    eventType: varchar('event_type', { length: OUTBOX_COLUMN_LENGTH.eventType }).notNull(),
    payload: jsonb('payload').notNull(),
    status: varchar('status', { length: OUTBOX_COLUMN_LENGTH.status })
      .notNull()
      .default(OUTBOX_STATUS.pending),
    attempts: integer('attempts').notNull().default(0),
    // The store writes max_attempts explicitly; the DEFAULT is for foreign INSERTs and the
    // drizzle-kit snapshot, and it is the same as in the settings.
    maxAttempts: integer('max_attempts').notNull().default(OUTBOX_DEFAULTS.maxAttempts),
    nextAttemptAt: timestamp('next_attempt_at').notNull(),
    claimedAt: timestamp('claimed_at'),
    claimedBy: varchar('claimed_by', { length: OUTBOX_COLUMN_LENGTH.claimedBy }),
    publishedAt: timestamp('published_at'),
    lastError: text('last_error'),
    // The DEFAULT stays for the shape of existing tables; the library writes
    // `created_at` explicitly with the process clock (`OUTBOX_INSERTED_COLUMNS`).
    createdAt: timestamp('created_at').notNull().default(sql`now()`),
  };
};

/**
 * A table from columns: PK, indexes from `outboxIndexSpecs`. Generic over the column
 * set, so that the table type knows the `headers` column when it exists. The result type is the consumer's
 * `pgTable` result for these columns (see `columnsOf`).
 */
const tableOf = <TColumns extends OutboxColumns>(
  options: OutboxTableOptions,
  columns: TColumns,
): ReturnType<typeof pgTable<string, TColumns>> => {
  const specs = outboxIndexSpecs(options);
  // A table in a schema is `pgSchema(…).table`; the type is as for `pgTable`: the schema name
  // is needed by drizzle queries at runtime, not in the table type.
  const table =
    options.schema === undefined
      ? pgTable
      : (pgSchema(identifier('schema', options.schema)).table as unknown as typeof pgTable);
  return table(options.name, columns, (t) => {
    // Index columns are by the database column name: one index list for the schema,
    // DDL and the database check (`outboxIndexSpecs`).
    const byName = new Map<string, ExtraConfigColumn>(
      Object.values(t).map((column) => [(column as ExtraConfigColumn).name, column as ExtraConfigColumn]),
    );
    const column = (name: string): ExtraConfigColumn => {
      const found = byName.get(name);
      if (found === undefined) {
        throw new Error(`outbox: the table has no column ${name}`);
      }
      return found;
    };
    return [
      ...(options.primaryKeyName === undefined
        ? []
        : [primaryKey({ name: options.primaryKeyName, columns: [column('id')] })]),
      ...specs.map((spec) => {
        const [first, ...rest] = spec.columns.map(column) as [ExtraConfigColumn, ...ExtraConfigColumn[]];
        const built = index(spec.name).on(first, ...rest);
        return spec.statuses === null
          ? built
          : built.where(
              sql`${column('status')} IN (${sql.raw(spec.statuses.map((status) => `'${status}'`).join(', '))})`,
            );
      }),
    ];
  });
};

/** Table columns with the `headers` option. */
const columnsWithHeaders = (options: OutboxTableOptions): OutboxColumnsWithHeaders => ({
  ...columnsOf(options),
  headers: jsonb('headers').$type<Record<string, string>>(),
});

/**
 * The outbox table for a drizzle schema: what drizzle-kit and the service queries
 * to this table see (DEAD triage and so on). The library store does not need the
 * schema: it writes raw SQL by the table name.
 *
 * The service declares it in its schema: `export const outboxEvents =
 * defineOutboxTable({...})`, and `drizzle-kit generate` writes a migration. For a
 * manual migration, `outboxTableSql` with the same options (their match is held by
 * the schema db spec).
 *
 * PK in two ways, because that is how drizzle-kit sees them: a column PRIMARY KEY
 * and a named constraint are different snapshots, and the wrong way would give
 * a "drop PK, add PK" migration on a live table.
 *
 * `headers: true` (as a literal): the `headers` column exists in the table type too
 * (`OutboxTableWithHeaders`); an option known only at runtime (`boolean`)
 * gives a type without it: the column then exists only at runtime.
 */
export function defineOutboxTable(
  options: OutboxTableOptions & { readonly headers: true },
): OutboxTableWithHeaders;
export function defineOutboxTable(options: OutboxTableOptions): OutboxTable;
export function defineOutboxTable(options: OutboxTableOptions): OutboxTable | OutboxTableWithHeaders {
  // The name is an identifier of up to 63 characters: Postgres would silently truncate a longer one, and
  // the table would live under a different name than the store uses.
  identifier('name', options.name);
  if (options.primaryKeyName !== undefined) {
    outboxConstraintName('primaryKeyName', options.primaryKeyName);
  }
  return options.headers === true
    ? tableOf(options, columnsWithHeaders(options))
    : tableOf(options, columnsOf(options));
}

/** Outbox table type for service queries: the consumer's `pgTable` result for `OutboxColumns` (0.45 or 1.0). */
export type OutboxTable = ReturnType<typeof pgTable<string, OutboxColumns>>;

/** Outbox table type with the `headers` column (`defineOutboxTable({ …, headers: true })`). */
export type OutboxTableWithHeaders = ReturnType<typeof pgTable<string, OutboxColumnsWithHeaders>>;
