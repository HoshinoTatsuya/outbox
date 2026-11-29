import { identifier } from '../config/config-identifier';
import { OUTBOX_COLUMN_LENGTH } from '../constants/outbox-column-length.constant';
import { OUTBOX_DEFAULTS } from '../constants/outbox-defaults.constant';
import { OUTBOX_ID_DEFAULT } from '../constants/outbox-id-default.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import { outboxConstraintName } from './outbox-constraint-name';
import { outboxIndexSpecs } from './outbox-index-specs';
import type { OutboxTableOptions } from './outbox-table-options.type';

/** Statement separator in drizzle-kit migrations. */
const BREAKPOINT = '--> statement-breakpoint';

/**
 * Table DDL for a manual migration (`drizzle-kit generate --custom`, pg-migrate
 * and so on): CREATE TABLE and indexes separated by `--> statement-breakpoint`.
 * The match with the `defineOutboxTable` schema with the same options is held by the db spec.
 * `gen_random_uuid()` is a PG13+ built-in function: a DEFAULT from uuid-ossp would fail
 * the migration on a clean database where the extension is not created yet.
 */
export const outboxTableSql = (options: OutboxTableOptions): string => {
  // The name is an identifier of up to 63 characters: Postgres would silently truncate a longer one, and
  // the table would live under a different name than the store uses.
  identifier('name', options.name);
  if (options.primaryKeyName !== undefined) {
    outboxConstraintName('primaryKeyName', options.primaryKeyName);
  }
  const time = options.timestamps === OUTBOX_TIMESTAMP.naiveLocal ? 'timestamp' : 'timestamp with time zone';
  const idDefault = options.idDefault ?? OUTBOX_ID_DEFAULT.genRandomUuid;
  const table =
    options.schema === undefined
      ? `"${options.name}"`
      : `"${identifier('schema', options.schema)}"."${options.name}"`;
  const pk =
    options.primaryKeyName === undefined
      ? `"id" uuid PRIMARY KEY DEFAULT ${idDefault} NOT NULL`
      : `"id" uuid DEFAULT ${idDefault} NOT NULL`;
  const columns = [
    pk,
    `"aggregate_type" varchar(${OUTBOX_COLUMN_LENGTH.aggregateType}) NOT NULL`,
    `"aggregate_id" varchar(${OUTBOX_COLUMN_LENGTH.aggregateId}) NOT NULL`,
    `"event_type" varchar(${OUTBOX_COLUMN_LENGTH.eventType}) NOT NULL`,
    '"payload" jsonb NOT NULL',
    `"status" varchar(${OUTBOX_COLUMN_LENGTH.status}) DEFAULT '${OUTBOX_STATUS.pending}' NOT NULL`,
    '"attempts" integer DEFAULT 0 NOT NULL',
    `"max_attempts" integer DEFAULT ${OUTBOX_DEFAULTS.maxAttempts} NOT NULL`,
    `"next_attempt_at" ${time} NOT NULL`,
    `"claimed_at" ${time}`,
    `"claimed_by" varchar(${OUTBOX_COLUMN_LENGTH.claimedBy})`,
    `"published_at" ${time}`,
    '"last_error" text',
    `"created_at" ${time} DEFAULT now() NOT NULL`,
    ...(options.headers === true ? ['"headers" jsonb'] : []),
    ...(options.primaryKeyName === undefined
      ? []
      : [`CONSTRAINT "${options.primaryKeyName}" PRIMARY KEY("id")`]),
  ];
  const statements = [
    `CREATE TABLE ${table} (\n\t${columns.join(',\n\t')}\n);`,
    ...outboxIndexSpecs(options).map(
      (spec) =>
        `CREATE INDEX "${spec.name}" ON ${table} USING btree (${spec.columns.map((column) => `"${column}"`).join(',')})` +
        (spec.statuses === null
          ? ';'
          : ` WHERE "status" IN (${spec.statuses.map((status) => `'${status}'`).join(', ')});`),
    ),
  ];
  return `${statements.join(`\n${BREAKPOINT}\n`)}\n`;
};
