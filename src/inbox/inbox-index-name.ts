import { identifier } from '../config/config-identifier';
import { outboxConstraintName } from '../schema/outbox-constraint-name';

/**
 * Names of the inbox table, its PK and its index: the same for DDL and the drizzle schema.
 * DERIVED names are checked too: a 63-character table name would pass, but
 * Postgres would silently truncate `<name>_processed_at_idx`, and two long tables
 * would get one index.
 */
export const inboxNames = (name: string): { table: string; primaryKey: string; processedAt: string } => {
  const table = identifier('name', name);
  return {
    table,
    primaryKey: outboxConstraintName('name', `${table}_pkey`),
    processedAt: outboxConstraintName('name', `${table}_processed_at_idx`),
  };
};
