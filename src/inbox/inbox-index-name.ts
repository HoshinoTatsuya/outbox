import { identifier } from '../config/config-identifier';
import { outboxConstraintName } from '../schema/outbox-constraint-name';

/**
 * Имена таблицы inbox и её PK и индекса — одни для DDL и схемы drizzle.
 * Проверяются ПРОИЗВОДНЫЕ имена тоже: имя таблицы в 63 знака прошло бы, а
 * `<имя>_processed_at_idx` Postgres молча обрезал бы, и две длинные таблицы
 * получили бы один индекс.
 */
export const inboxNames = (name: string): { table: string; primaryKey: string; processedAt: string } => {
  const table = identifier('name', name);
  return {
    table,
    primaryKey: outboxConstraintName('name', `${table}_pkey`),
    processedAt: outboxConstraintName('name', `${table}_processed_at_idx`),
  };
};
