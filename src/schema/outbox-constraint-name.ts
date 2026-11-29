import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxValueText } from '../errors/outbox-value-text';

/**
 * An index or constraint name that goes into DDL in quotes: no longer than 63
 * BYTES (Postgres would silently truncate it, and the check by name would never find
 * the index, and two truncated names would match) and without `"` and NUL (a quote
 * would close the identifier in the middle of the DDL). Case and other characters are allowed: names
 * of an existing schema can be anything.
 */
export const outboxConstraintName = (field: string, name: string): string => {
  if (typeof name !== 'string' || name.length === 0 || name.includes('"') || name.includes('\u0000')) {
    throw new OutboxConfigError(field, `name "${outboxValueText(name)}" is empty or contains a quote or NUL`);
  }
  if (Buffer.byteLength(name, 'utf8') > POSTGRES_LIMIT.maxIdentifierLength) {
    throw new OutboxConfigError(
      field,
      `name "${name}" is longer than ${POSTGRES_LIMIT.maxIdentifierLength} bytes: Postgres would truncate it; set a shorter one`,
    );
  }
  return name;
};
