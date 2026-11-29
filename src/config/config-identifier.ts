import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';

/** A table, schema or channel name: without quotes in SQL it would be the very same. */
export const identifier = (field: string, value: string): string => {
  if (!/^[a-z_][a-z0-9_]*$/.test(value) || value.length > POSTGRES_LIMIT.maxIdentifierLength) {
    throw new OutboxConfigError(
      field,
      `expected an identifier [a-z_][a-z0-9_]* of up to 63 characters, got ${value}`,
    );
  }
  return value;
};
