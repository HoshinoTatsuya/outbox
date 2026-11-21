import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';

/** Имя таблицы, схемы или канала: без кавычек в SQL оно было бы тем же самым. */
export const identifier = (field: string, value: string): string => {
  if (!/^[a-z_][a-z0-9_]*$/.test(value) || value.length > POSTGRES_LIMIT.maxIdentifierLength) {
    throw new OutboxConfigError(
      field,
      `ожидался идентификатор [a-z_][a-z0-9_]* до 63 знаков, получено ${value}`,
    );
  }
  return value;
};
