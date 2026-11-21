import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxValueText } from '../errors/outbox-value-text';

/**
 * Имя индекса или ограничения, которое идёт в DDL в кавычках: не длиннее 63
 * БАЙТ (Postgres молча обрезал бы его, и проверка по имени вечно не находила
 * бы индекс, а два обрезанных имени совпали бы) и без `"` и NUL (кавычка
 * закрыла бы идентификатор посреди DDL). Регистр и прочие знаки — можно: имена
 * существующей схемы бывают любыми.
 */
export const outboxConstraintName = (field: string, name: string): string => {
  if (typeof name !== 'string' || name.length === 0 || name.includes('"') || name.includes('\u0000')) {
    throw new OutboxConfigError(field, `имя «${outboxValueText(name)}» пустое или содержит кавычку либо NUL`);
  }
  if (Buffer.byteLength(name, 'utf8') > POSTGRES_LIMIT.maxIdentifierLength) {
    throw new OutboxConfigError(
      field,
      `имя «${name}» длиннее ${POSTGRES_LIMIT.maxIdentifierLength} байт: Postgres его обрежет — задайте короче`,
    );
  }
  return name;
};
