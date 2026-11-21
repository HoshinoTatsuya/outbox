import type { SQL } from 'drizzle-orm';
import { PgDialect } from 'drizzle-orm/pg-core';

import type { OutboxExecutor } from '../../types/outbox-executor.type';
import type { OutboxPgQueryable } from './outbox-pg-queryable.type';

/**
 * Исполнитель хранилища поверх pg без drizzle у потребителя: запрос
 * собирается тем же построителем SQL (drizzle-orm — зависимость пакета, а не
 * ORM сервиса) и уходит в `query(text, values)`. Время pg разбирает сам —
 * хранилище принимает и Date, и строки, — поэтому обе формы таблицы работают
 * так же, как через drizzle.
 */
export const pgExecutor = (queryable: OutboxPgQueryable): OutboxExecutor => {
  const dialect = new PgDialect();
  return {
    execute: async (query) => {
      if (typeof query === 'string') {
        return await queryable.query(query);
      }
      const compiled = dialect.sqlToQuery(query.getSQL() as SQL);
      return await queryable.query(compiled.sql, compiled.params);
    },
  };
};
