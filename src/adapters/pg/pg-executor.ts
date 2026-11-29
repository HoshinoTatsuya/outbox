import type { SQL } from 'drizzle-orm';
import { PgDialect } from 'drizzle-orm/pg-core';

import type { OutboxExecutor } from '../../types/outbox-executor.type';
import type { OutboxPgQueryable } from './outbox-pg-queryable.type';

/**
 * A store executor on top of pg without drizzle on the consumer side: the query
 * is built by the same SQL builder (drizzle-orm is a dependency of the package, not
 * the service's ORM) and goes to `query(text, values)`. pg parses time itself,
 * and the store accepts both Date and strings, so both table forms work
 * the same as through drizzle.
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
