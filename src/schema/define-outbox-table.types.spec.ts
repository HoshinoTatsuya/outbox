import { getTableConfig } from 'drizzle-orm/pg-core';

import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import { defineOutboxTable, type OutboxTableWithHeaders } from './define-outbox-table';

/**
 * Table types. A separate file: a type error fails the compilation of the whole spec
 * file, and the type check must not drag the behaviour checks down with it.
 */
describe('defineOutboxTable: table type', () => {
  it('headers: true gives the headers column both at runtime and in the table type', () => {
    const table: OutboxTableWithHeaders = defineOutboxTable({
      name: 'ob_typed',
      timestamps: OUTBOX_TIMESTAMP.zoned,
      headers: true,
    });

    const headers = table.headers;

    expect([headers.name, getTableConfig(table).columns.map((column) => column.name)]).toEqual([
      'headers',
      expect.arrayContaining(['headers']),
    ]);
  });

  it('without headers there is no column, neither at runtime nor in the type', () => {
    const table = defineOutboxTable({ name: 'ob_plain', timestamps: OUTBOX_TIMESTAMP.zoned });

    // @ts-expect-error: a table without the headers option has no headers column.
    const absent: unknown = table.headers;

    expect(absent).toBeUndefined();
  });
});
