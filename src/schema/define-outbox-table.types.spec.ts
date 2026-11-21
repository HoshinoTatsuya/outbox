import { getTableConfig } from 'drizzle-orm/pg-core';

import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import { defineOutboxTable, type OutboxTableWithHeaders } from './define-outbox-table';

/**
 * Типы таблицы. Отдельный файл: ошибка типов роняет компиляцию всего файла
 * спеки, и проверка типов не должна утаскивать с собой проверки поведения.
 */
describe('defineOutboxTable: тип таблицы', () => {
  it('headers: true — колонка headers есть и в рантайме, и в типе таблицы', () => {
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

  it('без headers — колонки нет ни в рантайме, ни в типе', () => {
    const table = defineOutboxTable({ name: 'ob_plain', timestamps: OUTBOX_TIMESTAMP.zoned });

    // @ts-expect-error — у таблицы без опции headers колонки headers нет.
    const absent: unknown = table.headers;

    expect(absent).toBeUndefined();
  });
});
