import { OutboxDatabaseError } from '../errors/outbox-database.error';
import { outboxValueText } from '../errors/outbox-value-text';
import type { OutboxQueryResult } from '../types/outbox-executor.type';

/**
 * Число строк, затронутых INSERT/UPDATE/DELETE, — из `rowCount` ответа формы
 * pg `QueryResult`. Не число (исполнитель другой формы: `count` вместо
 * `rowCount`, обёртка, потерявшая поле) — отказ, а не 0: «не знаю, сколько»,
 * прочитанное как «ни одной», у `OutboxInbox.once` молча пропускало обработку
 * сообщения, а у прунинга — обрывало его после первой пачки.
 */
export const outboxAffectedRows = (operation: string, result: OutboxQueryResult): number => {
  const count: unknown = result.rowCount;
  if (typeof count !== 'number' || !Number.isInteger(count) || count < 0) {
    throw new OutboxDatabaseError(
      operation,
      undefined,
      `исполнитель не сообщил число затронутых строк (rowCount: ${outboxValueText(count)}) — ` +
        'нужен ответ формы pg QueryResult (drizzle над node-postgres, pgExecutor)',
      undefined,
    );
  }
  return count;
};
