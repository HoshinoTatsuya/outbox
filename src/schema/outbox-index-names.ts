import { outboxConstraintName } from './outbox-constraint-name';
import type { OutboxTableOptions } from './outbox-table-options.type';

/**
 * Имена индексов: заданные или `<таблица>_<колонки>_idx`; необязательных
 * индексов (окно слияния, порядок агрегата, справедливость) без имени нет.
 *
 * Имя длиннее 63 байт — отказ: Postgres молча обрезает идентификатор, и
 * проверка по имени вечно не находила бы индекс, а два обрезанных имени
 * длинной таблицы совпали бы — второй индекс молча не создался бы.
 */
export const outboxIndexNames = (
  options: Pick<OutboxTableOptions, 'name' | 'indexNames'>,
): {
  statusNextAttempt: string;
  statusPublishedAt: string;
  claimOrder: string;
  aggregateEvent: string | null;
  aggregateOrder: string | null;
  fairness: string | null;
} => {
  const names = {
    statusNextAttempt: options.indexNames?.statusNextAttempt ?? `${options.name}_status_next_attempt_idx`,
    statusPublishedAt: options.indexNames?.statusPublishedAt ?? `${options.name}_status_published_at_idx`,
    claimOrder: options.indexNames?.claimOrder ?? `${options.name}_claim_order_idx`,
    aggregateEvent: options.indexNames?.aggregateEvent ?? null,
    aggregateOrder: options.indexNames?.aggregateOrder ?? null,
    fairness: options.indexNames?.fairness ?? null,
  };
  for (const [key, name] of Object.entries(names)) {
    if (name !== null) {
      outboxConstraintName(`indexNames.${key}`, name);
    }
  }
  return names;
};
