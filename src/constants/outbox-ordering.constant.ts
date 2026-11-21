import { deepFreeze } from '../deep-freeze';

/** Порядок доставки (опция хранилища `ordering`). Без опции порядка по ключу нет. */
export const OUTBOX_ORDERING = {
  /**
   * FIFO по агрегату (`aggregate_type` + `aggregate_id`): захват берёт только
   * СТАРЕЙШЕЕ недоставленное событие агрегата, и пока оно в доставке или на
   * повторе, следующие ждут. Нужен индекс `indexNames.aggregateOrder`. DEAD и
   * REJECTED очередь агрегата не держат: после них идёт следующее событие.
   */
  aggregate: 'aggregate',
} as const;

deepFreeze(OUTBOX_ORDERING);
