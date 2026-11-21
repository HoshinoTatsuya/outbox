import { deepFreeze } from '../deep-freeze';

/** Справедливость захвата (опция хранилища `fairness`). Без опции — строго по `created_at`. */
export const OUTBOX_FAIRNESS = {
  /**
   * По кругу между значениями `aggregate_type` (арендатор, тип сущности —
   * что потребитель туда пишет): пачка набирается первыми событиями каждого
   * значения, затем вторыми и т. д. Один шумный источник с миллионом событий
   * не задерживает остальных. Нужен индекс `indexNames.fairness`; цена
   * захвата растёт с числом РАЗНЫХ значений с готовыми событиями.
   */
  aggregateType: 'aggregate-type',
} as const;

deepFreeze(OUTBOX_FAIRNESS);
