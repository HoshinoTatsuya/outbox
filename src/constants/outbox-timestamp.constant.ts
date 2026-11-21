import { deepFreeze } from '../deep-freeze';

/** Как хранится время в колонках таблицы (`defineOutboxTable`, `outboxTableSql`). */
export const OUTBOX_TIMESTAMP = {
  /** `timestamp with time zone` — для новых таблиц. */
  zoned: 'zoned',
  /**
   * `timestamp WITHOUT time zone` со СТЕННЫМ временем зоны процесса — форма
   * таблиц, перешедших с TypeORM: чтение и запись как у драйвера pg.
   */
  naiveLocal: 'naive-local',
} as const;

deepFreeze(OUTBOX_TIMESTAMP);
