import { deepFreeze } from '../deep-freeze';

/** Чем индекс таблицы негоден (`OutboxStore.checkIndexes`). */
export const OUTBOX_INDEX_PROBLEM = {
  /** Индекса с этим именем нет (или нет самой таблицы). */
  missing: 'missing',
  /**
   * Индекс есть, но `indisvalid = false`: `CREATE INDEX CONCURRENTLY` упал
   * посреди сборки. Планировщик его не использует, а `IF NOT EXISTS` при
   * повторе миграции его пропустит — нужен `DROP INDEX CONCURRENTLY` и
   * пересборка.
   */
  invalid: 'invalid',
  /** Имя то, а определение другое: колонки, их порядок, предикат или метод. */
  definition: 'definition',
} as const;

deepFreeze(OUTBOX_INDEX_PROBLEM);
