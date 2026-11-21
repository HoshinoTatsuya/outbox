import type { OutboxIdDefault } from '../types/outbox-id-default.type';
import type { OutboxTimestampMode } from '../types/outbox-timestamp-mode.type';

/**
 * Форма таблицы. Для таблицы, которая уже есть, значения обязаны повторять её
 * снимок drizzle-kit (имена PK и индексов, DEFAULT id, тип времени) — тогда
 * `drizzle-kit generate` не видит изменений.
 */
export interface OutboxTableOptions {
  readonly name: string;
  /**
   * Схема Postgres таблицы (`"схема"."имя"` в DDL, `pgSchema` в схеме drizzle);
   * не задана — без схемы, по `search_path`. Хранилищу — та же опция `schema`.
   */
  readonly schema?: string;
  readonly timestamps: OutboxTimestampMode;
  /** Именованное ограничение PK; не задано — PRIMARY KEY колонки (`<имя>_pkey`). */
  readonly primaryKeyName?: string;
  /** По умолчанию `gen_random_uuid()`. */
  readonly idDefault?: OutboxIdDefault;
  readonly indexNames?: {
    /** Захват и backlog: (status, next_attempt_at). */
    readonly statusNextAttempt?: string;
    /** Прунинг: (status, published_at). */
    readonly statusPublishedAt?: string;
    /**
     * Порядок захвата: (created_at, id) ТОЛЬКО по строкам PENDING и DISPATCHING
     * (частичный). Без него захват на большом backlog'е сортирует весь готовый
     * backlog на каждом опросе: замер на 1 млн строк — 286 мс против 4,7 мс.
     */
    readonly claimOrder?: string;
    /** Поиск окна слияния: (aggregate_id, event_type). Задан — индекс создаётся; нужен с опцией `coalescing`. */
    readonly aggregateEvent?: string;
    /**
     * Порядок внутри агрегата: (aggregate_type, aggregate_id, created_at, id)
     * по PENDING и DISPATCHING. Задан — индекс создаётся; нужен с опцией
     * хранилища `ordering: OUTBOX_ORDERING.aggregate`.
     */
    readonly aggregateOrder?: string;
    /**
     * Справедливость между типами агрегатов: (aggregate_type, created_at, id)
     * по PENDING и DISPATCHING. Задан — индекс создаётся; нужен с опцией
     * хранилища `fairness: OUTBOX_FAIRNESS.aggregateType`.
     */
    readonly fairness?: string;
  };
  /**
   * Колонка `headers jsonb` (заголовки события: `traceparent` и т. п.). Включена —
   * в схеме и DDL; хранилищу нужна та же опция `headers: true`. У существующей
   * таблицы — миграцией `ALTER TABLE … ADD COLUMN headers jsonb` (без
   * переписи таблицы).
   */
  readonly headers?: boolean;
}
