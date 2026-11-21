import type { OutboxCoalescingOptions } from './outbox-coalescing-options.type';
import type { OutboxFairness } from './outbox-fairness.type';
import type { OutboxOrdering } from './outbox-ordering.type';

/**
 * Настройки outbox (вход `resolveOutboxConfig` и `OutboxStore`). Не заданное —
 * `OUTBOX_DEFAULTS`; почему каждое значение такое — там же.
 */
export interface OutboxOptions {
  /** Имя таблицы (`[a-z_][a-z0-9_]*`, не длиннее 63). */
  readonly table: string;
  /** Схема таблицы; не задана — `search_path` соединения. */
  readonly schema?: string;
  readonly batchSize?: number;
  readonly drainBudgetMs?: number;
  readonly dispatchConcurrency?: number;
  readonly maxAttempts?: number;
  readonly deadAfterMs?: number;
  readonly deliveryTimeoutMs?: number;
  readonly backoffBaseMs?: number;
  readonly backoffMaxMs?: number;
  readonly backoffMultiplier?: number;
  readonly backpressureDelayMs?: number;
  /**
   * Возраст захвата, после которого DISPATCHING считается брошенным и снова
   * захватывается. Не задан — выводится из худшего прохода; задан — обязан
   * быть больше худшего прохода и не больше двух.
   */
  readonly reclaimStuckAfterMs?: number;
  readonly publishedRetentionMs?: number;
  readonly pruneBatchSize?: number;
  readonly pruneMaxBatchesPerRun?: number;
  readonly insertBatchSize?: number;
  readonly lastErrorMaxLength?: number;
  readonly maxPayloadBytes?: number;
  readonly reclaimMarginMs?: number;
  /**
   * Канал `pg_notify`: `enqueue` шлёт уведомление в транзакции вызывающего
   * (уходит при COMMIT), `OutboxWakeup` на нём будит релей сразу. Не задан —
   * только опрос.
   */
  readonly notifyChannel?: string;
  /** Порядок доставки внутри агрегата (`OUTBOX_ORDERING`). По умолчанию порядка нет. */
  readonly ordering?: OutboxOrdering;
  /** Захват по кругу между `aggregate_type` (`OUTBOX_FAIRNESS`). По умолчанию — по времени. */
  readonly fairness?: OutboxFairness;
  /** Колонка `headers` (заголовки события, `traceparent`); таблице нужна та же опция. */
  readonly headers?: boolean;
  /** Статус REJECTED для вердикта `reject`. По умолчанию выключен. */
  readonly rejected?: boolean;
  /** Слияние событий одного ключа. По умолчанию выключено. */
  readonly coalescing?: OutboxCoalescingOptions;
}
