/** Индекс таблицы outbox, каким он обязан быть: имя, колонки, частичность. */
export interface OutboxIndexSpec {
  /** Ключ в `indexNames`. */
  readonly key:
    | 'statusNextAttempt'
    | 'statusPublishedAt'
    | 'claimOrder'
    | 'aggregateEvent'
    | 'aggregateOrder'
    | 'fairness';
  readonly name: string;
  /** Колонки btree по порядку. */
  readonly columns: readonly string[];
  /** Частичный индекс — `status IN (…)` этих статусов; `null` — полный. */
  readonly statuses: readonly string[] | null;
}
