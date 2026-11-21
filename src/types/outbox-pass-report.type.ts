/** Итог одного прохода релея (`OutboxRelay.runOnce`). */
export interface OutboxPassReport {
  /** Проход не начат: идёт предыдущий (single-flight). */
  readonly skipped: boolean;
  readonly claimed: number;
  /** Запросов доставки (с опцией `coalescing` — меньше `claimed`). */
  readonly deliveries: number;
  readonly published: number;
  readonly failed: number;
  readonly dead: number;
  readonly deferred: number;
  readonly rejected: number;
  /** Отметок, не нашедших строку в нашем захвате. */
  readonly stale: number;
  /** Отметок, упавших отказом базы (событие вернёт перехват). */
  readonly markErrors: number;
  /** Типы на паузе backpressure к концу прохода. */
  readonly pausedTypes: readonly string[];
}
