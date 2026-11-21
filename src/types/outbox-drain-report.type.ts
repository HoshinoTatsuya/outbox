/** Итог прохода «досуха» (`OutboxRelay.drain`): проходы подряд, пока пачка полная. */
export interface OutboxDrainReport {
  /** Проходов выполнено; 0 — шёл чужой проход (single-flight). */
  readonly passes: number;
  readonly claimed: number;
  readonly deliveries: number;
  readonly published: number;
  readonly failed: number;
  readonly dead: number;
  readonly deferred: number;
  readonly rejected: number;
  readonly stale: number;
  readonly markErrors: number;
  /**
   * Последняя пачка была полной, а бюджет `drainBudgetMs` кончился: backlog
   * остался, следующий тик продолжит. Растущая доля таких тиков — релей не
   * успевает за потоком.
   */
  readonly budgetExhausted: boolean;
}
