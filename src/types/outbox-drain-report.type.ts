/** Result of a "drain" pass (`OutboxRelay.drain`): passes in a row while the batch is full. */
export interface OutboxDrainReport {
  /** Passes done; 0 means someone else's pass was running (single-flight). */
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
   * The last batch was full, and the `drainBudgetMs` budget ran out: a backlog
   * is left, the next tick continues. A growing share of such ticks means the relay does not
   * keep up with the flow.
   */
  readonly budgetExhausted: boolean;
}
