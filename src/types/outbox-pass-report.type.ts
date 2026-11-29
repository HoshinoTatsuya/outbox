/** Result of one relay pass (`OutboxRelay.runOnce`). */
export interface OutboxPassReport {
  /** The pass did not start: the previous one is running (single-flight). */
  readonly skipped: boolean;
  readonly claimed: number;
  /** Delivery requests (with the `coalescing` option, fewer than `claimed`). */
  readonly deliveries: number;
  readonly published: number;
  readonly failed: number;
  readonly dead: number;
  readonly deferred: number;
  readonly rejected: number;
  /** Marks that did not find the row in our claim. */
  readonly stale: number;
  /** Marks that failed with a database error (a reclaim brings the event back). */
  readonly markErrors: number;
  /** Types paused by backpressure at the end of the pass. */
  readonly pausedTypes: readonly string[];
}
