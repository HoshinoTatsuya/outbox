/** How events of one key (event type + `aggregateId`) are coalesced. */
export interface OutboxCoalescingRule {
  /** Sending is postponed by this much after the last merge… */
  readonly quietMs: number;
  /** …but no further than this from the window creation. */
  readonly maxDelayMs: number;
  /**
   * A payload carrying everything both events carried. Does not mutate the arguments.
   * Called on write (a window in the database) and on delivery (several windows of a key in
   * one batch), so it must be associative.
   */
  merge(target: unknown, source: unknown): unknown;
}
