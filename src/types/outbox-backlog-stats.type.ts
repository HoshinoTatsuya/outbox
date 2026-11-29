/**
 * A backlog snapshot. "Waiting since" is the moment from which the event is deliverable: for one never
 * sent, `next_attempt_at` (a coalescing window waits ON PURPOSE and
 * does not count as lag), for one already sent (an attempt or a backpressure
 * refusal), `created_at` (otherwise backoff and the pause would move the count forward,
 * and a dead receiver would look like a fresh queue).
 */
export interface OutboxBacklogStats {
  readonly pending: number;
  readonly dead: number;
  /** Claimed and not marked yet. */
  readonly dispatching: number;
  /** Since when the oldest PENDING has been waiting; null means no PENDING. */
  readonly oldestPendingAt: Date | null;
  /** The same per type group (`backlogStats(groups)`); a group without PENDING has null. */
  readonly oldestPendingAtByGroup: Readonly<Record<string, Date | null>>;
  /**
   * The PENDING count per type group (`backlogStats(groups)` always fills it).
   * Optional for snapshots assembled by hand: without it a stall
   * notice carries `groupPending: null`.
   */
  readonly pendingByGroup?: Readonly<Record<string, number>>;
}
