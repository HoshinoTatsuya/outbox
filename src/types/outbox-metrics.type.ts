import type { OutboxBacklogStatus } from './outbox-backlog-status.type';
import type { OutboxCoalescingStage } from './outbox-coalescing-stage.type';
import type { OutboxDeliveryResult } from './outbox-delivery-result.type';
import type { OutboxHorizon } from './outbox-horizon.type';
import type { OutboxMarkOperation } from './outbox-mark-operation.type';

/**
 * The metrics port. The caller writes the adapter (prom-client and so on): the series names are
 * its own. Option methods are optional.
 */
export interface OutboxMetrics {
  /** Delivery outcome of one event. */
  delivered(eventType: string, result: OutboxDeliveryResult): void;
  /** The number of events in a status. */
  backlog(status: OutboxBacklogStatus, count: number): void;
  /** How long the oldest PENDING has been waiting, seconds; `group` is a type group (`OutboxStallWatch`). */
  oldestPendingAge(seconds: number, group?: string): void;
  /**
   * Backlog collection succeeded (unix, seconds); before the first one, the start moment. Without
   * the mark, a collection failure would leave the series above at the last value, and
   * stall rules would read a frozen number.
   */
  collected(unixSeconds: number): void;
  /** Events were coalesced (the `coalescing` option). */
  coalesced?(stage: OutboxCoalescingStage, count: number): void;
  /**
   * Pass marks that did not find the row in their claim: the row was reclaimed
   * (a pass longer than the reclaim window) or marked earlier. A non-zero series is
   * a reason to check the reclaim window.
   */
  staleMarks?(operation: OutboxMarkOperation, count: number): void;
  /**
   * Result of a pruning run: deleted, and whether the run hit the ceiling
   * (`pruneBatchSize × pruneMaxBatchesPerRun`), leaving delivered events older than
   * retention. Hitting it again and again means pruning does not keep up, the table grows.
   */
  pruned?(deleted: number, capped: boolean): void;
  /**
   * The database cleanup horizon and the cost of the claim index head, on every backlog
   * collection, if the method is set (or `horizon` is set on the stall watch).
   */
  horizon?(horizon: OutboxHorizon): void;
}
