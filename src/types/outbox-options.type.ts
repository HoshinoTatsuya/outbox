import type { OutboxCoalescingOptions } from './outbox-coalescing-options.type';
import type { OutboxFairness } from './outbox-fairness.type';
import type { OutboxOrdering } from './outbox-ordering.type';

/**
 * Outbox settings (input of `resolveOutboxConfig` and `OutboxStore`). Anything not set comes from
 * `OUTBOX_DEFAULTS`; why each value is what it is, is explained there.
 */
export interface OutboxOptions {
  /** Table name (`[a-z_][a-z0-9_]*`, at most 63). */
  readonly table: string;
  /** Table schema; not set means the connection's `search_path`. */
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
   * The claim age after which DISPATCHING counts as abandoned and is again
   * claimed. Not set means it is derived from the worst pass; set means it must
   * be larger than the worst pass and at most two of them.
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
   * The `pg_notify` channel: `enqueue` sends a notification in the caller's transaction
   * (it goes out on COMMIT), and `OutboxWakeup` on it wakes the relay at once. Not set means
   * polling only.
   */
  readonly notifyChannel?: string;
  /** Delivery order within an aggregate (`OUTBOX_ORDERING`). No order by default. */
  readonly ordering?: OutboxOrdering;
  /** Round-robin claim between `aggregate_type` values (`OUTBOX_FAIRNESS`). By time by default. */
  readonly fairness?: OutboxFairness;
  /** The `headers` column (event headers, `traceparent`); the table needs the same option. */
  readonly headers?: boolean;
  /** The REJECTED status for the `reject` verdict. Off by default. */
  readonly rejected?: boolean;
  /** Coalescing events of one key. Off by default. */
  readonly coalescing?: OutboxCoalescingOptions;
}
