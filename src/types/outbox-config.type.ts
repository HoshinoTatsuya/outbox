import type { OutboxCoalescingOptions } from './outbox-coalescing-options.type';
import type { OutboxFairness } from './outbox-fairness.type';
import type { OutboxOrdering } from './outbox-ordering.type';

/** Checked settings: everything is set, the reclaim window is derived (`resolveOutboxConfig`). */
export interface OutboxConfig {
  readonly table: string;
  readonly schema: string | null;
  readonly batchSize: number;
  /** Budget of a series of "drain" passes per tick; 0 means one pass. */
  readonly drainBudgetMs: number;
  readonly dispatchConcurrency: number;
  readonly maxAttempts: number;
  readonly deadAfterMs: number;
  readonly deliveryTimeoutMs: number;
  readonly backoffBaseMs: number;
  readonly backoffMaxMs: number;
  readonly backoffMultiplier: number;
  readonly backpressureDelayMs: number;
  /** ⌈batchSize / dispatchConcurrency⌉ waves of `deliveryTimeoutMs`. */
  readonly worstPassMs: number;
  readonly reclaimStuckAfterMs: number;
  readonly publishedRetentionMs: number;
  readonly pruneBatchSize: number;
  readonly pruneMaxBatchesPerRun: number;
  readonly insertBatchSize: number;
  readonly lastErrorMaxLength: number;
  readonly maxPayloadBytes: number;
  readonly reclaimMarginMs: number;
  readonly notifyChannel: string | null;
  readonly ordering: OutboxOrdering | null;
  readonly fairness: OutboxFairness | null;
  readonly headers: boolean;
  readonly rejected: boolean;
  readonly coalescing: OutboxCoalescingOptions | null;
}
