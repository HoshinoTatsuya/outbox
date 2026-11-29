import { deepFreeze } from '../deep-freeze';

/**
 * Outcome of delivering one event: the `result` label of the delivery counter
 * (`OutboxMetrics.delivered`).
 */
export const OUTBOX_DELIVERY_RESULT = {
  /** Delivered (including the `satisfied` verdict). */
  published: 'published',
  /** Attempt spent, retry with backoff (or DEAD). */
  failed: 'failed',
  /** Deferral without spending an attempt. */
  deferred: 'deferred',
  /** A final refusal by the receiver (the `rejected` option). */
  rejected: 'rejected',
} as const;

/** The closed set of the `result` label: the metrics adapter creates the series at zero on start. */
export const OUTBOX_DELIVERY_RESULTS = [
  OUTBOX_DELIVERY_RESULT.published,
  OUTBOX_DELIVERY_RESULT.failed,
  OUTBOX_DELIVERY_RESULT.deferred,
  OUTBOX_DELIVERY_RESULT.rejected,
] as const;

deepFreeze(OUTBOX_DELIVERY_RESULT);

deepFreeze(OUTBOX_DELIVERY_RESULTS);
