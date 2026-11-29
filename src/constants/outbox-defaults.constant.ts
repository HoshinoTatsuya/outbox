import { deepFreeze } from '../deep-freeze';

/** Milliseconds in a second, minute, hour and day, for readable values below. */
const SECOND = 1_000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;

/**
 * Default setting values. Derived from measurements and failure analyses (below is
 * why each one); the reclaim window does NOT live here: it is derived from the delivery
 * ceiling (`resolveOutboxConfig`).
 */
export const OUTBOX_DEFAULTS = {
  /** Events per pass. */
  batchSize: 200,
  /**
   * Budget of a series of "drain" passes in one relay tick: while the batch is full,
   * the next claim happens at once, but no longer than this. Without the series the relay ceiling is
   * `batchSize / pollIntervalMs` (100 events/s at 200 and 2 s). `0` means one
   * pass per tick.
   */
  drainBudgetMs: 10 * SECOND,
  /** Concurrent deliveries per pass (a sliding window, not chunks). */
  dispatchConcurrency: 25,
  /** Attempts before DEAD, together with `deadAfterMs`: DEAD when BOTH are exhausted. */
  maxAttempts: 10,
  /**
   * Lifetime before DEAD, however many attempts were spent. DEAD at the 10th attempt
   * comes after ~31 min of backoffs, so any receiver outage
   * longer than half an hour would send the backlog to DEAD, and a transport failure cannot be told
   * apart from a failure of the event itself by the answer. A day survives an outage; the cost of
   * a poisoned event is ~150 extra attempts. 0 means DEAD by attempts alone.
   */
  deadAfterMs: DAY,
  /**
   * Delivery wait ceiling for one request. Without it an answer that never
   * comes holds the pass, and single-flight holds all delivery of the process until
   * a restart. The outcome is an ordinary failure with backoff.
   */
  deliveryTimeoutMs: 20 * SECOND,
  /** Exponential backoff base and the jitter ceiling. */
  backoffBaseMs: 5 * SECOND,
  /** Backoff cap (jitter is added on top). */
  backoffMaxMs: 10 * MINUTE,
  /** The pause doubles with each attempt. */
  backoffMultiplier: 2,
  /**
   * The pause after a "retry later" refusal: the attempt is not spent, the event type is not
   * claimed until the pause ends. The probe costs at most `dispatchConcurrency`
   * refusals every 30 s; after the load drops, delivery resumes within the same 30 s.
   */
  backpressureDelayMs: 30 * SECOND,
  /** How long PUBLISHED and REJECTED are kept before deletion (a window for triage). */
  publishedRetentionMs: 3 * DAY,
  /** Rows per pruning DELETE. */
  pruneBatchSize: 5_000,
  /** DELETE ceiling for one pruning run. */
  pruneMaxBatchesPerRun: 20,
  /** Rows in one INSERT: 13 parameters × 500 = 6,500, below the protocol limit. */
  insertBatchSize: 500,
  /** Longer failure texts are truncated in `last_error`. */
  lastErrorMaxLength: 1_000,
  /**
   * Payload ceiling in JSON bytes, refused before the write. Without a ceiling an event of
   * tens of megabytes passes the INSERT, and then every claim pulls it into the relay memory
   * together with the batch.
   */
  maxPayloadBytes: 1_048_576,
  /**
   * Lower margin of the reclaim window above the worst pass: for releasing stuck ones,
   * the claim and the marks (4 statements per batch). The derived window is the worst pass
   * plus the larger of `deliveryTimeoutMs` and the margin: with a short delivery
   * ceiling, one wave of it is not enough for the database work.
   */
  reclaimMarginMs: 10 * SECOND,
} as const;

deepFreeze(OUTBOX_DEFAULTS);
