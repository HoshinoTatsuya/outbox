import { OUTBOX_COALESCING_STAGE } from '../constants/outbox-coalescing-stage.constant';
import { OUTBOX_DELIVERY_RESULT } from '../constants/outbox-delivery-result.constant';
import { OUTBOX_FAIL_OUTCOME } from '../constants/outbox-fail-outcome.constant';
import { OUTBOX_MARK_OPERATION } from '../constants/outbox-mark-operation.constant';
import { OUTBOX_VERDICT } from '../constants/outbox-verdict.constant';
import { TIMER_MAX_DELAY_MS } from '../constants/timer-max-delay.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { OutboxDeliveryTimeoutError } from '../errors/outbox-delivery-timeout.error';
import { outboxErrorText } from '../errors/outbox-error-text';
import { OutboxRelayStoppingError } from '../errors/outbox-relay-stopping.error';
import { nonThrowingOutboxLogger } from '../ports/non-throwing-outbox-logger';
import { safeOutboxMetrics } from '../ports/safe-outbox-metrics';
import type { OutboxClassifier } from '../types/outbox-classifier.type';
import type { OutboxDelivery } from '../types/outbox-delivery.type';
import type { OutboxDrainReport } from '../types/outbox-drain-report.type';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMarkOperation } from '../types/outbox-mark-operation.type';
import type { OutboxMessage } from '../types/outbox-message.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';
import type { OutboxPassReport } from '../types/outbox-pass-report.type';
import type { OutboxVerdict } from '../types/outbox-verdict.type';
import { allSettledWithConcurrency } from './all-settled-with-concurrency';
import { consoleOutboxLogger } from './console-outbox-logger';
import { defaultOutboxClassifier } from './default-outbox-classifier';
import { groupForDispatch } from './group-for-dispatch';
import type { OutboxRelayDeps } from './outbox-relay-deps.type';
import { withinCeiling } from './within-ceiling';

/** Outcome of one delivery request. */
interface Outcome {
  readonly verdict: OutboxVerdict;
  readonly reason: string;
  /** Interrupted by the relay stop: back to PENDING without an attempt and without a type pause. */
  readonly released?: boolean;
}

/** Pass state: the first backpressure refusal for each type. */
type Deferrals = Map<string, string>;

const EMPTY_REPORT: OutboxPassReport = {
  skipped: true,
  claimed: 0,
  deliveries: 0,
  published: 0,
  failed: 0,
  dead: 0,
  deferred: 0,
  rejected: 0,
  stale: 0,
  markErrors: 0,
  pausedTypes: [],
};

/**
 * At-least-once delivery: a pass claims a batch, delivers it through the port with a sliding
 * window and a ceiling on each request, and marks the outcomes, only in
 * its own claim.
 *
 * Replicas. The relay runs on every replica, no leader is needed: the claim is exclusive
 * by itself (`FOR UPDATE SKIP LOCKED`); the cost is one extra index query per replica per
 * poll. Delivery is NOT deduplicated: a repeat is possible (a mark failed,
 * a pass longer than the reclaim window, a stop in the middle of a pass), the receiver must
 * be idempotent.
 *
 * Deferral (`defer`): the first backpressure refusal in a pass stops
 * calls to the receiver of THAT type: its other events are deferred
 * without being sent, and the type is not claimed until the pause ends. The pause is per type:
 * overload of one receiver does not hold delivery to others.
 *
 * A failure of the pass itself (database unavailable) does not crash the process: the events stay
 * PENDING/DISPATCHING, the next pass or a reclaim picks them up.
 */
export class OutboxRelay {
  /** Default wait ceiling for marks after an interruption at the stop deadline. */
  private static readonly _STOP_MARKS_TIMEOUT_MS = 5_000;

  private readonly _classify: OutboxClassifier;

  private readonly _logger: OutboxLogger;

  private readonly _clock: () => Date;

  /** A metrics port without throws (`safeOutboxMetrics`). */
  private readonly _metrics: OutboxMetrics | undefined;

  /** Until when a type is not claimed: its receiver refused with backpressure. */
  private readonly _pausedUntil = new Map<string, number>();

  private _running: Promise<OutboxPassReport> | null = null;

  /** The running "drain" pass (single-flight of the tick). */
  private _draining: Promise<OutboxDrainReport> | null = null;

  /** Start generation: `stop()` changes it, and a "drain" pass does not start the next pass. */
  private _generation = 0;

  /** A wakeup came during a series: after it, one more (an event may have been written after the claim). */
  private _wakePending = false;

  private _unsubscribe: (() => void) | null = null;

  /** Stop at the deadline: interrupts the running deliveries of the pass. */
  private _stopping = new AbortController();

  private _timer: NodeJS.Timeout | null = null;

  public constructor(private readonly _deps: OutboxRelayDeps) {
    this._classify = _deps.classify ?? defaultOutboxClassifier;
    this._logger = nonThrowingOutboxLogger(_deps.logger ?? consoleOutboxLogger);
    this._clock = _deps.clock ?? (() => new Date());
    this._metrics = safeOutboxMetrics(_deps.metrics, this._logger);
  }

  /**
   * Polling every `pollIntervalMs`; each tick is a "drain" pass (`drain`):
   * a full batch means the next claim at once, within `drainBudgetMs`. The timer
   * does not hold the process (`unref`).
   */
  public start(pollIntervalMs: number): void {
    if (!Number.isInteger(pollIntervalMs) || pollIntervalMs < 1 || pollIntervalMs > TIMER_MAX_DELAY_MS) {
      throw new OutboxConfigError('pollIntervalMs', `expected an integer from 1 to ${TIMER_MAX_DELAY_MS}`);
    }
    if (this._timer !== null) {
      throw new Error('outbox: relay is already started');
    }
    if (this._stopping.signal.aborted) {
      this._stopping = new AbortController();
    }
    this._timer = setInterval(() => {
      void this.drain();
    }, pollIntervalMs);
    this._timer.unref();
    this._unsubscribe = this._deps.wakeup?.subscribe(() => this._wake()) ?? null;
  }

  /**
   * Stops polling and waits for the running pass: on shutdown it finishes
   * the marks. `deadlineMs` is the wait ceiling: the worst pass lasts up to
   * `deliveryTimeoutMs` per delivery window, while the pod grace period is tens of seconds.
   * At the deadline the running deliveries are interrupted, their events go back to PENDING
   * without spending an attempt (otherwise SIGKILL would leave them DISPATCHING until the reclaim
   * window, and every deploy would give a delay and repeats); the pass finishes
   * the marks, but no longer than `marksTimeoutMs` (5 s by default): a database
   * that stopped answering would otherwise hold the stop without a limit and outlive the
   * grace period. At this ceiling `stop` returns; events still
   * DISPATCHING come back through a reclaim.
   */
  public async stop(
    options: { readonly deadlineMs?: number; readonly marksTimeoutMs?: number } = {},
  ): Promise<void> {
    if (this._timer !== null) {
      clearInterval(this._timer);
      this._timer = null;
    }
    this._unsubscribe?.();
    this._unsubscribe = null;
    this._wakePending = false;
    // The running "drain" pass finishes the current pass and does not start the next one.
    this._generation += 1;
    const running = this._draining ?? this._running;
    if (running === null) {
      return;
    }
    const { deadlineMs } = options;
    if (deadlineMs === undefined) {
      await running;
      return;
    }
    if (!Number.isInteger(deadlineMs) || deadlineMs < 0 || deadlineMs > TIMER_MAX_DELAY_MS) {
      throw new OutboxConfigError('deadlineMs', `expected an integer from 0 to ${TIMER_MAX_DELAY_MS}`);
    }
    const marksTimeoutMs = options.marksTimeoutMs ?? OutboxRelay._STOP_MARKS_TIMEOUT_MS;
    if (!Number.isInteger(marksTimeoutMs) || marksTimeoutMs < 0 || marksTimeoutMs > TIMER_MAX_DELAY_MS) {
      throw new OutboxConfigError('marksTimeoutMs', `expected an integer from 0 to ${TIMER_MAX_DELAY_MS}`);
    }
    const timers: NodeJS.Timeout[] = [];
    const after = (ms: number): Promise<'expired'> =>
      new Promise((resolve) => {
        timers.push(setTimeout(() => resolve('expired'), ms));
      });
    try {
      const done = running.then(() => 'done' as const);
      if ((await Promise.race([done, after(deadlineMs)])) === 'done') {
        return;
      }
      this._stopping.abort(new OutboxRelayStoppingError(deadlineMs));
      if ((await Promise.race([done, after(marksTimeoutMs)])) === 'expired') {
        this._logger.warn(
          `[outbox] stop: the pass marks did not finish within ${marksTimeoutMs} ms after the deadline; ` +
            'relay released, events in DISPATCHING come back through a reclaim',
        );
      }
    } finally {
      for (const timer of timers) {
        clearTimeout(timer);
      }
    }
  }

  /**
   * Passes in a row while the claim brings a FULL batch: a "drain". One claim
   * per tick put a ceiling of `batchSize / pollIntervalMs` per replica: 100
   * events/s with batch 200 and a 2 s tick, while the same database gives tens
   * of thousands per second (measured in the README, "Guarantees & limits"). A partial batch means the backlog
   * is drained, wait for the tick. The `drainBudgetMs` budget bounds the series: a tick does not
   * hold the relay forever, the next one handles the rest; `0` means one pass per
   * tick. `stop()` interrupts the series between passes. Single-flight: a tick during
   * a running series gets its result.
   */
  public async drain(): Promise<OutboxDrainReport> {
    if (this._draining !== null) {
      return await this._draining;
    }
    this._draining = this._drain().finally(() => {
      this._draining = null;
      if (this._wakePending && this._timer !== null) {
        this._wakePending = false;
        void this.drain();
      }
    });
    return await this._draining;
  }

  /**
   * Wakeup: a series at once; during a series or a single pass, one more
   * series after them. During a single pass a series would at once get
   * "skipped" (single-flight) and end, and the wakeup would be lost.
   */
  private _wake(): void {
    if (this._timer === null) {
      return;
    }
    if (this._draining !== null || this._running !== null) {
      this._wakePending = true;
      return;
    }
    void this.drain();
  }

  /**
   * One pass. Single-flight: while the previous one runs, a new one does not start;
   * otherwise events would be doubled in flight.
   */
  public async runOnce(): Promise<OutboxPassReport> {
    if (this._running !== null) {
      return EMPTY_REPORT;
    }
    this._running = this._pass().finally(() => {
      this._running = null;
      // A wakeup during a single pass (not a series): a series after it.
      if (this._wakePending && this._draining === null && this._timer !== null) {
        this._wakePending = false;
        void this.drain();
      }
    });
    return await this._running;
  }

  private async _drain(): Promise<OutboxDrainReport> {
    const generation = this._generation;
    const { batchSize, drainBudgetMs } = this._deps.store.config;
    const startedAt = this._clock().getTime();
    const total = {
      passes: 0,
      claimed: 0,
      deliveries: 0,
      published: 0,
      failed: 0,
      dead: 0,
      deferred: 0,
      rejected: 0,
      stale: 0,
      markErrors: 0,
      budgetExhausted: false,
    };
    for (;;) {
      const report = await this.runOnce();
      if (report.skipped) {
        break;
      }
      total.passes += 1;
      total.claimed += report.claimed;
      total.deliveries += report.deliveries;
      total.published += report.published;
      total.failed += report.failed;
      total.dead += report.dead;
      total.deferred += report.deferred;
      total.rejected += report.rejected;
      total.stale += report.stale;
      total.markErrors += report.markErrors;
      if (report.claimed < batchSize || generation !== this._generation) {
        break;
      }
      if (this._clock().getTime() - startedAt >= drainBudgetMs) {
        total.budgetExhausted = true;
        break;
      }
    }
    return total;
  }

  private async _pass(): Promise<OutboxPassReport> {
    const { store } = this._deps;
    const config = store.config;
    const report = { ...EMPTY_REPORT, skipped: false, pausedTypes: [] as string[] };

    try {
      const retired = await store.retireStuck(this._clock());
      if (retired.length > 0) {
        report.dead += retired.length;
        this._logger.warn(
          `[outbox] ${retired.length} events went to DEAD without a delivery mark: attempts and lifetime were exhausted ` +
            `by reclaims (types: ${[...new Set(retired)].join(', ')})`,
        );
      }
      const batch = await store.claimBatch(config.batchSize, this._clock(), this._pausedTypes());
      report.claimed = batch.length;
      if (batch.length === 0) {
        report.pausedTypes = this._pausedTypes();
        return report;
      }

      const deliveries = groupForDispatch(batch, config.coalescing);
      report.deliveries = deliveries.length;
      if (batch.length > deliveries.length) {
        this._metrics?.coalesced?.(OUTBOX_COALESCING_STAGE.dispatch, batch.length - deliveries.length);
      }

      const deferrals: Deferrals = new Map();
      const settled = await allSettledWithConcurrency(deliveries, config.dispatchConcurrency, (delivery) =>
        this._deliver(delivery, deferrals),
      );

      const published: OutboxMessage[] = [];
      const rejected: Array<{ message: OutboxMessage; reason: string }> = [];
      const deferred: Array<{ message: OutboxMessage; reason: string }> = [];
      const failed: Array<{ message: OutboxMessage; reason: string }> = [];
      const released: Array<{ message: OutboxMessage; reason: string }> = [];
      for (const [i, delivery] of deliveries.entries()) {
        const result = settled[i];
        // `_deliver` does not throw; a failure here is a defect of the library itself, and it
        // must become a retry, not a delivery.
        const outcome: Outcome =
          result?.status === 'fulfilled'
            ? result.value
            : { verdict: OUTBOX_VERDICT.retry, reason: outboxErrorText(result?.reason) };
        for (const message of delivery.messages) {
          if (outcome.released === true) {
            released.push({ message, reason: outcome.reason });
          } else {
            this._sort(message, outcome, { published, rejected, deferred, failed });
          }
        }
      }

      const resumeAt = this._clock().getTime() + config.backpressureDelayMs;
      for (const eventType of deferrals.keys()) {
        this._pausedUntil.set(eventType, resumeAt);
      }

      const now = this._clock();
      // The success mark goes FIRST and each mark is isolated: a failure of one (the database
      // blinked) does not cancel the others. A mark that did not happen leaves the event
      // DISPATCHING; a reclaim brings it back.
      const marked = await this._isolated(report, OUTBOX_MARK_OPERATION.published, () =>
        store.markPublished(published, now),
      );
      report.published = marked ?? 0;
      this._stale(report, OUTBOX_MARK_OPERATION.published, marked === null ? 0 : published.length - marked);

      if (rejected.length > 0) {
        const done = await this._isolated(report, OUTBOX_MARK_OPERATION.rejected, () =>
          store.markRejected(rejected, now),
        );
        report.rejected = done ?? 0;
        this._stale(report, OUTBOX_MARK_OPERATION.rejected, done === null ? 0 : rejected.length - done);
        const [first] = rejected;
        if (first !== undefined) {
          this._logger.warn(
            `[outbox] receiver refused for good: ${rejected.length} events REJECTED; ` +
              `first ${first.message.id} (${first.message.eventType}): ${first.reason}`,
          );
        }
      }

      // Deferred ones and ones interrupted by the stop go in one statement. Interrupted ones go
      // to PENDING at once (without a pause and without jitter) and without an attempt: the next
      // process delivers them, not a reclaim through the window.
      if (deferred.length + released.length > 0) {
        const done = await this._isolated(report, OUTBOX_MARK_OPERATION.deferred, () =>
          store.markDeferredMany(
            [...deferred, ...released.map((item) => ({ ...item, delayMs: 0, jitter: false }))],
            now,
          ),
        );
        if (done !== null) {
          report.deferred += done.slice(0, deferred.length).filter(Boolean).length;
          this._stale(report, OUTBOX_MARK_OPERATION.deferred, done.filter((marked) => !marked).length);
        }
      }
      if (released.length > 0) {
        this._logger.warn(
          `[outbox] stop at the deadline: ${released.length} events returned to PENDING without spending an attempt`,
        );
      }

      if (failed.length > 0) {
        const outcomes = await this._isolated(report, OUTBOX_MARK_OPERATION.failed, () =>
          store.markFailedMany(failed, now),
        );
        for (const [i, outcome] of (outcomes ?? []).entries()) {
          const item = failed[i];
          if (outcome === OUTBOX_FAIL_OUTCOME.retry) {
            report.failed += 1;
          } else if (outcome === OUTBOX_FAIL_OUTCOME.dead && item !== undefined) {
            report.dead += 1;
            this._logger.error(
              `[outbox] event ${item.message.id} (${item.message.eventType}) went to DEAD after ` +
                `${item.message.attempts + 1} attempts: ${item.reason}`,
            );
          }
        }
        this._stale(
          report,
          OUTBOX_MARK_OPERATION.failed,
          (outcomes ?? []).filter((outcome) => outcome === OUTBOX_FAIL_OUTCOME.stale).length,
        );
      }

      if (report.deferred > 0) {
        this._logger.warn(
          `[outbox] receiver refused with backpressure: ${report.deferred}/${batch.length} deferred without spending ` +
            `an attempt, pause ${config.backpressureDelayMs} ms (${[...deferrals.keys()].join(', ')})`,
        );
      }
      if (failed.length > 0) {
        const [first] = failed;
        this._logger.warn(
          `[outbox] delivered ${report.published}/${batch.length}; retry with backoff: ${report.failed}, ` +
            `DEAD: ${report.dead}; first failure ${first?.message.id} (${first?.message.eventType}): ${first?.reason}`,
        );
      }
      if (report.stale > 0) {
        this._logger.warn(
          `[outbox] ${report.stale} marks did not find the row in their claim: it was reclaimed (a pass longer than ` +
            `the reclaim window of ${config.reclaimStuckAfterMs} ms?) or marked earlier`,
        );
      }
    } catch (error) {
      this._logger.error(`[outbox] relay pass failed: ${outboxErrorText(error)}`, error);
    }
    report.pausedTypes = this._pausedTypes();
    return report;
  }

  /** Delivering a request → outcome. Does not throw. */
  private async _deliver(delivery: OutboxDelivery, deferrals: Deferrals): Promise<Outcome> {
    const earlier = deferrals.get(delivery.eventType);
    if (earlier !== undefined) {
      return { verdict: OUTBOX_VERDICT.defer, reason: earlier };
    }
    try {
      await this._run(delivery);
      return { verdict: OUTBOX_VERDICT.satisfied, reason: '' };
    } catch (error) {
      const reason = outboxErrorText(error);
      if (error instanceof OutboxRelayStoppingError) {
        return { verdict: OUTBOX_VERDICT.defer, reason, released: true };
      }
      // The receiver's silence is not its verdict: the ceiling is always a retry.
      if (error instanceof OutboxDeliveryTimeoutError) {
        return { verdict: OUTBOX_VERDICT.retry, reason };
      }
      let verdict: OutboxVerdict;
      try {
        verdict = this._classify(error, delivery);
      } catch (classifyError) {
        verdict = OUTBOX_VERDICT.retry;
        this._logger.error(
          `[outbox] the failure classifier threw: ${outboxErrorText(classifyError)}`,
          classifyError,
        );
      }
      if (verdict === OUTBOX_VERDICT.defer && !deferrals.has(delivery.eventType)) {
        deferrals.set(delivery.eventType, reason);
      }
      return { verdict, reason };
    }
  }

  /**
   * Delivery with a ceiling, wrapped in `around`. The outcome is the outcome of the delivery ITSELF:
   * a wrapper that swallowed a failure does not turn it into "delivered", and one that did not
   * call the delivery is a failure. A repeated delivery call is rejected without
   * sending: the outcome is the first call's, and a wrapper throw is a failure, as always.
   */
  private async _run(delivery: OutboxDelivery): Promise<void> {
    const deliver = (): Promise<void> =>
      withinCeiling(
        this._deps.deliver,
        delivery,
        this._deps.store.config.deliveryTimeoutMs,
        this._stopping.signal,
      );
    const around = this._deps.around;
    if (around === undefined) {
      await deliver();
      return;
    }
    let ran = false;
    let failure: { error: unknown } | null = null;
    // Our own failure of the second call: a wrapper that rethrew exactly it does not change
    // the outcome, which belongs to the first call.
    const repeated = new Error(
      'outbox: the around wrapper must call the delivery exactly once; the repeat was rejected',
    );
    try {
      await around(delivery, async () => {
        // A second call (a retry inside the wrapper) would send the receiver the same
        // delivery again in the same pass: a failure for the wrapper, the outcome is the first one's.
        if (ran) {
          this._logger.error(
            `[outbox] the around wrapper called the delivery again (${delivery.eventType}); the second call was rejected`,
          );
          throw repeated;
        }
        ran = true;
        try {
          await deliver();
        } catch (error) {
          failure = { error };
          throw error;
        }
      });
    } catch (error) {
      if (error !== repeated) {
        failure ??= { error };
      }
    }
    if (failure !== null) {
      throw (failure as { error: unknown }).error;
    }
    if (!ran) {
      throw new Error('outbox: the around wrapper did not call the delivery');
    }
  }

  private _sort(
    message: OutboxMessage,
    outcome: Outcome,
    into: {
      published: OutboxMessage[];
      rejected: Array<{ message: OutboxMessage; reason: string }>;
      deferred: Array<{ message: OutboxMessage; reason: string }>;
      failed: Array<{ message: OutboxMessage; reason: string }>;
    },
  ): void {
    const metrics = this._metrics;
    switch (outcome.verdict) {
      case OUTBOX_VERDICT.satisfied:
        into.published.push(message);
        metrics?.delivered(message.eventType, OUTBOX_DELIVERY_RESULT.published);
        return;
      case OUTBOX_VERDICT.defer:
        into.deferred.push({ message, reason: outcome.reason });
        metrics?.delivered(message.eventType, OUTBOX_DELIVERY_RESULT.deferred);
        return;
      case OUTBOX_VERDICT.reject:
        // Without the option there is no REJECTED status: a final refusal is an ordinary retry,
        // the event reaches DEAD and triage instead of being lost.
        if (this._deps.store.config.rejected) {
          into.rejected.push({ message, reason: outcome.reason });
          metrics?.delivered(message.eventType, OUTBOX_DELIVERY_RESULT.rejected);
          return;
        }
        break;
      default:
        break;
    }
    into.failed.push({ message, reason: outcome.reason });
    metrics?.delivered(message.eventType, OUTBOX_DELIVERY_RESULT.failed);
  }

  /** A mark with failure isolation: `null` means the mark failed (a reclaim brings the event back). */
  private async _isolated<T>(
    report: { markErrors: number },
    operation: OutboxMarkOperation,
    mark: () => Promise<T>,
  ): Promise<T | null> {
    try {
      return await mark();
    } catch (error) {
      report.markErrors += 1;
      this._logger.error(
        `[outbox] mark ${operation} failed (a reclaim brings the event back): ${outboxErrorText(error)}`,
        error,
      );
      return null;
    }
  }

  private _stale(report: { stale: number }, operation: OutboxMarkOperation, count: number): void {
    if (count > 0) {
      report.stale += count;
      this._metrics?.staleMarks?.(operation, count);
    }
  }

  /** Types whose pause has not ended yet; expired pauses are removed (the map does not grow). */
  private _pausedTypes(): string[] {
    const now = this._clock().getTime();
    const paused: string[] = [];
    for (const [eventType, until] of this._pausedUntil) {
      if (now < until) {
        paused.push(eventType);
      } else {
        this._pausedUntil.delete(eventType);
      }
    }
    return paused;
  }
}
