import { OUTBOX_BACKLOG_STATUS } from '../constants/outbox-backlog-status.constant';
import { TIMER_MAX_DELAY_MS } from '../constants/timer-max-delay.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxErrorText } from '../errors/outbox-error-text';
import { outboxValueText } from '../errors/outbox-value-text';
import { nonThrowingOutboxLogger } from '../ports/non-throwing-outbox-logger';
import { safeOutboxMetrics } from '../ports/safe-outbox-metrics';
import { consoleOutboxLogger } from '../relay/console-outbox-logger';
import type { OutboxStallWatch } from '../stall/outbox-stall-watch';
import type { OutboxStore } from '../store/outbox-store';
import type { OutboxBacklogStats } from '../types/outbox-backlog-stats.type';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';

/** Milliseconds in a second: metrics are in seconds. */
const MS_PER_SECOND = 1_000;

/** Maintenance dependencies. */
export interface OutboxMaintenanceDeps {
  readonly store: OutboxStore;
  readonly metrics?: OutboxMetrics;
  /** Stall notices; its groups get their own "waiting since" in the metric. */
  readonly stallWatch?: OutboxStallWatch;
  readonly logger?: OutboxLogger;
  readonly clock?: () => Date;
  /**
   * `ANALYZE` of the table after a backlog spike: PENDING ≥ `minPending` and
   * `factor` times more than at the previous ANALYZE of this process (the count
   * resets when it drops below `minPending / factor`). Stale
   * statistics lead the claim through the whole not-ready head of the order index.
   * Default `{ minPending: 10_000, factor: 10 }`; `false` turns it off.
   * A failure (no table owner rights) gives one log entry, and then it is off.
   */
  readonly analyzeOnSurge?: { readonly minPending: number; readonly factor: number } | false;
}

/** Maintenance timer periods. */
export interface OutboxMaintenanceIntervals {
  /** Backlog polling into metrics (like the scrape period). */
  readonly backlogIntervalMs: number;
  /** Pruning of delivered messages older than retention. */
  readonly pruneIntervalMs: number;
}

const interval = (field: string, value: number): number => {
  if (!Number.isInteger(value) || value < 1 || value > TIMER_MAX_DELAY_MS) {
    throw new OutboxConfigError(field, `expected an integer from 1 to ${TIMER_MAX_DELAY_MS}`);
  }
  return value;
};

/**
 * Outbox maintenance separate from the relay: backlog and pruning are needed even when
 * there is nothing to deliver. It runs on every replica: pruning is bounded and idempotent,
 * the gauge of each replica has its own series.
 */
export class OutboxMaintenance {
  private readonly _logger: OutboxLogger;

  private readonly _clock: () => Date;

  private _timers: NodeJS.Timeout[] = [];

  private _pruning: Promise<number> | null = null;

  private _collecting: Promise<OutboxBacklogStats | null> | null = null;

  /** A metrics port without throws: collection is called from a timer, a throw would crash the process. */
  private readonly _metrics: OutboxMetrics | undefined;

  /** PENDING at the last ANALYZE; `null` after a drop or if there was none yet. */
  private _analyzedAtPending: number | null = null;

  /** ANALYZE failed (rights): we do not try again and do not flood the log. */
  private _analyzeDisabled = false;

  /** Reading the horizon failed: one log entry. */
  private _horizonFailed = false;

  public constructor(private readonly _deps: OutboxMaintenanceDeps) {
    this._logger = nonThrowingOutboxLogger(_deps.logger ?? consoleOutboxLogger);
    this._clock = _deps.clock ?? (() => new Date());
    this._metrics = safeOutboxMetrics(_deps.metrics, this._logger);
    const surge = _deps.analyzeOnSurge;
    if (surge !== undefined && surge !== false) {
      interval('analyzeOnSurge.minPending', surge.minPending);
      if (!Number.isFinite(surge.factor) || surge.factor <= 1) {
        throw new OutboxConfigError(
          'analyzeOnSurge.factor',
          `expected a number > 1, got ${outboxValueText(surge.factor)}`,
        );
      }
    }
  }

  public start(intervals: OutboxMaintenanceIntervals): void {
    const backlogMs = interval('backlogIntervalMs', intervals.backlogIntervalMs);
    const pruneMs = interval('pruneIntervalMs', intervals.pruneIntervalMs);
    if (this._timers.length > 0) {
      throw new Error('outbox: maintenance is already started');
    }
    // Freshness counts from the start: a collection that never succeeded after a rollout is
    // the same failure as a collection that stopped succeeding.
    this._metrics?.collected(this._clock().getTime() / MS_PER_SECOND);
    this._timers = [
      setInterval(() => {
        void this.collect();
      }, backlogMs),
      setInterval(() => {
        void this.prune();
      }, pruneMs),
    ];
    for (const timer of this._timers) {
      timer.unref();
    }
  }

  /**
   * Clear the timers and wait for the running collection and pruning. `deadlineMs` is the wait
   * ceiling (as in `OutboxRelay.stop`): a hung query (the database does not answer) would otherwise
   * hold the process stop without a limit. At the deadline, a warning and
   * return; the running query finishes on its own.
   */
  public async stop(options: { readonly deadlineMs?: number } = {}): Promise<void> {
    const { deadlineMs } = options;
    if (
      deadlineMs !== undefined &&
      (!Number.isInteger(deadlineMs) || deadlineMs < 0 || deadlineMs > TIMER_MAX_DELAY_MS)
    ) {
      throw new OutboxConfigError('deadlineMs', `expected an integer from 0 to ${TIMER_MAX_DELAY_MS}`);
    }
    for (const timer of this._timers) {
      clearInterval(timer);
    }
    this._timers = [];
    const running = Promise.all([this._pruning, this._collecting]);
    if (deadlineMs === undefined) {
      await running;
      return;
    }
    let timer: NodeJS.Timeout | undefined;
    try {
      const outcome = await Promise.race([
        running.then(() => 'done' as const),
        new Promise<'expired'>((resolve) => {
          timer = setTimeout(() => resolve('expired'), deadlineMs);
        }),
      ]);
      if (outcome === 'expired') {
        this._logger.warn(
          `[outbox] maintenance stop: the running collection or pruning did not finish within ${deadlineMs} ms; ` +
            'maintenance released, the query will finish on its own',
        );
      }
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Backlog snapshot → metrics and stall watch. A failure gives a log entry
   * and `null`; the `collected` mark is NOT set then, and the freshness rule
   * sees that collection stopped.
   */
  public async collect(): Promise<OutboxBacklogStats | null> {
    // Single-flight: on a large backlog count(*) takes longer than the period, and
    // collections would otherwise pile up, eating the connection pool together with the relay.
    if (this._collecting !== null) {
      return await this._collecting;
    }
    this._collecting = this._collect().finally(() => {
      this._collecting = null;
    });
    return await this._collecting;
  }

  private async _collect(): Promise<OutboxBacklogStats | null> {
    const { store, stallWatch } = this._deps;
    const metrics = this._metrics;
    let stats: OutboxBacklogStats;
    try {
      stats = await store.backlogStats(stallWatch?.watchedGroups() ?? {});
    } catch (error) {
      this._logger.error(`[outbox] backlog collection failed: ${outboxErrorText(error)}`, error);
      return null;
    }
    const now = this._clock().getTime();
    // No PENDING gives 0; a time that could not be determined (Invalid Date from
    // ±infinity in the column) gives +Inf: "could not determine" must fire the
    // "older than the threshold" rule, not look like a fresh queue.
    const ageSeconds = (at: Date | null): number => {
      if (at === null) {
        return 0;
      }
      const age = (now - at.getTime()) / MS_PER_SECOND;
      return Number.isNaN(age) ? Number.POSITIVE_INFINITY : Math.max(0, age);
    };

    metrics?.backlog(OUTBOX_BACKLOG_STATUS.pending, stats.pending);
    metrics?.backlog(OUTBOX_BACKLOG_STATUS.dead, stats.dead);
    metrics?.oldestPendingAge(ageSeconds(stats.oldestPendingAt));
    for (const [group, at] of Object.entries(stats.oldestPendingAtByGroup)) {
      metrics?.oldestPendingAge(ageSeconds(at), group);
    }
    metrics?.backlog(OUTBOX_BACKLOG_STATUS.dispatching, stats.dispatching);
    metrics?.collected(now / MS_PER_SECOND);
    try {
      await stallWatch?.observe(stats, now);
    } catch (error) {
      // Collection is called from a timer: a rejection here would crash the process.
      this._logger.error(`[outbox] stall watch failed: ${outboxErrorText(error)}`, error);
    }
    await this._observeHorizon(now);
    await this._analyzeOnSurge(stats.pending);
    return stats;
  }

  /** The cleanup horizon goes to the metric and the watch, if anyone needs it. A failure gives one log entry. */
  private async _observeHorizon(now: number): Promise<void> {
    const { store, stallWatch } = this._deps;
    if (this._metrics?.horizon === undefined && stallWatch?.wantsHorizon() !== true) {
      return;
    }
    try {
      const horizon = await store.horizon();
      this._horizonFailed = false;
      this._metrics?.horizon?.(horizon);
      await stallWatch?.observeHorizon(horizon, now);
    } catch (error) {
      if (!this._horizonFailed) {
        this._horizonFailed = true;
        this._logger.warn(`[outbox] reading the cleanup horizon failed: ${outboxErrorText(error)}`);
      }
    }
  }

  /** ANALYZE after a backlog spike (`analyzeOnSurge`). */
  private async _analyzeOnSurge(pending: number): Promise<void> {
    const surge = this._deps.analyzeOnSurge ?? { minPending: 10_000, factor: 10 };
    if (surge === false || this._analyzeDisabled) {
      return;
    }
    if (pending < surge.minPending) {
      // Hysteresis: only a DROP (below minPending / factor) resets the count, not
      // oscillation around the threshold; otherwise every threshold crossing would give an ANALYZE.
      if (pending < surge.minPending / surge.factor) {
        this._analyzedAtPending = null;
      }
      return;
    }
    if (this._analyzedAtPending !== null && pending < surge.factor * this._analyzedAtPending) {
      return;
    }
    try {
      await this._deps.store.analyze();
      this._analyzedAtPending = pending;
      this._logger.log(`[outbox] ANALYZE after a backlog spike: PENDING ${pending}`);
    } catch (error) {
      this._analyzeDisabled = true;
      this._logger.warn(
        `[outbox] ANALYZE after a spike failed and will not be tried again: ${outboxErrorText(error)}; ` +
          'it needs table owner rights (or MAINTAIN), otherwise only autovacuum updates statistics',
      );
    }
  }

  /**
   * Pruning of PUBLISHED and REJECTED older than retention: with bounded DELETEs, at
   * most `pruneMaxBatchesPerRun` per run. Single-flight: a run that comes
   * during the previous one gets its result. A failure gives a log entry, the result is
   * how much was deleted so far.
   *
   * Hitting the run ceiling with something older than retention still left gives
   * a warning and `metrics.pruned(n, true)`: the ceiling × run frequency is the
   * limit of the event rate (100 thousand per 6 h ≈ 4.6 events/s); above it the table
   * grows forever, while the log used to write a cheerful "deleted 100000".
   */
  public async prune(): Promise<number> {
    if (this._pruning !== null) {
      return await this._pruning;
    }
    this._pruning = this._prune().finally(() => {
      this._pruning = null;
    });
    return await this._pruning;
  }

  private async _prune(): Promise<number> {
    const { store } = this._deps;
    const cutoff = new Date(this._clock().getTime() - store.config.publishedRetentionMs);
    const { pruneBatchSize, pruneMaxBatchesPerRun } = store.config;
    let total = 0;
    let full = 0;
    let capped = false;
    try {
      for (let i = 0; i < pruneMaxBatchesPerRun; i += 1) {
        const deleted = await store.prune(cutoff);
        total += deleted;
        if (deleted < pruneBatchSize) {
          break;
        }
        full += 1;
      }
      capped = full === pruneMaxBatchesPerRun && (await store.hasPrunable(cutoff));
    } catch (error) {
      this._logger.error(`[outbox] pruning failed (deleted ${total}): ${outboxErrorText(error)}`, error);
    }
    if (capped) {
      this._logger.warn(
        `[outbox] pruning hit the run ceiling: deleted ${total} (pruneBatchSize ${pruneBatchSize} × ` +
          `pruneMaxBatchesPerRun ${pruneMaxBatchesPerRun}), there are more delivered messages older than retention; ` +
          'the table grows; raise the ceiling or run pruning more often',
      );
    } else if (total > 0) {
      this._logger.log(`[outbox] delivered events deleted: ${total}`);
    }
    this._metrics?.pruned?.(total, capped);
    return total;
  }
}
