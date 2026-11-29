import { OUTBOX_STALL_NOTICE } from '../constants/outbox-stall-notice.constant';
import { TIMER_MAX_DELAY_MS } from '../constants/timer-max-delay.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxErrorText } from '../errors/outbox-error-text';
import { outboxValueText } from '../errors/outbox-value-text';
import { consoleOutboxLogger } from '../relay/console-outbox-logger';
import type { OutboxBacklogStats } from '../types/outbox-backlog-stats.type';
import type { OutboxHorizon } from '../types/outbox-horizon.type';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxStallGroup } from '../types/outbox-stall-group.type';
import type { OutboxStallNotice } from '../types/outbox-stall-notice.type';

/** Stall watch settings. */
export interface OutboxStallWatchOptions {
  /** Type groups with their own threshold; an empty group set is refused. */
  readonly groups: Readonly<Record<string, OutboxStallGroup>>;
  /** A reminder about the same episode and about DEAD growth: no more often than this. */
  readonly repeatMs: number;
  /** How long to wait for the notification channel: sending without a ceiling would hold metric collection. */
  readonly sendTimeoutMs: number;
  /** Sending a notice; the text and the channel belong to the caller. */
  readonly notify: (notice: OutboxStallNotice) => Promise<unknown>;
  readonly logger?: OutboxLogger;
  /**
   * Cleanup horizon watch (`OutboxStore.horizon`, on every backlog
   * collection): a horizon holder older than `maxXminAgeMs` (or
   * `maxXminAgeXids` transactions, since the time is not visible for other roles) gives
   * `horizon-held`; a pass over the claim index head costing more than
   * `maxClaimHeadBuffers` gives `claim-head-bloated`. One signal per episode, as for
   * groups. At least one threshold is required.
   */
  readonly horizon?: {
    readonly maxXminAgeMs?: number;
    readonly maxXminAgeXids?: number;
    readonly maxClaimHeadBuffers?: number;
  };
}

const positive = (field: string, value: number): void => {
  if (!Number.isInteger(value) || value < 1 || value > TIMER_MAX_DELAY_MS) {
    throw new OutboxConfigError(field, `expected an integer from 1 to ${TIMER_MAX_DELAY_MS}`);
  }
};

/**
 * Stalled delivery notices: for installations where the service itself tells
 * people, not Prometheus rules. One signal per episode, not per
 * failure:
 *
 *  - the oldest PENDING of a group waits longer than its `lagMs`: `stalled` (a reminder
 *    at most every `repeatMs`); once cleared: `recovered`. Groups are by type: types
 *    with different receivers have different norms (a queue that is normally empty, and
 *    a queue where deferral is the norm), and a shared threshold would either wake people for nothing or
 *    stay silent;
 *  - the DEAD count grew: `dead-letters`. The count starts from the first observation
 *    of the process: old DEAD are not resent after a restart (nobody removes them
 *    by themselves, and every deploy would repeat the same thing).
 *
 * The state is in process memory: with several replicas, each one notifies.
 * A failure or silence of the channel does not crash the watch: a log entry.
 *
 * An episode is marked only after the channel ANSWERS: a send that did not get through
 * (a failure or silence longer than `sendTimeoutMs`) is repeated on the next
 * observation, not after `repeatMs`, and the DEAD growth is not lost meanwhile.
 * Silence counts as "not sent": a notice that arrives after the ceiling
 * gives a duplicate, which is cheaper than a miss.
 */
export class OutboxStallWatch {
  private readonly _logger: OutboxLogger;

  /** When a group's stall was reported; no entry means no episode. */
  private readonly _notifiedAt = new Map<string, number>();

  private _deadReported: number | null = null;

  private _deadNotifiedAt: number | null = null;

  /** Horizon episodes: when they were reported; no entry means no episode. */
  private readonly _horizonNotifiedAt = new Map<'horizon' | 'claim-head', number>();

  public constructor(private readonly _options: OutboxStallWatchOptions) {
    const names = Object.keys(_options.groups);
    if (names.length === 0) {
      throw new OutboxConfigError('groups', 'empty group set');
    }
    for (const name of names) {
      const group = _options.groups[name];
      if (group === undefined || group.eventTypes.length === 0) {
        throw new OutboxConfigError(`groups[${name}].eventTypes`, 'empty type list');
      }
      positive(`groups[${name}].lagMs`, group.lagMs);
    }
    positive('repeatMs', _options.repeatMs);
    positive('sendTimeoutMs', _options.sendTimeoutMs);
    const horizon = _options.horizon;
    if (horizon !== undefined) {
      const limits = Object.entries(horizon).filter(([, value]) => value !== undefined);
      if (limits.length === 0) {
        throw new OutboxConfigError(
          'horizon',
          'no threshold at all: set maxXminAgeMs, maxXminAgeXids or maxClaimHeadBuffers',
        );
      }
      for (const [field, value] of limits) {
        positive(`horizon.${field}`, value as number);
      }
    }
    this._logger = _options.logger ?? consoleOutboxLogger;
  }

  /** Group types: the argument of `OutboxStore.backlogStats`. */
  public watchedGroups(): Record<string, readonly string[]> {
    return Object.fromEntries(
      Object.entries(this._options.groups).map(([name, group]) => [name, [...group.eventTypes]]),
    );
  }

  /** Whether this watch needs the horizon (`OutboxMaintenance` then reads it). */
  public wantsHorizon(): boolean {
    return this._options.horizon !== undefined;
  }

  /** The cleanup horizon: the "held" episode and the "index head is expensive" episode. */
  public async observeHorizon(horizon: OutboxHorizon, now: number): Promise<void> {
    const limits = this._options.horizon;
    if (limits === undefined) {
      return;
    }
    const held =
      (limits.maxXminAgeMs !== undefined &&
        horizon.xminAgeMs !== null &&
        horizon.xminAgeMs >= limits.maxXminAgeMs) ||
      (limits.maxXminAgeXids !== undefined &&
        horizon.xminAgeXids !== null &&
        horizon.xminAgeXids >= limits.maxXminAgeXids);
    await this._episode(
      'horizon',
      held,
      now,
      (repeat) => ({
        kind: OUTBOX_STALL_NOTICE.horizonHeld,
        xminAgeMs: horizon.xminAgeMs,
        xminAgeXids: horizon.xminAgeXids,
        holder: horizon.holder,
        repeat,
      }),
      { kind: OUTBOX_STALL_NOTICE.horizonReleased },
    );
    if (limits.maxClaimHeadBuffers !== undefined) {
      await this._episode(
        'claim-head',
        horizon.claimHeadBuffers >= limits.maxClaimHeadBuffers,
        now,
        (repeat) => ({
          kind: OUTBOX_STALL_NOTICE.claimHeadBloated,
          buffers: horizon.claimHeadBuffers,
          repeat,
        }),
        { kind: OUTBOX_STALL_NOTICE.claimHeadRecovered, buffers: horizon.claimHeadBuffers },
      );
    }
  }

  /** Result of a backlog poll: group episodes and DEAD growth. `now` is epoch milliseconds. */
  public async observe(stats: OutboxBacklogStats, now: number): Promise<void> {
    // An unusable now (the clock returned Invalid Date) would make the lag NaN, and
    // every episode would be cleared with a false recovered.
    if (!Number.isFinite(now)) {
      throw new RangeError(
        `outbox.stallWatch.observe: now — expected epoch milliseconds, got ${outboxValueText(now)}`,
      );
    }
    for (const [name, group] of Object.entries(this._options.groups)) {
      await this._observeGroup(name, group, stats, now);
    }
    await this._observeDead(stats.dead, now);
  }

  private async _observeGroup(
    name: string,
    group: OutboxStallGroup,
    stats: OutboxBacklogStats,
    now: number,
  ): Promise<void> {
    const oldest = stats.oldestPendingAtByGroup[name] ?? null;
    const lagMs = oldest === null ? 0 : now - oldest.getTime();
    const notifiedAt = this._notifiedAt.get(name);
    const groupPending = stats.pendingByGroup?.[name] ?? null;
    // The wait time could not be determined (`±infinity` in the column gives Invalid Date):
    // "could not determine" is a stall, not "cleared"; otherwise the episode would be cleared
    // with a false recovered.
    const unknown = Number.isNaN(lagMs);
    if (unknown) {
      this._logger.warn(
        `[outbox] group ${name}: the wait time of the oldest PENDING could not be determined (${outboxValueText(oldest)}); ` +
          'treating it as a stall; look for ±infinity in next_attempt_at / created_at',
      );
    }

    if (!unknown && !(lagMs >= group.lagMs)) {
      if (
        notifiedAt !== undefined &&
        (await this._send({
          kind: OUTBOX_STALL_NOTICE.recovered,
          group: name,
          pending: stats.pending,
          groupPending,
        }))
      ) {
        this._notifiedAt.delete(name);
      }
      return;
    }
    if (notifiedAt !== undefined && now - notifiedAt < this._options.repeatMs) {
      return;
    }
    const delivered = await this._send({
      kind: OUTBOX_STALL_NOTICE.stalled,
      group: name,
      lagMs,
      repeat: notifiedAt !== undefined,
      pending: stats.pending,
      groupPending,
    });
    if (delivered) {
      this._notifiedAt.set(name, now);
    }
  }

  /** An episode with one signal: start, a reminder at most every `repeatMs`, end. */
  private async _episode(
    key: 'horizon' | 'claim-head',
    active: boolean,
    now: number,
    started: (repeat: boolean) => OutboxStallNotice,
    ended: OutboxStallNotice,
  ): Promise<void> {
    const notifiedAt = this._horizonNotifiedAt.get(key);
    if (!active) {
      if (notifiedAt !== undefined && (await this._send(ended))) {
        this._horizonNotifiedAt.delete(key);
      }
      return;
    }
    if (notifiedAt !== undefined && now - notifiedAt < this._options.repeatMs) {
      return;
    }
    if (await this._send(started(notifiedAt !== undefined))) {
      this._horizonNotifiedAt.set(key, now);
    }
  }

  private async _observeDead(dead: number, now: number): Promise<void> {
    if (this._deadReported === null || dead < this._deadReported) {
      this._deadReported = dead;
      return;
    }
    if (dead === this._deadReported) {
      return;
    }
    if (this._deadNotifiedAt !== null && now - this._deadNotifiedAt < this._options.repeatMs) {
      return;
    }
    // The reference point moves only after the channel answers: otherwise the growth
    // of a notice that did not get through would be lost forever.
    const added = dead - this._deadReported;
    if (await this._send({ kind: OUTBOX_STALL_NOTICE.deadLetters, added, total: dead })) {
      this._deadReported = dead;
      this._deadNotifiedAt = now;
    }
  }

  /** Whether it got through: the channel answered with success within `sendTimeoutMs`. */
  private async _send(notice: OutboxStallNotice): Promise<boolean> {
    let timer: NodeJS.Timeout | undefined;
    let expired = false;
    const sending = Promise.resolve().then(() => this._options.notify(notice));
    // A failure that comes AFTER the ceiling is no longer seen by the race: without its own
    // handler it would not reach the log (and would become an unhandled rejection).
    sending.catch((error: unknown) => {
      if (expired) {
        this._logger.warn(
          `[outbox] notice ${notice.kind} failed after the ceiling of ${this._options.sendTimeoutMs} ms: ` +
            outboxErrorText(error),
        );
      }
    });
    try {
      // The race outcome is "the channel answered", not an error: waiting for the channel without a limit is not allowed.
      const answered = await Promise.race([
        sending.then(() => true),
        new Promise<boolean>((resolve) => {
          timer = setTimeout(() => resolve(false), this._options.sendTimeoutMs);
          timer.unref();
        }),
      ]);
      if (!answered) {
        expired = true;
        this._logger.warn(
          `[outbox] the notification channel did not answer within ${this._options.sendTimeoutMs} ms (${notice.kind})`,
        );
      }
      return answered;
    } catch (error) {
      this._logger.warn(`[outbox] notice ${notice.kind} not sent: ${outboxErrorText(error)}`);
      return false;
    } finally {
      clearTimeout(timer);
    }
  }
}
