import { OUTBOX_STALL_NOTICE } from '../constants/outbox-stall-notice.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import type { OutboxBacklogStats } from '../types/outbox-backlog-stats.type';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxStallNotice } from '../types/outbox-stall-notice.type';
import { OutboxStallWatch } from './outbox-stall-watch';

const T0 = 1_800_000_000_000;
const MINUTE = 60_000;
const REPEAT_MS = 60 * MINUTE;

const stats = (byGroup: Record<string, number | null>, dead = 0, pending = 5): OutboxBacklogStats => ({
  pending,
  dead,
  dispatching: 0,
  oldestPendingAt: null,
  oldestPendingAtByGroup: Object.fromEntries(
    Object.entries(byGroup).map(([group, waitedMs]) => [
      group,
      waitedMs === null ? null : new Date(T0 - waitedMs),
    ]),
  ),
});

describe('OutboxStallWatch: one signal per episode', () => {
  let sent: OutboxStallNotice[];
  let logger: { log: jest.Mock; warn: jest.Mock; error: jest.Mock };
  const watchOf = (notify?: (notice: OutboxStallNotice) => Promise<unknown>, sendTimeoutMs = 1_000) =>
    new OutboxStallWatch({
      groups: {
        incidents: { eventTypes: ['incident'], lagMs: 30 * MINUTE },
        analysis: { eventTypes: ['analysis'], lagMs: 15 * MINUTE },
      },
      repeatMs: REPEAT_MS,
      sendTimeoutMs,
      notify:
        notify ??
        (async (notice) => {
          sent.push(notice);
        }),
      logger: logger as unknown as OutboxLogger,
    });

  beforeEach(() => {
    sent = [];
    logger = { log: jest.fn(), warn: jest.fn(), error: jest.fn() };
  });

  it('below the threshold: silence; at the threshold: stalled; a repeat at most every repeatMs; cleared: recovered once', async () => {
    const watch = watchOf();

    await watch.observe(stats({ incidents: 30 * MINUTE - 1, analysis: null }), T0);
    await watch.observe(stats({ incidents: 30 * MINUTE, analysis: null }), T0);
    await watch.observe(stats({ incidents: 40 * MINUTE, analysis: null }), T0 + REPEAT_MS - 1);
    await watch.observe(stats({ incidents: 90 * MINUTE, analysis: null }), T0 + REPEAT_MS);
    await watch.observe(stats({ incidents: null, analysis: null }), T0 + REPEAT_MS);
    await watch.observe(stats({ incidents: null, analysis: null }), T0 + REPEAT_MS);

    expect(sent).toEqual([
      {
        kind: OUTBOX_STALL_NOTICE.stalled,
        group: 'incidents',
        lagMs: 30 * MINUTE,
        repeat: false,
        pending: 5,
        groupPending: null,
      },
      {
        kind: OUTBOX_STALL_NOTICE.stalled,
        group: 'incidents',
        // "Waiting since" is T0 − 90 min, the observation is repeatMs after T0.
        lagMs: 90 * MINUTE + REPEAT_MS,
        repeat: true,
        pending: 5,
        groupPending: null,
      },
      { kind: OUTBOX_STALL_NOTICE.recovered, group: 'incidents', pending: 5, groupPending: null },
    ]);
  });

  it('groups are independent: their own threshold and their own episode', async () => {
    const watch = watchOf();

    await watch.observe(stats({ incidents: 20 * MINUTE, analysis: 20 * MINUTE }), T0);

    expect(sent.map((notice) => notice.kind === OUTBOX_STALL_NOTICE.stalled && notice.group)).toEqual([
      'analysis',
    ]);
  });

  it('DEAD: the first observation is the reference point; growth gives a notice with the increase; within repeatMs, silence; a decrease gives a new reference point', async () => {
    const watch = watchOf();
    const dead = async (count: number, now: number) =>
      watch.observe(stats({ incidents: null, analysis: null }, count), now);

    await dead(4, T0);
    await dead(6, T0 + 1);
    await dead(9, T0 + 2);
    await dead(2, T0 + REPEAT_MS + 2);
    await dead(3, T0 + REPEAT_MS + 3);

    expect(sent).toEqual([
      { kind: OUTBOX_STALL_NOTICE.deadLetters, added: 2, total: 6 },
      { kind: OUTBOX_STALL_NOTICE.deadLetters, added: 1, total: 3 },
    ]);
  });

  it('a failure and silence of the channel do not crash the watch: a warning in the log', async () => {
    const failing = watchOf(async () => {
      throw new Error('channel down');
    });
    const silent = watchOf(() => new Promise(() => undefined), 20);

    await failing.observe(stats({ incidents: 60 * MINUTE, analysis: null }), T0);
    await silent.observe(stats({ incidents: 60 * MINUTE, analysis: null }), T0);

    expect(logger.warn.mock.calls.map(([text]) => String(text))).toEqual([
      '[outbox] notice stalled not sent: channel down',
      '[outbox] the notification channel did not answer within 20 ms (stalled)',
    ]);
  });

  it('the channel answered: not a single warning and not a single ceiling timer left', async () => {
    jest.useFakeTimers();
    try {
      const watch = watchOf(undefined, 60_000);

      await watch.observe(stats({ incidents: 60 * MINUTE, analysis: null }), T0);

      expect(sent).toHaveLength(1);
      expect(logger.warn).not.toHaveBeenCalled();
      // The wait ceiling is cleared on the answer: a hanging timer would hold a closure with the notice.
      expect(jest.getTimerCount()).toBe(0);
    } finally {
      jest.useRealTimers();
    }
  });

  it('the channel is silent longer than the ceiling: observe finishes at the ceiling, one warning', async () => {
    jest.useFakeTimers();
    try {
      const watch = watchOf(() => new Promise(() => undefined), 5_000);
      let done = false;

      const observing = watch.observe(stats({ incidents: 60 * MINUTE, analysis: null }), T0).then(() => {
        done = true;
      });
      await jest.advanceTimersByTimeAsync(4_999);
      const beforeCeiling = done;
      await jest.advanceTimersByTimeAsync(1);
      await observing;

      expect({ beforeCeiling, done }).toEqual({ beforeCeiling: false, done: true });
      expect(logger.warn.mock.calls.map(([text]) => String(text))).toEqual([
        '[outbox] the notification channel did not answer within 5000 ms (stalled)',
      ]);
    } finally {
      jest.useRealTimers();
    }
  });

  it('the channel failed AFTER the ceiling: the late failure is a log entry too, not a lost promise', async () => {
    jest.useFakeTimers();
    try {
      const watch = watchOf(
        () =>
          new Promise((_resolve, reject) => {
            setTimeout(() => reject(new Error('channel answered with a late failure')), 8_000);
          }),
        5_000,
      );

      const observing = watch.observe(stats({ incidents: 60 * MINUTE, analysis: null }), T0);
      await jest.advanceTimersByTimeAsync(5_000);
      await observing;
      await jest.advanceTimersByTimeAsync(3_000);

      expect(logger.warn.mock.calls.map(([text]) => String(text))).toEqual([
        '[outbox] the notification channel did not answer within 5000 ms (stalled)',
        '[outbox] notice stalled failed after the ceiling of 5000 ms: channel answered with a late failure',
      ]);
    } finally {
      jest.useRealTimers();
    }
  });

  it('the wait time could not be determined (Invalid Date from ±infinity): the episode is not cleared with a false recovered', async () => {
    const watch = watchOf();
    const invalid: OutboxBacklogStats = {
      ...stats({ incidents: null, analysis: null }),
      oldestPendingAtByGroup: { incidents: new Date(Number.NaN), analysis: null },
    };

    await watch.observe(stats({ incidents: 60 * MINUTE, analysis: null }), T0);
    await watch.observe(invalid, T0 + 1);
    await watch.observe(stats({ incidents: null, analysis: null }), T0 + 2);

    expect(sent.map((notice) => notice.kind)).toEqual([
      OUTBOX_STALL_NOTICE.stalled,
      OUTBOX_STALL_NOTICE.recovered,
    ]);
    expect(logger.warn.mock.calls.map(([text]) => String(text))).toEqual([
      expect.stringContaining('incidents: the wait time of the oldest PENDING could not be determined'),
    ]);
  });

  it('the wait time could not be determined without an episode gives stalled: "could not determine" does not mean "all is well"', async () => {
    const watch = watchOf();

    await watch.observe(
      {
        ...stats({ incidents: null, analysis: null }),
        oldestPendingAtByGroup: { incidents: new Date(Number.NaN), analysis: null },
      },
      T0,
    );

    expect(sent).toEqual([
      {
        kind: OUTBOX_STALL_NOTICE.stalled,
        group: 'incidents',
        lagMs: Number.NaN,
        repeat: false,
        pending: 5,
        groupPending: null,
      },
    ]);
  });

  it('an unusable now is a call refusal, not a quiet "no stall"', async () => {
    const watch = watchOf();

    await watch.observe(stats({ incidents: 60 * MINUTE, analysis: null }), T0);
    const error = await watch.observe(stats({ incidents: 60 * MINUTE, analysis: null }), Number.NaN).then(
      () => null,
      (failure: unknown) => failure,
    );

    expect(error).toBeInstanceOf(RangeError);
    expect(sent.map((notice) => notice.kind)).toEqual([OUTBOX_STALL_NOTICE.stalled]);
  });

  it('a group notice has the PENDING count of THIS group (groupPending), pending is the whole table', async () => {
    const watch = watchOf();
    const withGroups = (incidents: number | null): OutboxBacklogStats => {
      const snapshot = {
        ...stats({ incidents, analysis: null }, 0, 500),
        pendingByGroup: { incidents: incidents === null ? 0 : 3, analysis: 0 },
      };
      return snapshot;
    };

    await watch.observe(withGroups(60 * MINUTE), T0);
    await watch.observe(withGroups(null), T0 + 1);

    expect(sent).toEqual([
      {
        kind: OUTBOX_STALL_NOTICE.stalled,
        group: 'incidents',
        lagMs: 60 * MINUTE,
        repeat: false,
        pending: 500,
        groupPending: 3,
      },
      { kind: OUTBOX_STALL_NOTICE.recovered, group: 'incidents', pending: 500, groupPending: 0 },
    ]);
  });

  describe('cleanup horizon', () => {
    const horizon = (xminAgeMs: number | null, claimHeadBuffers = 1, xminAgeXids: number | null = 10) => ({
      xminAgeMs,
      xminAgeXids,
      holder:
        xminAgeMs === null
          ? null
          : { source: 'backend' as const, pid: 7, state: 'idle in transaction', name: 'report' },
      claimHeadBuffers,
    });
    const horizonWatch = (
      limits: NonNullable<ConstructorParameters<typeof OutboxStallWatch>[0]['horizon']>,
    ) =>
      new OutboxStallWatch({
        groups: { g: { eventTypes: ['t'], lagMs: 1 } },
        repeatMs: REPEAT_MS,
        sendTimeoutMs: 1_000,
        notify: async (notice) => {
          sent.push(notice);
        },
        logger: logger as unknown as OutboxLogger,
        horizon: limits,
      });

    it('held longer than the threshold: one signal per episode, a reminder at most every repeatMs, released gives released', async () => {
      const watch = horizonWatch({ maxXminAgeMs: 10 * MINUTE });

      await watch.observeHorizon(horizon(10 * MINUTE - 1), T0);
      await watch.observeHorizon(horizon(10 * MINUTE), T0);
      await watch.observeHorizon(horizon(20 * MINUTE), T0 + REPEAT_MS - 1);
      await watch.observeHorizon(horizon(80 * MINUTE), T0 + REPEAT_MS);
      await watch.observeHorizon(horizon(null), T0 + REPEAT_MS);
      await watch.observeHorizon(horizon(null), T0 + REPEAT_MS);

      expect(sent.map((notice) => [notice.kind, 'repeat' in notice ? notice.repeat : null])).toEqual([
        [OUTBOX_STALL_NOTICE.horizonHeld, false],
        [OUTBOX_STALL_NOTICE.horizonHeld, true],
        [OUTBOX_STALL_NOTICE.horizonReleased, null],
      ]);
      expect(sent[0]).toEqual({
        kind: OUTBOX_STALL_NOTICE.horizonHeld,
        xminAgeMs: 10 * MINUTE,
        xminAgeXids: 10,
        holder: { source: 'backend', pid: 7, state: 'idle in transaction', name: 'report' },
        repeat: false,
      });
    });

    it('a threshold in transactions for when the time of another session is not visible; the index head is its own episode', async () => {
      const watch = horizonWatch({ maxXminAgeXids: 1_000, maxClaimHeadBuffers: 500 });

      await watch.observeHorizon(horizon(null, 499, 999), T0);
      await watch.observeHorizon({ ...horizon(null, 500, 1_000), holder: null }, T0);
      await watch.observeHorizon(horizon(null, 2, null), T0);

      expect(sent.map((notice) => notice.kind)).toEqual([
        OUTBOX_STALL_NOTICE.horizonHeld,
        OUTBOX_STALL_NOTICE.claimHeadBloated,
        OUTBOX_STALL_NOTICE.horizonReleased,
        OUTBOX_STALL_NOTICE.claimHeadRecovered,
      ]);
    });

    it('without thresholds a setting refusal; without the option the horizon is not needed and not watched', async () => {
      expect(() => horizonWatch({})).toThrow(OutboxConfigError);
      expect(() => horizonWatch({ maxClaimHeadBuffers: 0 })).toThrow(OutboxConfigError);
      const plain = watchOf();

      await plain.observeHorizon(horizon(99 * MINUTE, 99_999), T0);

      expect({ wants: plain.wantsHorizon(), sent }).toEqual({ wants: false, sent: [] });
    });
  });

  describe('the first send did not get through: the episode is not marked, a repeat on the next observation, not after repeatMs', () => {
    /** A channel that fails on the first `failures` calls; records every attempt. */
    const flaky = (failures: number) => {
      const attempts: string[] = [];
      let left = failures;
      const notify = async (notice: OutboxStallNotice): Promise<void> => {
        attempts.push(notice.kind);
        if (left > 0) {
          left -= 1;
          throw new Error('channel down');
        }
        sent.push(notice);
      };
      return { attempts, notify };
    };

    it('stalled: a failure of the first send gives a repeat a minute later, repeat: false', async () => {
      const channel = flaky(1);
      const watch = watchOf(channel.notify);

      await watch.observe(stats({ incidents: 60 * MINUTE, analysis: null }), T0);
      await watch.observe(stats({ incidents: 61 * MINUTE, analysis: null }), T0 + MINUTE);
      await watch.observe(stats({ incidents: 62 * MINUTE, analysis: null }), T0 + 2 * MINUTE);

      expect(channel.attempts).toEqual([OUTBOX_STALL_NOTICE.stalled, OUTBOX_STALL_NOTICE.stalled]);
      expect(sent).toEqual([
        {
          kind: OUTBOX_STALL_NOTICE.stalled,
          group: 'incidents',
          lagMs: 61 * MINUTE + MINUTE,
          repeat: false,
          pending: 5,
          groupPending: null,
        },
      ]);
    });

    it('recovered: a send failure does not clear the episode, recovered goes out on the next observation', async () => {
      const attempts: string[] = [];
      let failRecovered = true;
      const watch = watchOf(async (notice) => {
        attempts.push(notice.kind);
        if (notice.kind === OUTBOX_STALL_NOTICE.recovered && failRecovered) {
          failRecovered = false;
          throw new Error('channel down');
        }
        sent.push(notice);
      });

      await watch.observe(stats({ incidents: 60 * MINUTE, analysis: null }), T0);
      await watch.observe(stats({ incidents: null, analysis: null }), T0 + MINUTE);
      await watch.observe(stats({ incidents: null, analysis: null }), T0 + 2 * MINUTE);
      await watch.observe(stats({ incidents: null, analysis: null }), T0 + 3 * MINUTE);

      expect(attempts).toEqual([
        OUTBOX_STALL_NOTICE.stalled,
        OUTBOX_STALL_NOTICE.recovered,
        OUTBOX_STALL_NOTICE.recovered,
      ]);
      expect(sent.map((notice) => notice.kind)).toEqual([
        OUTBOX_STALL_NOTICE.stalled,
        OUTBOX_STALL_NOTICE.recovered,
      ]);
    });

    it('dead-letters: a failure of the first send; the repeat carries the whole increase (added = 5) instead of losing it', async () => {
      const channel = flaky(1);
      const watch = watchOf(channel.notify);
      const dead = async (count: number, now: number) =>
        watch.observe(stats({ incidents: null, analysis: null }, count), now);

      await dead(0, T0);
      await dead(5, T0 + MINUTE);
      await dead(5, T0 + 2 * MINUTE);
      await dead(6, T0 + 3 * MINUTE);

      expect(channel.attempts).toEqual([OUTBOX_STALL_NOTICE.deadLetters, OUTBOX_STALL_NOTICE.deadLetters]);
      expect(sent).toEqual([{ kind: OUTBOX_STALL_NOTICE.deadLetters, added: 5, total: 5 }]);
    });

    it('horizon: a failure of the first send of horizon-held and claim-head-bloated; both are repeated, released after', async () => {
      const channel = flaky(2);
      const watch = new OutboxStallWatch({
        groups: { g: { eventTypes: ['t'], lagMs: 1 } },
        repeatMs: REPEAT_MS,
        sendTimeoutMs: 1_000,
        notify: channel.notify,
        logger: logger as unknown as OutboxLogger,
        horizon: { maxXminAgeMs: 10 * MINUTE, maxClaimHeadBuffers: 500 },
      });
      const held = { xminAgeMs: 20 * MINUTE, xminAgeXids: 10, holder: null, claimHeadBuffers: 900 };

      await watch.observeHorizon(held, T0);
      await watch.observeHorizon(held, T0 + MINUTE);
      await watch.observeHorizon({ ...held, xminAgeMs: 1, claimHeadBuffers: 1 }, T0 + 2 * MINUTE);

      expect(sent.map((notice) => [notice.kind, 'repeat' in notice ? notice.repeat : null])).toEqual([
        [OUTBOX_STALL_NOTICE.horizonHeld, false],
        [OUTBOX_STALL_NOTICE.claimHeadBloated, false],
        [OUTBOX_STALL_NOTICE.horizonReleased, null],
        [OUTBOX_STALL_NOTICE.claimHeadRecovered, null],
      ]);
      expect(channel.attempts).toHaveLength(6);
    });

    it('horizon: a send failure of horizon-released does not clear the episode, released goes out on the next observation', async () => {
      const attempts: string[] = [];
      let failReleased = true;
      const watch = new OutboxStallWatch({
        groups: { g: { eventTypes: ['t'], lagMs: 1 } },
        repeatMs: REPEAT_MS,
        sendTimeoutMs: 1_000,
        notify: async (notice) => {
          attempts.push(notice.kind);
          if (notice.kind === OUTBOX_STALL_NOTICE.horizonReleased && failReleased) {
            failReleased = false;
            throw new Error('channel down');
          }
          sent.push(notice);
        },
        logger: logger as unknown as OutboxLogger,
        horizon: { maxXminAgeMs: 10 * MINUTE },
      });
      const at = (xminAgeMs: number) => ({ xminAgeMs, xminAgeXids: 10, holder: null, claimHeadBuffers: 1 });

      await watch.observeHorizon(at(20 * MINUTE), T0);
      await watch.observeHorizon(at(1), T0 + MINUTE);
      await watch.observeHorizon(at(1), T0 + 2 * MINUTE);
      await watch.observeHorizon(at(1), T0 + 3 * MINUTE);

      expect(attempts).toEqual([
        OUTBOX_STALL_NOTICE.horizonHeld,
        OUTBOX_STALL_NOTICE.horizonReleased,
        OUTBOX_STALL_NOTICE.horizonReleased,
      ]);
    });

    it('the channel is silent longer than sendTimeoutMs, that is "not sent": a repeat on the next observation (a duplicate is cheaper than a miss)', async () => {
      jest.useFakeTimers();
      try {
        let calls = 0;
        const watch = watchOf(() => {
          calls += 1;
          return calls === 1 ? new Promise(() => undefined) : Promise.resolve();
        }, 5_000);

        const first = watch.observe(stats({ incidents: 60 * MINUTE, analysis: null }), T0);
        await jest.advanceTimersByTimeAsync(5_000);
        await first;
        await watch.observe(stats({ incidents: 61 * MINUTE, analysis: null }), T0 + MINUTE);
        await watch.observe(stats({ incidents: 62 * MINUTE, analysis: null }), T0 + 2 * MINUTE);

        expect(calls).toBe(2);
      } finally {
        jest.useRealTimers();
      }
    });
  });

  it('an empty group set, a group without types, an invalid threshold are a setting refusal', () => {
    const base = { repeatMs: 1, sendTimeoutMs: 1, notify: async () => undefined };
    const attempts = [
      () => new OutboxStallWatch({ ...base, groups: {} }),
      () => new OutboxStallWatch({ ...base, groups: { g: { eventTypes: [], lagMs: 1 } } }),
      () => new OutboxStallWatch({ ...base, groups: { g: { eventTypes: ['t'], lagMs: 0 } } }),
    ];

    for (const attempt of attempts) {
      expect(attempt).toThrow(OutboxConfigError);
    }
    expect(
      new OutboxStallWatch({ ...base, groups: { g: { eventTypes: ['t'], lagMs: 1 } } }).watchedGroups(),
    ).toEqual({
      g: ['t'],
    });
  });
});
