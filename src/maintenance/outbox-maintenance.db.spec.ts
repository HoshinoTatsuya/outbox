import { OUTBOX_BACKLOG_STATUS } from '../constants/outbox-backlog-status.constant';
import { OUTBOX_DEFAULTS } from '../constants/outbox-defaults.constant';
import { OUTBOX_STALL_NOTICE } from '../constants/outbox-stall-notice.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { OutboxStallWatch } from '../stall/outbox-stall-watch';
import { OutboxStore } from '../store/outbox-store';
import {
  closeTransaction,
  createOutboxTable,
  createTestDatabase,
  describeDb,
  openTransaction,
  pause,
  readRows,
  type Seed,
  seed,
  type TestDatabase,
} from '../testing/outbox-test-database';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';
import type { OutboxOptions } from '../types/outbox-options.type';
import { OutboxMaintenance } from './outbox-maintenance';

const TABLE = 'ob_maintenance';
const NOW = new Date('2026-11-01T12:00:00.000Z');
const at = (offsetMs: number): Date => new Date(NOW.getTime() + offsetMs);

/** Maintenance on a real database: backlog metrics, stall watch, pruning. */
describeDb('OutboxMaintenance on a real database', () => {
  let database: TestDatabase;
  let logger: { log: jest.Mock; warn: jest.Mock; error: jest.Mock };
  let metrics: {
    delivered: jest.Mock;
    backlog: jest.Mock;
    oldestPendingAge: jest.Mock;
    collected: jest.Mock;
  };

  const pool = () => database.pool;
  const put = (...rows: Seed[]): Promise<void> => seed(pool(), TABLE, ...rows);
  const maintenanceOf = (options: Partial<OutboxOptions> = {}, stallWatch?: OutboxStallWatch) =>
    new OutboxMaintenance({
      store: new OutboxStore(database.db, { table: TABLE, ...options }),
      metrics: metrics as unknown as OutboxMetrics,
      logger: logger as unknown as OutboxLogger,
      clock: () => NOW,
      ...(stallWatch === undefined ? {} : { stallWatch }),
    });

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE);
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await pool().query(`TRUNCATE ${TABLE}`);
    logger = { log: jest.fn(), warn: jest.fn(), error: jest.fn() };
    metrics = { delivered: jest.fn(), backlog: jest.fn(), oldestPendingAge: jest.fn(), collected: jest.fn() };
  });

  it('collect: backlog by status, age of the oldest (overall and per group), the collection mark; groups come from the stall watch', async () => {
    await put(
      { label: 'p-old', status: OUTBOX_STATUS.pending, eventType: 'watched', createdAt: at(-120_000) },
      { label: 'p-new', status: OUTBOX_STATUS.pending, eventType: 'other', createdAt: at(-30_000) },
      { label: 'dead', status: OUTBOX_STATUS.dead, createdAt: at(-1_000) },
    );
    const notify = jest.fn(async () => undefined);
    const watch = new OutboxStallWatch({
      groups: {
        watched: { eventTypes: ['watched'], lagMs: 60_000 },
        quiet: { eventTypes: ['nobody'], lagMs: 1 },
      },
      repeatMs: 3_600_000,
      sendTimeoutMs: 1_000,
      notify,
    });

    const stats = await maintenanceOf({}, watch).collect();

    expect(stats).toMatchObject({ pending: 2, dead: 1, pendingByGroup: { watched: 1, quiet: 0 } });
    expect(metrics.backlog.mock.calls).toEqual([
      [OUTBOX_BACKLOG_STATUS.pending, 2],
      [OUTBOX_BACKLOG_STATUS.dead, 1],
      [OUTBOX_BACKLOG_STATUS.dispatching, 0],
    ]);
    expect(metrics.oldestPendingAge.mock.calls).toEqual([[120], [120, 'watched'], [0, 'quiet']]);
    expect(metrics.collected.mock.calls).toEqual([[NOW.getTime() / 1_000]]);
    expect(notify.mock.calls).toEqual([
      [
        {
          kind: OUTBOX_STALL_NOTICE.stalled,
          group: 'watched',
          lagMs: 120_000,
          repeat: false,
          pending: 2,
          groupPending: 1,
        },
      ],
    ]);
  });

  it('collect: a database failure gives a log entry, null, and NO collection mark (the freshness rule sees that collection stopped)', async () => {
    const maintenance = maintenanceOf();
    await pool().query(`ALTER TABLE ${TABLE} RENAME TO ${TABLE}_away`);
    let stats: unknown;
    try {
      stats = await maintenance.collect();
    } finally {
      await pool().query(`ALTER TABLE ${TABLE}_away RENAME TO ${TABLE}`);
    }

    expect({
      stats,
      collected: metrics.collected.mock.calls.length,
      errors: logger.error.mock.calls.length,
    }).toEqual({
      stats: null,
      collected: 0,
      errors: 1,
    });
  });

  it('prune: delivered and rejected older than retention, in batches until the rest is smaller than a batch; DEAD and fresh ones stay', async () => {
    const old = at(-OUTBOX_DEFAULTS.publishedRetentionMs - 1);
    await put(
      ...Array.from({ length: 5 }, (_, i) => ({
        label: `p${i}`,
        status: i === 4 ? OUTBOX_STATUS.rejected : OUTBOX_STATUS.published,
        publishedAt: old,
        createdAt: old,
      })),
      { label: 'fresh', status: OUTBOX_STATUS.published, publishedAt: at(-1_000), createdAt: at(-1_000) },
      { label: 'dead', status: OUTBOX_STATUS.dead, publishedAt: old, createdAt: old },
    );
    const store = new OutboxStore(database.db, { table: TABLE, pruneBatchSize: 2 });
    const prune = jest.spyOn(store, 'prune');
    const maintenance = new OutboxMaintenance({
      store,
      logger: logger as unknown as OutboxLogger,
      clock: () => NOW,
    });

    const deleted = await maintenance.prune();

    expect({
      deleted,
      calls: prune.mock.calls.length,
      left: [...(await readRows(pool(), TABLE)).keys()].sort(),
    }).toEqual({
      deleted: 5,
      calls: 3,
      left: ['dead', 'fresh'],
    });
  });

  it('prune: at most pruneMaxBatchesPerRun deletions per run; a run during a running one gets its result', async () => {
    const old = at(-OUTBOX_DEFAULTS.publishedRetentionMs - 1);
    await put(
      ...Array.from({ length: 6 }, (_, i) => ({
        label: `p${i}`,
        status: OUTBOX_STATUS.published,
        publishedAt: old,
        createdAt: old,
      })),
    );
    const store = new OutboxStore(database.db, { table: TABLE, pruneBatchSize: 2, pruneMaxBatchesPerRun: 2 });
    const prune = jest.spyOn(store, 'prune');
    const maintenance = new OutboxMaintenance({
      store,
      logger: logger as unknown as OutboxLogger,
      clock: () => NOW,
    });

    const [first, second] = await Promise.all([maintenance.prune(), maintenance.prune()]);

    expect({
      first,
      second,
      calls: prune.mock.calls.length,
      left: (await readRows(pool(), TABLE)).size,
    }).toEqual({
      first: 4,
      second: 4,
      calls: 2,
      left: 2,
    });
  });

  describe('pruning hitting the run ceiling', () => {
    const published = (count: number) => {
      const old = at(-OUTBOX_DEFAULTS.publishedRetentionMs - 1);
      return Array.from({ length: count }, (_, i) => ({
        label: `p${i}`,
        status: OUTBOX_STATUS.published,
        publishedAt: old,
        createdAt: old,
      }));
    };
    const run = async () => {
      const pruned = jest.fn();
      const maintenance = new OutboxMaintenance({
        store: new OutboxStore(database.db, { table: TABLE, pruneBatchSize: 2, pruneMaxBatchesPerRun: 2 }),
        metrics: { ...metrics, pruned } as unknown as OutboxMetrics,
        logger: logger as unknown as OutboxLogger,
        clock: () => NOW,
      });
      const deleted = await maintenance.prune();
      return {
        deleted,
        pruned: pruned.mock.calls,
        warned: logger.warn.mock.calls.map(([text]) => String(text)),
        logged: logger.log.mock.calls.map(([text]) => String(text)),
      };
    };

    it('the ceiling is exhausted and there is more older than retention: a warning and a metric with the hit flag', async () => {
      await put(...published(5));

      const outcome = await run();

      expect(outcome).toEqual({
        deleted: 4,
        pruned: [[4, true]],
        warned: [expect.stringContaining('pruning hit the run ceiling: deleted 4')],
        logged: [],
      });
    });

    it('deleted exactly the ceiling and nothing more: not a hit, a cheerful line and a metric without the hit flag', async () => {
      await put(...published(4));

      const outcome = await run();

      expect(outcome).toEqual({
        deleted: 4,
        pruned: [[4, false]],
        warned: [],
        logged: ['[outbox] delivered events deleted: 4'],
      });
    });

    it('nothing to delete: a metric with zero (the series exists without events too), the log is silent', async () => {
      const outcome = await run();

      expect(outcome).toEqual({ deleted: 0, pruned: [[0, false]], warned: [], logged: [] });
    });
  });

  describe('ANALYZE after a backlog spike', () => {
    const run = async (
      counts: number[],
      analyze: () => Promise<void> = async () => undefined,
      surge: { minPending: number; factor: number } | false = { minPending: 3, factor: 2 },
    ) => {
      const store = new OutboxStore(database.db, { table: TABLE });
      const analyzed = jest.spyOn(store, 'analyze').mockImplementation(analyze);
      const maintenance = new OutboxMaintenance({
        store,
        logger: logger as unknown as OutboxLogger,
        clock: () => NOW,
        analyzeOnSurge: surge,
      });
      const atPending: number[] = [];
      for (const count of counts) {
        await pool().query(`TRUNCATE ${TABLE}`);
        await put(
          ...Array.from({ length: count }, (_, i) => ({
            label: `p${i}`,
            status: OUTBOX_STATUS.pending,
            createdAt: at(-i),
          })),
        );
        const before = analyzed.mock.calls.length;
        await maintenance.collect();
        if (analyzed.mock.calls.length > before) {
          atPending.push(count);
        }
      }
      return atPending;
    };

    it('below the threshold: no; at the threshold: yes; growth less than factor: no; factor times: yes; a drop resets the count', async () => {
      await expect(run([2, 3, 5, 6, 1, 3])).resolves.toEqual([3, 6, 3]);
    });

    it('hysteresis: oscillation around the threshold gives one ANALYZE; the count resets only on a drop below minPending / factor', async () => {
      await expect(run([3, 2, 3, 2, 3, 2, 3])).resolves.toEqual([3]);
      await expect(run([3, 1, 3])).resolves.toEqual([3, 3]);
    });

    it('an ANALYZE failure (rights) gives one log entry, and it is not tried again', async () => {
      const outcome = await run([3, 6, 12], async () => {
        throw new Error('must be owner of table');
      });

      expect(outcome).toEqual([3]);
      expect(logger.warn.mock.calls.map(([text]) => String(text))).toEqual([
        expect.stringContaining('ANALYZE after a spike failed and will not be tried again: must be owner'),
      ]);
    });

    it('invalid thresholds are a setting refusal', () => {
      const store = new OutboxStore(database.db, { table: TABLE });

      expect(() => new OutboxMaintenance({ store, analyzeOnSurge: { minPending: 0, factor: 10 } })).toThrow(
        'analyzeOnSurge.minPending',
      );
      expect(() => new OutboxMaintenance({ store, analyzeOnSurge: { minPending: 1, factor: 1 } })).toThrow(
        'analyzeOnSurge.factor',
      );
    });

    it('false turns it off', async () => {
      await expect(run([3, 30], undefined, false)).resolves.toEqual([]);
    });
  });

  describe('cleanup horizon in the collection', () => {
    it('the horizon metric is set: a horizon snapshot on every collection; not set and not needed by the watch: not read', async () => {
      const horizon = jest.fn();
      const store = new OutboxStore(database.db, { table: TABLE });
      const read = jest.spyOn(store, 'horizon');
      const withMetric = new OutboxMaintenance({
        store,
        metrics: { ...metrics, horizon } as unknown as OutboxMetrics,
        logger: logger as unknown as OutboxLogger,
        clock: () => NOW,
      });
      await withMetric.collect();
      const calls = read.mock.calls.length;
      // The same store, but maintenance without the horizon metric and without the watch.
      await new OutboxMaintenance({
        store,
        metrics: metrics as unknown as OutboxMetrics,
        logger: logger as unknown as OutboxLogger,
        clock: () => NOW,
      }).collect();

      expect(horizon.mock.calls).toEqual([
        [expect.objectContaining({ claimHeadBuffers: expect.any(Number) })],
      ]);
      expect({ calls, after: read.mock.calls.length }).toEqual({ calls: 1, after: 1 });
    });

    it('a horizon holder older than the threshold gives a horizon-held notice with the holder; released gives horizon-released', async () => {
      const notify = jest.fn(async () => undefined);
      const watch = new OutboxStallWatch({
        groups: { all: { eventTypes: ['t'], lagMs: 3_600_000 } },
        repeatMs: 3_600_000,
        sendTimeoutMs: 1_000,
        notify,
        horizon: { maxXminAgeMs: 1 },
      });
      const holder = await openTransaction(database.url);
      try {
        await holder.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ');
        await holder.query('SELECT 1');
        // A holder older than a 1 ms threshold: our own role, so the time of its transaction is visible.
        await pause(20);
        await maintenanceOf({}, watch).collect();
      } finally {
        await closeTransaction(holder);
      }
      await maintenanceOf({}, watch).collect();

      expect(
        (notify.mock.calls as unknown as Array<[{ kind: string; holder?: { state: string } }]>).map(
          ([notice]) => [notice.kind, notice.holder?.state],
        ),
      ).toEqual([
        [OUTBOX_STALL_NOTICE.horizonHeld, 'idle in transaction'],
        [OUTBOX_STALL_NOTICE.horizonReleased, undefined],
      ]);
    });
  });

  it('start: the collection mark at the start moment; an invalid period and a second start are refused', async () => {
    const maintenance = maintenanceOf();

    expect(() => maintenance.start({ backlogIntervalMs: 0, pruneIntervalMs: 1_000 })).toThrow(
      'backlogIntervalMs',
    );
    maintenance.start({ backlogIntervalMs: 60_000, pruneIntervalMs: 60_000 });
    try {
      expect(metrics.collected.mock.calls).toEqual([[NOW.getTime() / 1_000]]);
      expect(() => maintenance.start({ backlogIntervalMs: 60_000, pruneIntervalMs: 60_000 })).toThrow(
        'already started',
      );
    } finally {
      await maintenance.stop();
    }
  });

  it('metrics throw: collection returns the snapshot instead of rejecting (from a timer that would crash the process)', async () => {
    await put({ label: 'p', status: OUTBOX_STATUS.pending, createdAt: at(-1_000) });
    for (const method of [metrics.backlog, metrics.oldestPendingAge, metrics.collected]) {
      method.mockImplementation(() => {
        throw new Error('label not registered');
      });
    }

    await expect(maintenanceOf().collect()).resolves.toMatchObject({ pending: 1 });
  });

  it('single-flight: a collection that comes during a running one gets its result; stop waits for the running collection', async () => {
    const store = new OutboxStore(database.db, { table: TABLE });
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const real = store.backlogStats.bind(store);
    const spy = jest.spyOn(store, 'backlogStats').mockImplementation(async (groups) => {
      await gate;
      return await real(groups);
    });
    const maintenance = new OutboxMaintenance({
      store,
      metrics: metrics as unknown as OutboxMetrics,
      logger: logger as unknown as OutboxLogger,
      clock: () => NOW,
    });

    const first = maintenance.collect();
    const second = maintenance.collect();
    let stopped = false;
    const stopping = maintenance.stop().then(() => {
      stopped = true;
    });
    await new Promise((resolve) => setImmediate(resolve));
    expect(stopped).toBe(false);
    release();
    const [a, b] = await Promise.all([first, second, stopping]);

    expect(spy).toHaveBeenCalledTimes(1);
    expect(a).toBe(b);
    expect(stopped).toBe(true);
  });

  it('collect: the wait time could not be determined (Invalid Date): age +Inf, not 0; "could not determine" does not mean "the queue is fresh"', async () => {
    const store = new OutboxStore(database.db, { table: TABLE });
    jest.spyOn(store, 'backlogStats').mockResolvedValue({
      pending: 1,
      dead: 0,
      dispatching: 0,
      oldestPendingAt: new Date(Number.NaN),
      oldestPendingAtByGroup: { g: new Date(Number.NaN), quiet: null },
    });
    const maintenance = new OutboxMaintenance({
      store,
      metrics: metrics as unknown as OutboxMetrics,
      logger: logger as unknown as OutboxLogger,
      clock: () => NOW,
    });

    await maintenance.collect();

    expect(metrics.oldestPendingAge.mock.calls).toEqual([
      [Number.POSITIVE_INFINITY],
      [Number.POSITIVE_INFINITY, 'g'],
      [0, 'quiet'],
    ]);
  });

  it('stop({ deadlineMs }): a hung collection does not hold the stop longer than the deadline, a warning; an invalid deadline is refused', async () => {
    const store = new OutboxStore(database.db, { table: TABLE });
    jest.spyOn(store, 'backlogStats').mockImplementation(() => new Promise(() => undefined));
    const maintenance = new OutboxMaintenance({
      store,
      metrics: metrics as unknown as OutboxMetrics,
      logger: logger as unknown as OutboxLogger,
      clock: () => NOW,
    });
    void maintenance.collect();

    await maintenance.stop({ deadlineMs: 30 });
    const invalid = await maintenance.stop({ deadlineMs: -1 }).then(
      () => null,
      (error: unknown) => error,
    );

    expect(logger.warn.mock.calls.map(([text]) => String(text))).toEqual([
      expect.stringContaining(
        'maintenance stop: the running collection or pruning did not finish within 30 ms',
      ),
    ]);
    expect(invalid).toBeInstanceOf(OutboxConfigError);
  });
});
