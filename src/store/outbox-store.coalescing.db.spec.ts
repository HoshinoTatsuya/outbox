import { OUTBOX_COALESCING_STAGE } from '../constants/outbox-coalescing-stage.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import {
  closeTransaction,
  createOutboxTable,
  createTestDatabase,
  describeDb,
  openTransaction,
  readRows,
  rowOf,
  type Seed,
  seed,
  spyExecutor,
  type TestDatabase,
  waitForLockWaiters,
} from '../testing/outbox-test-database';
import type { NewOutboxMessage } from '../types/new-outbox-message.type';
import type { OutboxCoalescingRule } from '../types/outbox-coalescing-rule.type';
import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';
import { coalescingKey } from './coalescing-key';
import { coalescingLockId } from './coalescing-lock-id';
import { OutboxStore } from './outbox-store';

const TABLE = 'ob_coalesce';
const NOW = new Date('2026-11-01T12:00:00.000Z');
const at = (offsetMs: number): Date => new Date(NOW.getTime() + offsetMs);
const MERGED = 'test.merged';
const PLAIN = 'test.plain';
const QUIET_MS = 10 * 60_000;
const MAX_DELAY_MS = 60 * 60_000;
const LOCK_NAMESPACE = 0x0b0c_0001;

/** Merging lists without duplicates: the ones already collected go first. */
const mergeLinks: OutboxCoalescingRule['merge'] = (target, source) => {
  const links = (payload: unknown): string[] => (payload as { links: string[] }).links;
  return { links: [...new Set([...links(target), ...links(source)])] };
};

const RULE: OutboxCoalescingRule = { quietMs: QUIET_MS, maxDelayMs: MAX_DELAY_MS, merge: mergeLinks };

const message = (key: string, links: string[], eventType: string = MERGED): NewOutboxMessage => ({
  aggregateType: 'agg',
  aggregateId: key,
  eventType,
  payload: { links },
});

/**
 * Coalescing events of one key on write (the `coalescing` option): a window in the database,
 * an advisory lock on the key per transaction, a guard on the number of changed rows.
 */
describeDb('OutboxStore: coalescing events of one key', () => {
  let database: TestDatabase;
  let store: OutboxStore;
  const coalesced = jest.fn<void, Parameters<NonNullable<OutboxMetrics['coalesced']>>>();

  const pool = () => database.pool;
  const read = () => readRows(pool(), TABLE);
  const put = (...rows: Seed[]): Promise<void> => seed(pool(), TABLE, ...rows);
  const storeOn = (db: OutboxExecutor = database.db) =>
    new OutboxStore(
      db,
      { table: TABLE, coalescing: { lockNamespace: LOCK_NAMESPACE, rules: { [MERGED]: RULE } } },
      { metrics: { coalesced }, random: () => 0.5 },
    );
  const enqueue = (messages: NewOutboxMessage[], now: Date = NOW, target: OutboxStore = store) =>
    database.db.transaction((tx) => target.enqueue(tx, messages, now));
  const window = (label: string, extra: Partial<Seed> = {}): Seed => ({
    label,
    status: OUTBOX_STATUS.pending,
    eventType: MERGED,
    payload: { links: ['old'] },
    nextAttemptAt: at(QUIET_MS),
    createdAt: at(-60_000),
    ...extra,
  });

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE, {
      indexNames: { aggregateEvent: `${TABLE}_aggregate_event_idx` },
    });
    store = storeOn();
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await pool().query(`TRUNCATE ${TABLE}, test_insert_statements`);
    coalesced.mockClear();
  });

  it('events of one key in DIFFERENT transactions → one row with all the data; the time is quietMs after the last merge', async () => {
    const first = await enqueue([message('k', ['a'])], NOW);
    const second = await enqueue([message('k', ['b', 'a'])], at(60_000));

    const rows = await read();
    expect({ first, second }).toEqual({
      first: { inserted: 1, merged: 0, duplicates: 0 },
      second: { inserted: 0, merged: 1, duplicates: 0 },
    });
    expect(rows.size).toBe(1);
    expect(rowOf(rows, 'k')).toMatchObject({
      payload: { links: ['a', 'b'] },
      status: OUTBOX_STATUS.pending,
      attempts: 0,
      created_at: NOW,
      next_attempt_at: at(60_000 + QUIET_MS),
    });
    expect(coalesced.mock.calls).toEqual([[OUTBOX_COALESCING_STAGE.enqueue, 1]]);
  });

  it('several events of a key in ONE call → one row and one lock', async () => {
    let result: unknown;
    let locks = -1;

    await database.db.transaction(async (tx) => {
      const spied = spyExecutor(tx);
      result = await store.enqueue(spied.executor, [message('k', ['a']), message('k', ['b'])], NOW);
      locks = spied.texts.filter((text) => text.includes('pg_advisory_xact_lock')).length;
    });

    expect(result).toEqual({ inserted: 1, merged: 1, duplicates: 0 });
    expect(rowOf(await read(), 'k').payload).toEqual({ links: ['a', 'b'] });
    expect(locks).toBe(1);
  });

  it('the time is no further than maxDelayMs from the window creation and never backwards', async () => {
    await put(
      window('capped', { createdAt: at(-MAX_DELAY_MS + 60_000), nextAttemptAt: at(30_000) }),
      window('ahead', { createdAt: at(-60_000), nextAttemptAt: at(QUIET_MS + 120_000) }),
    );

    await enqueue([message('capped', ['n']), message('ahead', ['n'])], NOW);

    const rows = await read();
    expect({
      capped: rowOf(rows, 'capped').next_attempt_at,
      ahead: rowOf(rows, 'ahead').next_attempt_at,
    }).toEqual({ capped: at(60_000), ahead: at(QUIET_MS + 120_000) });
  });

  it('a window that must not be merged into (ripe, already sent, deferred, claimed) is not touched: a new one is opened', async () => {
    await put(
      window('matured', { nextAttemptAt: NOW }),
      window('retried', { attempts: 1 }),
      window('deferred', { lastError: 'busy' }),
      window('claimed', { status: OUTBOX_STATUS.dispatching, claimedAt: at(-1_000), claimedBy: 'replica' }),
    );
    const before = await read();

    const result = await enqueue(
      ['matured', 'retried', 'deferred', 'claimed'].map((key) => message(key, ['n'])),
    );

    const { rows } = await pool().query<{ aggregate_id: string; payload: unknown; next_attempt_at: Date }>(
      `SELECT aggregate_id, payload, next_attempt_at FROM ${TABLE} WHERE created_at = $1 ORDER BY aggregate_id`,
      [NOW],
    );
    expect(result).toEqual({ inserted: 4, merged: 0, duplicates: 0 });
    expect(rows).toEqual(
      ['claimed', 'deferred', 'matured', 'retried'].map((key) => ({
        aggregate_id: key,
        payload: { links: ['n'] },
        next_attempt_at: at(QUIET_MS),
      })),
    );
    const { rows: old } = await pool().query(`SELECT * FROM ${TABLE} WHERE created_at <> $1`, [NOW]);
    expect(new Map(old.map((row) => [row.aggregate_id, row]))).toEqual(before);
  });

  it('a window on retry and a fresh window of the same key: a new event merges into the fresh one', async () => {
    await put(window('k', { attempts: 2, createdAt: at(-120_000) }), {
      ...window('k'),
      label: 'k',
      payload: { links: ['fresh'] },
    });

    await enqueue([message('k', ['n'])]);

    const { rows } = await pool().query<{ attempts: number; payload: unknown }>(
      `SELECT attempts, payload FROM ${TABLE} ORDER BY attempts`,
    );
    expect(rows).toEqual([
      { attempts: 0, payload: { links: ['fresh', 'n'] } },
      { attempts: 2, payload: { links: ['old'] } },
    ]);
  });

  it('different keys and types without a rule are not merged; a type without a rule has no window (the time is now)', async () => {
    await enqueue([
      message('k1', ['a']),
      message('k2', ['b']),
      message('k1', ['p'], PLAIN),
      message('k1', ['q'], PLAIN),
    ]);

    const { rows } = await pool().query<{ aggregate_id: string; event_type: string; next_attempt_at: Date }>(
      `SELECT aggregate_id, event_type, next_attempt_at FROM ${TABLE} ORDER BY event_type, aggregate_id, payload::text`,
    );
    expect(rows).toEqual([
      { aggregate_id: 'k1', event_type: MERGED, next_attempt_at: at(QUIET_MS) },
      { aggregate_id: 'k2', event_type: MERGED, next_attempt_at: at(QUIET_MS) },
      { aggregate_id: 'k1', event_type: PLAIN, next_attempt_at: NOW },
      { aggregate_id: 'k1', event_type: PLAIN, next_attempt_at: NOW },
    ]);
  });

  it('claimBatch does not hand out the event until the window ends, after that one event with all the data', async () => {
    await enqueue([message('k', ['a'])], NOW);
    await enqueue([message('k', ['b'])], at(1_000));

    const early = await store.claimBatch(10, at(QUIET_MS));
    const due = await store.claimBatch(10, at(1_000 + QUIET_MS));

    expect({ early: early.length, due: due.map((event) => event.payload) }).toEqual({
      early: 0,
      due: [{ links: ['a', 'b'] }],
    });
  });

  it('guard on the number of changed rows: the window was taken away between SELECT and UPDATE → a new window, the taken one is untouched', async () => {
    await put(window('k'));
    const before = rowOf(await read(), 'k');

    await database.db.transaction(async (tx) => {
      const spied = spyExecutor(tx, async (text) => {
        if (text.trimStart().startsWith('SELECT') && text.includes('last_error IS NULL')) {
          // A "relay" in another session took the window while our transaction was between SELECT and UPDATE.
          await pool().query(
            `UPDATE ${TABLE} SET status = 'dispatching', claimed_at = $1, claimed_by = 'relay' WHERE id = $2`,
            [NOW, before.id],
          );
        }
      });
      await storeOn(spied.executor).enqueue(spied.executor, [message('k', ['n'])], NOW);
      // The guard really fired: the merge UPDATE happened but did not find the row.
      expect(spied.texts.some((text) => text.trimStart().startsWith('UPDATE'))).toBe(true);
    });

    const { rows } = await pool().query<{ status: string; payload: unknown }>(
      `SELECT status, payload FROM ${TABLE} ORDER BY status`,
    );
    expect(rows).toEqual([
      { status: OUTBOX_STATUS.dispatching, payload: { links: ['old'] } },
      { status: OUTBOX_STATUS.pending, payload: { links: ['n'] } },
    ]);
  });

  it('the key lock is a real transaction advisory lock: held until COMMIT and released with it', async () => {
    const held = async (): Promise<number> => {
      const { rows } = await pool().query<{ n: number }>(
        `SELECT count(*)::int AS n FROM pg_locks
          WHERE locktype = 'advisory' AND classid = $1::oid AND objid = $2::oid AND objsubid = 2 AND granted`,
        [LOCK_NAMESPACE, coalescingLockId(coalescingKey(MERGED, 'k')) >>> 0],
      );
      return rows[0]?.n ?? -1;
    };
    let during = -1;

    await database.db.transaction(async (tx) => {
      await store.enqueue(tx, [message('k', ['a'])], NOW);
      during = await held();
    });

    expect({ during, after: await held() }).toEqual({ during: 1, after: 0 });
  });

  /**
   * Moving from an own implementation: the lock key must match the previous one
   * (`type|aggregate`), otherwise during the rollout old and new pods take different
   * locks for one key and open two windows.
   */
  it('keySeparator: the lock is taken by the key with the given separator, not the default one', async () => {
    const piped = new OutboxStore(
      database.db,
      {
        table: TABLE,
        coalescing: { lockNamespace: LOCK_NAMESPACE, rules: { [MERGED]: RULE }, keySeparator: '|' },
      },
      { random: () => 0.5 },
    );
    const held = async (separator: string): Promise<number> => {
      const { rows } = await pool().query<{ n: number }>(
        `SELECT count(*)::int AS n FROM pg_locks
          WHERE locktype = 'advisory' AND classid = $1::oid AND objid = $2::oid AND objsubid = 2 AND granted`,
        [LOCK_NAMESPACE, coalescingLockId(`${MERGED}${separator}k`) >>> 0],
      );
      return rows[0]?.n ?? -1;
    };
    let seen = { piped: -1, nul: -1 };

    await database.db.transaction(async (tx) => {
      await piped.enqueue(tx, [message('k', ['a'])], NOW);
      seen = { piped: await held('|'), nul: await held('\u0000') };
    });

    expect(seen).toEqual({ piped: 1, nul: 0 });
  });

  it('PARALLEL transactions of one key: the second waits for the first and merges into its window; different keys do not wait', async () => {
    const holder = await openTransaction(database.url);
    try {
      // The first transaction holds the lock on key k (as enqueue would hold it until COMMIT).
      await holder.query('SELECT pg_advisory_xact_lock($1::int4, $2::int4)', [
        LOCK_NAMESPACE,
        coalescingLockId(coalescingKey(MERGED, 'k')),
      ]);
      await holder.query(
        `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, next_attempt_at, created_at)
         VALUES ('agg', 'k', $1, '{"links":["first"]}', 'pending', $2, $3)`,
        [MERGED, at(QUIET_MS), NOW],
      );
      const other = await enqueue([message('other', ['x'])]);
      expect(other).toEqual({ inserted: 1, merged: 0, duplicates: 0 });

      const second = enqueue([message('k', ['second'])], at(1_000));
      await waitForLockWaiters(pool(), 'pg_advisory_xact_lock', 1);
      await holder.query('COMMIT');

      expect(await second).toEqual({ inserted: 0, merged: 1, duplicates: 0 });
    } finally {
      await closeTransaction(holder);
    }
    const { rows } = await pool().query<{ payload: unknown }>(
      `SELECT payload FROM ${TABLE} WHERE aggregate_id = 'k'`,
    );
    expect(rows).toEqual([{ payload: { links: ['first', 'second'] } }]);
  });

  it('coalescing N keys is a constant number of round trips: windows are looked up in batches of insertBatchSize keys, merges with one UPDATE', async () => {
    await put(...['k1', 'k2', 'k3', 'k4', 'k5'].map((key) => window(key)));
    const narrow = new OutboxStore(
      database.db,
      {
        table: TABLE,
        insertBatchSize: 2,
        coalescing: { lockNamespace: LOCK_NAMESPACE, rules: { [MERGED]: RULE } },
      },
      { random: () => 0.5 },
    );
    let texts: string[] = [];
    let params: unknown[][] = [];

    const result = await database.db.transaction(async (tx) => {
      const spied = spyExecutor(tx);
      const outcome = await narrow.enqueue(
        spied.executor,
        ['k1', 'k2', 'k3', 'k4', 'k5'].map((key) => message(key, ['n'])),
        NOW,
      );
      texts = spied.texts;
      params = spied.params;
      return outcome;
    });
    // Window lookup in batches of keys: each query has at most insertBatchSize pairs.
    const windowKeys = texts.flatMap((text, i) =>
      text.includes('last_error IS NULL') && text.trimStart().startsWith('SELECT')
        ? [((params[i] ?? []).find((param) => Array.isArray(param)) as unknown[] | undefined)?.length ?? -1]
        : [],
    );
    expect(windowKeys).toEqual([2, 2, 1]);

    const kinds = texts.map((text) => text.trimStart().split(/\s/)[0]);
    expect(result).toEqual({ inserted: 0, merged: 5, duplicates: 0 });
    // Locks: 1, window lookup: ⌈5 / 2⌉ = 3, merge: 1 UPDATE, no inserts.
    expect(kinds).toEqual(['SELECT', 'SELECT', 'SELECT', 'SELECT', 'UPDATE']);
    expect(texts.filter((text) => text.includes('pg_advisory_xact_lock'))).toHaveLength(1);
    expect(rowOf(await read(), 'k3').payload).toEqual({ links: ['old', 'n'] });
  });

  it('locks in ONE query, in ascending lock id order: opposing transactions do not deadlock', async () => {
    const texts: unknown[][] = [];

    await database.db.transaction(async (tx) => {
      const spied = spyExecutor(tx);
      await store.enqueue(
        spied.executor,
        [message('z', ['1']), message('a', ['2']), message('m', ['3'])],
        NOW,
      );
      spied.texts.forEach((text, i) => {
        if (text.includes('pg_advisory_xact_lock')) {
          texts.push(spied.params[i] ?? []);
        }
      });
    });

    // The order is by the lock id number, not by the key string: for these keys they do not match.
    const ids = ['a', 'm', 'z'].map((key) => coalescingLockId(coalescingKey(MERGED, key)));
    const byNumber = [...ids].sort((a, b) => a - b);
    expect(byNumber).not.toEqual(
      ['a', 'm', 'z']
        .map((key) => coalescingKey(MERGED, key))
        .sort()
        .map((key) => coalescingLockId(key)),
    );
    expect(texts).toEqual([[LOCK_NAMESPACE, byNumber]]);
  });

  it('a custom keySeparator inside the fields: the keys (a, "b:c") and ("a:b", c) give two windows, no event is lost', async () => {
    const colon = new OutboxStore(
      database.db,
      {
        table: TABLE,
        coalescing: { lockNamespace: LOCK_NAMESPACE, rules: { a: RULE, 'a:b': RULE }, keySeparator: ':' },
      },
      { random: () => 0.5 },
    );

    const result = await enqueue(
      [
        { ...message('b:c', ['first']), eventType: 'a' },
        { ...message('c', ['second']), eventType: 'a:b' },
      ],
      NOW,
      colon,
    );

    const { rows } = await pool().query(
      `SELECT event_type, aggregate_id, payload FROM ${TABLE} ORDER BY event_type`,
    );
    expect({ result, rows }).toEqual({
      result: { inserted: 2, merged: 0, duplicates: 0 },
      rows: [
        { event_type: 'a', aggregate_id: 'b:c', payload: { links: ['first'] } },
        { event_type: 'a:b', aggregate_id: 'c', payload: { links: ['second'] } },
      ],
    });
  });

  it('the maxAttempts of a window is the largest in the group: in one call and when merging into an open window', async () => {
    await put(window('open', { maxAttempts: 3 }));

    await enqueue([
      { ...message('same', ['a']), maxAttempts: 3 },
      { ...message('same', ['b']), maxAttempts: 7 },
      { ...message('same', ['c']), maxAttempts: 5 },
      { ...message('open', ['d']), maxAttempts: 9 },
    ]);

    const { rows } = await pool().query(
      `SELECT aggregate_id, max_attempts FROM ${TABLE} ORDER BY aggregate_id`,
    );
    expect(rows).toEqual([
      { aggregate_id: 'open', max_attempts: 9 },
      { aggregate_id: 'same', max_attempts: 7 },
    ]);
  });

  it('a merged payload larger than the ceiling gives a RangeError BEFORE the first query, an ordinary event of the same call is not written', async () => {
    const small = new OutboxStore(
      database.db,
      {
        table: TABLE,
        maxPayloadBytes: 100,
        coalescing: { lockNamespace: LOCK_NAMESPACE, rules: { [MERGED]: RULE } },
      },
      { random: () => 0.5 },
    );
    const half = (tag: string): string[] => [`${tag}${'x'.repeat(50)}`];
    let texts: string[] = [];

    const failure = await database.db
      .transaction(async (tx) => {
        const spied = spyExecutor(tx);
        texts = spied.texts;
        await small.enqueue(
          spied.executor,
          [message('plain', ['p'], PLAIN), message('k', half('a')), message('k', half('b'))],
          NOW,
        );
      })
      .then(
        () => null,
        (error: unknown) => error,
      );

    expect({ name: (failure as Error | null)?.name, texts, rows: (await read()).size }).toEqual({
      name: 'RangeError',
      texts: [],
      rows: 0,
    });
  });

  it('a merge that throws is a refusal BEFORE the first query', async () => {
    const throwing = new OutboxStore(
      database.db,
      {
        table: TABLE,
        coalescing: {
          lockNamespace: LOCK_NAMESPACE,
          rules: {
            [MERGED]: {
              ...RULE,
              merge: () => {
                throw new Error('merge failed');
              },
            },
          },
        },
      },
      { random: () => 0.5 },
    );
    let texts: string[] = [];

    const failure = await database.db
      .transaction(async (tx) => {
        const spied = spyExecutor(tx);
        texts = spied.texts;
        await throwing.enqueue(
          spied.executor,
          [message('plain', ['p'], PLAIN), message('k', ['a']), message('k', ['b'])],
          NOW,
        );
      })
      .then(
        () => null,
        (error: unknown) => error,
      );

    expect({ message: (failure as Error | null)?.message, texts }).toEqual({
      message: 'merge failed',
      texts: [],
    });
  });

  it('merging with an OPEN window gave a payload larger than the ceiling: a refusal before any write of the call (neither INSERT nor UPDATE)', async () => {
    await put(window('k', { payload: { links: ['o'.repeat(60)] } }));
    const small = new OutboxStore(
      database.db,
      {
        table: TABLE,
        maxPayloadBytes: 100,
        coalescing: { lockNamespace: LOCK_NAMESPACE, rules: { [MERGED]: RULE } },
      },
      { random: () => 0.5 },
    );
    let texts: string[] = [];

    const failure = await database.db
      .transaction(async (tx) => {
        const spied = spyExecutor(tx);
        texts = spied.texts;
        await small.enqueue(
          spied.executor,
          [message('plain', ['p'], PLAIN), message('k', ['n'.repeat(60)])],
          NOW,
        );
      })
      .then(
        () => null,
        (error: unknown) => error,
      );

    expect({
      name: (failure as Error | null)?.name,
      writes: texts.filter((text) => /^\s*(INSERT|UPDATE)/i.test(text)).length,
      // Fixture control: the lock and the window lookup ran before the refusal.
      reads: texts.length,
    }).toEqual({ name: 'RangeError', writes: 0, reads: 2 });
  });
});
