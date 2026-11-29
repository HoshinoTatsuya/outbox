import { Client } from 'pg';

import { OUTBOX_FAIRNESS } from '../constants/outbox-fairness.constant';
import { OUTBOX_ORDERING } from '../constants/outbox-ordering.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import {
  closeTransaction,
  createOutboxTable,
  createTestDatabase,
  describeDb,
  openTransaction,
  readRows,
  rejectionOf,
  rowOf,
  type Seed,
  seed,
  type TestDatabase,
} from '../testing/outbox-test-database';
import type { NewOutboxMessage } from '../types/new-outbox-message.type';
import type { OutboxOptions } from '../types/outbox-options.type';
import type { OutboxStoreDeps } from '../types/outbox-store-deps.type';
import { OutboxStore } from './outbox-store';

const TABLE = 'ob_features';
const HEADERS_TABLE = 'ob_headers';
const NOW = new Date('2026-11-01T12:00:00.000Z');
const at = (offsetMs: number): Date => new Date(NOW.getTime() + offsetMs);
const TRACEPARENT = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01';

const message = (label: string, extra: Partial<NewOutboxMessage> = {}): NewOutboxMessage => ({
  aggregateType: 'agg',
  aggregateId: label,
  eventType: 'test.changed',
  payload: { label },
  ...extra,
});

/** Features beyond the basic path, on a real Postgres under the application role. */
describeDb('OutboxStore: features', () => {
  let database: TestDatabase;

  const pool = () => database.pool;
  const read = (table = TABLE) => readRows(pool(), table);
  const put = (table: string, ...rows: Seed[]): Promise<void> => seed(pool(), table, ...rows);
  const storeOf = (options: Partial<OutboxOptions> = {}, deps: OutboxStoreDeps = {}) =>
    new OutboxStore(database.db, { table: TABLE, ...options }, { random: () => 0.5, ...deps });
  const enqueue = (store: OutboxStore, messages: NewOutboxMessage[], now: Date = NOW) =>
    database.db.transaction((tx) => store.enqueue(tx, messages, now));

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE, {
      indexNames: { aggregateOrder: `${TABLE}_aggregate_order_idx`, fairness: `${TABLE}_fairness_idx` },
    });
    await createOutboxTable(database.pool, HEADERS_TABLE, { headers: true });
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await pool().query(`TRUNCATE ${TABLE}, ${HEADERS_TABLE}`);
  });

  describe('idempotent write by id', () => {
    const ID = '6f1c8a2e-3b4d-4c5e-8f90-a1b2c3d4e5f6';

    it('an event with an already written id is not written a second time, neither in another call nor in the same one', async () => {
      const store = storeOf();

      const first = await enqueue(store, [message('a', { id: ID }), message('plain')]);
      const second = await enqueue(store, [message('a-again', { id: ID }), message('a-twice', { id: ID })]);

      const rows = await read();
      expect({ first, second }).toEqual({
        first: { inserted: 2, merged: 0, duplicates: 0 },
        second: { inserted: 0, merged: 0, duplicates: 2 },
      });
      expect([...rows.keys()].sort()).toEqual(['a', 'plain']);
      expect(rowOf(rows, 'a').id).toBe(ID);
    });

    it('two events with one id in ONE call: the FIRST is written, as between calls', async () => {
      const result = await enqueue(storeOf(), [message('first', { id: ID }), message('second', { id: ID })]);

      const rows = await read();
      expect({ result, labels: [...rows.keys()] }).toEqual({
        result: { inserted: 1, merged: 0, duplicates: 1 },
        labels: ['first'],
      });
    });

    it('an invalid id and an id on a coalescing type are refused before the write', async () => {
      const coalescing = storeOf({
        coalescing: { lockNamespace: 7, rules: { merged: { quietMs: 1, maxDelayMs: 1, merge: (a) => a } } },
      });

      const errors = [
        await rejectionOf(enqueue(storeOf(), [message('x', { id: 'not-a-uuid' })])),
        await rejectionOf(enqueue(coalescing, [message('y', { id: ID, eventType: 'merged' })])),
      ];

      expect(errors.map((error) => (error as Error).name)).toEqual(['RangeError', 'RangeError']);
      expect((await read()).size).toBe(0);
    });
  });

  describe('delayed delivery deliverAt', () => {
    it('a future moment is the event time; a past one means at once; the claim does not take the event before its time', async () => {
      const store = storeOf();

      await enqueue(store, [
        message('later', { deliverAt: at(60_000) }),
        message('past', { deliverAt: at(-60_000) }),
        message('now'),
      ]);
      const rows = await read();
      const claimedNow = await store.claimBatch(10, NOW);
      const claimedLater = await store.claimBatch(10, at(60_000));

      expect({
        later: rowOf(rows, 'later').next_attempt_at,
        past: rowOf(rows, 'past').next_attempt_at,
        now: rowOf(rows, 'now').next_attempt_at,
      }).toEqual({ later: at(60_000), past: NOW, now: NOW });
      expect(claimedNow.map((event) => event.aggregateId).sort()).toEqual(['now', 'past']);
      expect(claimedLater.map((event) => event.aggregateId)).toEqual(['later']);
    });

    it('an invalid deliverAt is refused before the write', async () => {
      const error = await rejectionOf(
        enqueue(storeOf(), [message('x', { deliverAt: new Date(Number.NaN) })]),
      );

      expect((error as Error).name).toBe('RangeError');
    });
  });

  describe('event headers (the headers option)', () => {
    const headersStore = (deps: OutboxStoreDeps = {}) =>
      storeOf({ table: HEADERS_TABLE, headers: true }, deps);

    it('explicit headers and the dependency context go to the column and the claim; explicit ones take precedence', async () => {
      const store = headersStore({ headers: () => ({ traceparent: TRACEPARENT, tenant: 'ambient', n: 1 }) });

      await enqueue(store, [message('a', { headers: { tenant: 'explicit' } }), message('b')]);
      const claimed = await store.claimBatch(10, NOW);

      expect(Object.fromEntries(claimed.map((event) => [event.aggregateId, event.headers]))).toEqual({
        a: { traceparent: TRACEPARENT, tenant: 'explicit' },
        // A non-string from the context is dropped: headers are strings.
        b: { traceparent: TRACEPARENT, tenant: 'ambient' },
      });
    });

    it('an invalid traceparent: an explicit one is refused, one from the context is dropped; headers without the option are refused', async () => {
      const errors = [
        await rejectionOf(
          enqueue(headersStore(), [message('bad', { headers: { traceparent: 'nonsense' } })]),
        ),
        await rejectionOf(enqueue(storeOf(), [message('no-option', { headers: { a: 'b' } })])),
      ];
      const lenient = headersStore({ headers: () => ({ traceparent: 'nonsense' }) });
      await enqueue(lenient, [message('ambient')]);

      expect(errors.map((error) => (error as Error).name)).toEqual(['RangeError', 'RangeError']);
      expect(rowOf(await read(HEADERS_TABLE), 'ambient').headers).toBeNull();
    });

    it('a header from the context with NUL or a lone surrogate is dropped, the caller transaction is intact', async () => {
      const store = headersStore({
        headers: () => ({
          x: 'a\u0000b',
          'k\u0000': 'v',
          y: 'z\ud800',
          'w\udc00': 'v',
          tenant: 'ok',
        }),
      });

      const result = await enqueue(store, [message('ambient')]);

      expect(result).toEqual({ inserted: 1, merged: 0, duplicates: 0 });
      expect(rowOf(await read(HEADERS_TABLE), 'ambient').headers).toEqual({ tenant: 'ok' });
    });

    it('an explicit header with NUL or a lone surrogate (in the name or value) gives a RangeError with the name before the query', async () => {
      const cases: Array<[string, Record<string, string>]> = [
        ['value NUL', { x: 'a\u0000b' }],
        ['name NUL', { 'k\u0000': 'v' }],
        ['value surrogate', { y: 'z\ud800' }],
        ['name surrogate', { 'w\udc00': 'v' }],
      ];
      const outcomes: Record<string, string> = {};
      for (const [label, headers] of cases) {
        const error = await rejectionOf(enqueue(headersStore(), [message(label, { headers })]));
        outcomes[label] = `${(error as Error).name}: ${(error as Error).message.split(' — ')[0]}`;
      }

      expect(outcomes).toEqual({
        'value NUL': 'RangeError: outbox: header "x"',
        'name NUL': 'RangeError: outbox: header "k\\u0000"',
        'value surrogate': 'RangeError: outbox: header "y"',
        'name surrogate': 'RangeError: outbox: header "w\\udc00"',
      });
      expect((await pool().query(`SELECT count(*)::int AS n FROM ${HEADERS_TABLE}`)).rows).toEqual([
        { n: 0 },
      ]);
    });

    it('traceparent of version ff (forbidden by W3C): an explicit one is refused, one from the context is dropped', async () => {
      const ff = `ff${TRACEPARENT.slice(2)}`;
      const explicit = await rejectionOf(
        enqueue(headersStore(), [message('ff', { headers: { traceparent: ff } })]),
      );
      await enqueue(headersStore({ headers: () => ({ traceparent: ff, tenant: 't' }) }), [
        message('ambient'),
      ]);

      expect((explicit as Error).name).toBe('RangeError');
      expect(rowOf(await read(HEADERS_TABLE), 'ambient').headers).toEqual({ tenant: 't' });
    });
  });

  describe('write notification (notifyChannel)', () => {
    it('pg_notify goes out on COMMIT and not on rollback; one per transaction', async () => {
      const listener = new Client({ connectionString: database.url });
      await listener.connect();
      const received: string[] = [];
      listener.on('notification', (note) => received.push(note.channel));
      await listener.query('LISTEN outbox_wake');
      const store = storeOf({ notifyChannel: 'outbox_wake' });
      try {
        await enqueue(store, [message('a'), message('b')]);
        await database.db
          .transaction(async (tx) => {
            await store.enqueue(tx, [message('rolled-back')], NOW);
            throw new Error('rollback');
          })
          .catch(() => undefined);
        // A barrier: notifications arrive before the answer to the next query on the same connection.
        await listener.query('SELECT 1');

        expect(received).toEqual(['outbox_wake']);
      } finally {
        await listener.end();
      }
    });
  });

  describe('DEAD tools', () => {
    const dead = (label: string, extra: Partial<Seed> = {}): Seed => ({
      label,
      status: OUTBOX_STATUS.dead,
      attempts: 10,
      lastError: `reason ${label}`,
      createdAt: at(-60_000),
      ...extra,
    });

    it('list, return to PENDING and delete by filter; other statuses are untouched', async () => {
      await put(
        TABLE,
        dead('d1', { eventType: 'pay' }),
        dead('d2', { eventType: 'pay', createdAt: at(-1_000), lastError: 'timeout' }),
        dead('d3', { eventType: 'mail' }),
        { label: 'p', status: OUTBOX_STATUS.pending, eventType: 'pay', createdAt: at(-90_000) },
      );
      const store = storeOf();

      const listed = await store.deadLetters({ eventTypes: ['pay'] });
      const requeued = await store.requeueDead({ eventTypes: ['pay'], errorContains: 'timeout' }, NOW);
      const deleted = await store.deleteDead({ eventTypes: ['mail'] });

      const rows = await read();
      expect(listed.map((event) => event.aggregateId)).toEqual(['d1', 'd2']);
      expect({ requeued, deleted }).toEqual({ requeued: 1, deleted: 1 });
      expect(rowOf(rows, 'd2')).toMatchObject({
        status: OUTBOX_STATUS.pending,
        attempts: 0,
        last_error: null,
        next_attempt_at: NOW,
        claimed_by: null,
      });
      expect([...rows.keys()].sort()).toEqual(['d1', 'd2', 'p']);
      expect(rowOf(rows, 'p').status).toBe(OUTBOX_STATUS.pending);
    });

    it('an empty filter and empty lists are refused before the query; all of them only with all: true', async () => {
      await put(TABLE, dead('d1'), dead('d2'));
      const store = storeOf();

      const errors = [
        await rejectionOf(store.requeueDead({})),
        await rejectionOf(store.deleteDead({ eventTypes: [] })),
        await rejectionOf(store.deadLetters({ ids: [] })),
        await rejectionOf(store.deleteDead({ errorContains: '' })),
        // An invalid uuid used to fail from inside the query (22P02), not before it.
        await rejectionOf(store.deadLetters({ ids: ['6f1c8a2e-3b4d-4c5e-8f90-a1b2c3d4e5f6', 'not-a-uuid'] })),
      ];
      const all = await store.deleteDead({ all: true });

      expect(errors.every((error) => error instanceof OutboxConfigError)).toBe(true);
      expect(errors.map((error) => (error as OutboxConfigError).field)).toEqual([
        'filter',
        'eventTypes',
        'ids',
        'errorContains',
        'ids',
      ]);
      expect(all).toBe(2);
    });
  });

  it('markDeferred: a non-finite, negative or NaN delayMs gives a RangeError before the query; Infinity no longer makes the event PENDING forever', async () => {
    await put(TABLE, { label: 'x', status: OUTBOX_STATUS.pending, createdAt: at(-1_000) });
    const store = storeOf();
    const [claimed] = await store.claimBatch(1, NOW);
    const message = claimed as NonNullable<typeof claimed>;

    const errors = [];
    for (const delayMs of [Number.POSITIVE_INFINITY, Number.NaN, -1]) {
      errors.push(await rejectionOf(store.markDeferred(message, 'backpressure', NOW, delayMs)));
    }
    errors.push(
      await rejectionOf(
        store.markDeferredMany([{ message, reason: 'r', delayMs: Number.POSITIVE_INFINITY }], NOW),
      ),
    );

    expect(errors.map((error) => (error as Error).name)).toEqual([
      'RangeError',
      'RangeError',
      'RangeError',
      'RangeError',
    ]);
    expect(rowOf(await read(), 'x').status).toBe(OUTBOX_STATUS.dispatching);
  });

  it('analyze: the table statistics are updated under the application role, reltuples follows the row count', async () => {
    const rows = (from: number) =>
      Array.from({ length: 40 }, (_, i) => ({
        label: `a${from + i}`,
        status: OUTBOX_STATUS.pending,
        createdAt: at(-i),
      }));
    const reltuples = async () =>
      (
        await pool().query<{ n: number }>(
          `SELECT reltuples::int AS n FROM pg_class WHERE oid = '${TABLE}'::regclass`,
        )
      ).rows[0]?.n;
    const store = storeOf();

    await put(TABLE, ...rows(0));
    await store.analyze();
    const first = await reltuples();
    await put(TABLE, ...rows(40));
    await store.analyze();

    expect({ first, second: await reltuples() }).toEqual({ first: 40, second: 80 });
  });

  describe('cleanup horizon', () => {
    const cycle = async (store: OutboxStore, rounds: number): Promise<void> => {
      for (let round = 0; round < rounds; round += 1) {
        await enqueue(
          store,
          Array.from({ length: 200 }, (_, i) => message(`r${round}-${i}`)),
          at(round),
        );
        const batch = await store.claimBatch(200, at(round + 1));
        await store.markPublished(batch, at(round + 1));
      }
    };

    it('the holder is a session with an open transaction: visible, with age and state', async () => {
      const holder = await openTransaction(database.url);
      try {
        await holder.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ');
        await holder.query('SELECT 1');
        const { rows } = await holder.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');

        const horizon = await storeOf().horizon();

        expect(horizon.holder).toEqual({
          source: 'backend',
          pid: rows[0]?.pid,
          state: 'idle in transaction',
          name: expect.any(String),
        });
        expect(typeof horizon.xminAgeXids).toBe('number');
        expect(horizon.xminAgeMs).toBeGreaterThanOrEqual(0);
      } finally {
        await closeTransaction(holder);
      }
      await expect(storeOf().horizon()).resolves.toMatchObject({ holder: null, xminAgeXids: null });
    });

    it('a holder under ANOTHER role: the horizon in transactions is visible without privileges, the time is not', async () => {
      const holder = await openTransaction(database.adminUrl);
      try {
        await holder.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ');
        await holder.query('SELECT 1');

        const horizon = await storeOf().horizon();

        expect(horizon.holder?.source).toBe('backend');
        expect(typeof horizon.xminAgeXids).toBe('number');
        expect(horizon.xminAgeMs).toBeNull();
      } finally {
        await closeTransaction(holder);
      }
    });

    it('a long transaction bloats the claim index head; without a holder and after VACUUM it is cheap again', async () => {
      const store = storeOf();
      const holder = await openTransaction(database.url);
      let held: number;
      try {
        await holder.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ');
        await holder.query('SELECT 1');
        await cycle(store, 10);
        await pool().query(`VACUUM ${TABLE}`);
        held = (await store.horizon()).claimHeadBuffers;
      } finally {
        await closeTransaction(holder);
      }
      await pool().query(`VACUUM ${TABLE}`);
      const released = (await store.horizon()).claimHeadBuffers;

      // 2000 dead versions in the head: each one is a heap visit on an empty claim.
      expect({ heldIsCostly: held >= 1_000, releasedIsCheap: released <= 10 }).toEqual({
        heldIsCostly: true,
        releasedIsCheap: true,
      });
    });
  });

  describe('order within an aggregate (ordering)', () => {
    it('the claim takes only the oldest undelivered event of an aggregate; the next one waits for its outcome', async () => {
      await put(
        TABLE,
        { label: 'a-1', status: OUTBOX_STATUS.pending, createdAt: at(-3_000), nextAttemptAt: at(-1) },
        { label: 'a-2', status: OUTBOX_STATUS.pending, createdAt: at(-2_000), nextAttemptAt: at(-1) },
        { label: 'b-1', status: OUTBOX_STATUS.pending, createdAt: at(-1_000), nextAttemptAt: at(-1) },
      );
      await pool().query(
        `UPDATE ${TABLE} SET aggregate_id = left(aggregate_id, 1), payload = jsonb_build_object('label', aggregate_id)`,
      );
      const store = storeOf({ ordering: OUTBOX_ORDERING.aggregate });
      const labels = (events: Array<{ payload: unknown }>) =>
        events.map((event) => (event.payload as { label: string }).label);

      const first = await store.claimBatch(10, NOW);
      const whileInFlight = await store.claimBatch(10, NOW);
      const [a1] = first.filter((event) => (event.payload as { label: string }).label === 'a-1');
      await store.markFailed(a1 as NonNullable<typeof a1>, 'failure', NOW);
      const whileOnBackoff = await store.claimBatch(10, at(1));
      const unordered = await storeOf().claimBatch(10, at(1));

      expect({
        first: labels(first),
        whileInFlight: labels(whileInFlight),
        whileOnBackoff: labels(whileOnBackoff),
        unordered: labels(unordered),
      }).toEqual({
        first: ['a-1', 'b-1'],
        whileInFlight: [],
        whileOnBackoff: [],
        // Control: without the option the next event of the aggregate overtakes the one being retried.
        unordered: ['a-2'],
      });
    });

    it('DEAD does not hold the aggregate queue', async () => {
      await put(
        TABLE,
        { label: 'x', status: OUTBOX_STATUS.dead, createdAt: at(-3_000) },
        { label: 'y', status: OUTBOX_STATUS.pending, createdAt: at(-2_000), nextAttemptAt: at(-1) },
      );
      await pool().query(`UPDATE ${TABLE} SET aggregate_id = 'same'`);

      const claimed = await storeOf({ ordering: OUTBOX_ORDERING.aggregate }).claimBatch(10, NOW);

      expect(claimed.map((event) => (event.payload as { label: string }).label)).toEqual(['y']);
    });
  });

  describe('fairness between aggregate_type values (fairness)', () => {
    it('a noisy source with an early backlog does not take the whole batch: the others get their share', async () => {
      await put(
        TABLE,
        ...Array.from({ length: 50 }, (_, i) => ({
          label: `noisy-${i}`,
          status: OUTBOX_STATUS.pending,
          createdAt: at(-100_000 + i),
          nextAttemptAt: at(-1),
        })),
        ...Array.from({ length: 3 }, (_, i) => ({
          label: `quiet-${i}`,
          status: OUTBOX_STATUS.pending,
          createdAt: at(-1_000 + i),
          nextAttemptAt: at(-1),
        })),
      );
      await pool().query(`UPDATE ${TABLE} SET aggregate_type = split_part(aggregate_id, '-', 1)`);
      const kinds = (events: Array<{ aggregateType: string }>) =>
        events.reduce<Record<string, number>>((acc, event) => {
          acc[event.aggregateType] = (acc[event.aggregateType] ?? 0) + 1;
          return acc;
        }, {});

      const fair = await storeOf({ fairness: OUTBOX_FAIRNESS.aggregateType }).claimBatch(10, NOW);
      await pool().query(`UPDATE ${TABLE} SET status = 'pending', claimed_at = NULL, claimed_by = NULL`);
      const strict = await storeOf().claimBatch(10, NOW);

      expect({ fair: kinds(fair), strict: kinds(strict) }).toEqual({
        fair: { noisy: 7, quiet: 3 },
        strict: { noisy: 10 },
      });
    });
  });
});
