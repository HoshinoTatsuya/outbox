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

/** Возможности сверх базового пути — на настоящем Postgres под ролью приложения. */
describeDb('OutboxStore: возможности', () => {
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

  describe('идемпотентная запись по id', () => {
    const ID = '6f1c8a2e-3b4d-4c5e-8f90-a1b2c3d4e5f6';

    it('событие с уже записанным id не пишется второй раз — ни в другом вызове, ни в том же', async () => {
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

    it('два события с одним id в ОДНОМ вызове — пишется ПЕРВОЕ, как между вызовами', async () => {
      const result = await enqueue(storeOf(), [message('first', { id: ID }), message('second', { id: ID })]);

      const rows = await read();
      expect({ result, labels: [...rows.keys()] }).toEqual({
        result: { inserted: 1, merged: 0, duplicates: 1 },
        labels: ['first'],
      });
    });

    it('негодный id и id у типа со слиянием — отказ до записи', async () => {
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

  describe('отложенная доставка deliverAt', () => {
    it('будущий момент — срок события; прошлый — сразу; захват не берёт событие раньше срока', async () => {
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

    it('негодный deliverAt — отказ до записи', async () => {
      const error = await rejectionOf(
        enqueue(storeOf(), [message('x', { deliverAt: new Date(Number.NaN) })]),
      );

      expect((error as Error).name).toBe('RangeError');
    });
  });

  describe('заголовки события (опция headers)', () => {
    const headersStore = (deps: OutboxStoreDeps = {}) =>
      storeOf({ table: HEADERS_TABLE, headers: true }, deps);

    it('явные заголовки и контекст зависимости — в колонку и в захват; явные важнее', async () => {
      const store = headersStore({ headers: () => ({ traceparent: TRACEPARENT, tenant: 'ambient', n: 1 }) });

      await enqueue(store, [message('a', { headers: { tenant: 'explicit' } }), message('b')]);
      const claimed = await store.claimBatch(10, NOW);

      expect(Object.fromEntries(claimed.map((event) => [event.aggregateId, event.headers]))).toEqual({
        a: { traceparent: TRACEPARENT, tenant: 'explicit' },
        // Не-строка из контекста отброшена: заголовки — строки.
        b: { traceparent: TRACEPARENT, tenant: 'ambient' },
      });
    });

    it('негодный traceparent: явный — отказ, из контекста — отброшен; без опции заголовки — отказ', async () => {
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

    it('заголовок из контекста с NUL или непарным суррогатом — отброшен, транзакция вызывающего цела', async () => {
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

    it('явный заголовок с NUL или непарным суррогатом (в имени или значении) — RangeError с именем до запроса', async () => {
      const cases: Array<[string, Record<string, string>]> = [
        ['значение NUL', { x: 'a\u0000b' }],
        ['имя NUL', { 'k\u0000': 'v' }],
        ['значение суррогат', { y: 'z\ud800' }],
        ['имя суррогат', { 'w\udc00': 'v' }],
      ];
      const outcomes: Record<string, string> = {};
      for (const [label, headers] of cases) {
        const error = await rejectionOf(enqueue(headersStore(), [message(label, { headers })]));
        outcomes[label] = `${(error as Error).name}: ${(error as Error).message.split(' — ')[0]}`;
      }

      expect(outcomes).toEqual({
        'значение NUL': 'RangeError: outbox: заголовок "x"',
        'имя NUL': 'RangeError: outbox: заголовок "k\\u0000"',
        'значение суррогат': 'RangeError: outbox: заголовок "y"',
        'имя суррогат': 'RangeError: outbox: заголовок "w\\udc00"',
      });
      expect((await pool().query(`SELECT count(*)::int AS n FROM ${HEADERS_TABLE}`)).rows).toEqual([
        { n: 0 },
      ]);
    });

    it('traceparent версии ff (запрещена W3C): явный — отказ, из контекста — отброшен', async () => {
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

  describe('уведомление о записи (notifyChannel)', () => {
    it('pg_notify уходит при COMMIT и не уходит при откате; одно на транзакцию', async () => {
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
            throw new Error('откат');
          })
          .catch(() => undefined);
        // Барьер: уведомления — до ответа на следующий запрос того же соединения.
        await listener.query('SELECT 1');

        expect(received).toEqual(['outbox_wake']);
      } finally {
        await listener.end();
      }
    });
  });

  describe('инструменты DEAD', () => {
    const dead = (label: string, extra: Partial<Seed> = {}): Seed => ({
      label,
      status: OUTBOX_STATUS.dead,
      attempts: 10,
      lastError: `причина ${label}`,
      createdAt: at(-60_000),
      ...extra,
    });

    it('показать, вернуть в PENDING и удалить — по фильтру; прочие статусы не трогаются', async () => {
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

    it('пустой фильтр и пустые списки — отказ до запроса; все — только all: true', async () => {
      await put(TABLE, dead('d1'), dead('d2'));
      const store = storeOf();

      const errors = [
        await rejectionOf(store.requeueDead({})),
        await rejectionOf(store.deleteDead({ eventTypes: [] })),
        await rejectionOf(store.deadLetters({ ids: [] })),
        await rejectionOf(store.deleteDead({ errorContains: '' })),
        // Негодный uuid отказывал изнутри запроса (22P02), а не до него.
        await rejectionOf(store.deadLetters({ ids: ['6f1c8a2e-3b4d-4c5e-8f90-a1b2c3d4e5f6', 'не-uuid'] })),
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

  it('markDeferred: delayMs не конечное, отрицательное или NaN — RangeError до запроса; Infinity больше не делает событие вечно PENDING', async () => {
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

  it('analyze: статистика таблицы обновляется под ролью приложения — reltuples следует за числом строк', async () => {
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

  describe('горизонт очистки', () => {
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

    it('держатель — сессия с открытой транзакцией: видна, с возрастом и состоянием', async () => {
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

    it('держатель под ЧУЖОЙ ролью: горизонт в транзакциях виден и без привилегий, время — нет', async () => {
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

    it('длинная транзакция раздувает голову индекса захвата; без держателя и после VACUUM — снова дёшево', async () => {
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

      // 2000 мёртвых версий в голове: каждая — визит в кучу на пустом захвате.
      expect({ heldIsCostly: held >= 1_000, releasedIsCheap: released <= 10 }).toEqual({
        heldIsCostly: true,
        releasedIsCheap: true,
      });
    });
  });

  describe('порядок внутри агрегата (ordering)', () => {
    it('захват берёт только старейшее недоставленное событие агрегата; следующее ждёт его исхода', async () => {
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
      await store.markFailed(a1 as NonNullable<typeof a1>, 'отказ', NOW);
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
        // Контроль: без опции следующее событие агрегата обгоняет то, что на повторе.
        unordered: ['a-2'],
      });
    });

    it('DEAD не держит очередь агрегата', async () => {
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

  describe('справедливость между aggregate_type (fairness)', () => {
    it('шумный источник с ранним backlog не забирает всю пачку: остальные получают свою долю', async () => {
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
