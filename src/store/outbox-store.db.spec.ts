import { isDeepStrictEqual } from 'node:util';

import type { SQL } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import { PgDialect } from 'drizzle-orm/pg-core';
import { Pool, types } from 'pg';

import { OUTBOX_DEFAULTS } from '../constants/outbox-defaults.constant';
import { OUTBOX_FAIL_OUTCOME } from '../constants/outbox-fail-outcome.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { OutboxDatabaseError } from '../errors/outbox-database.error';
import { asTransaction } from '../testing/as-transaction';
import {
  closeTransaction,
  createOutboxTable,
  createTestDatabase,
  DEFAULT_TYPE,
  describeDb,
  insertStatements,
  messageOf,
  openTransaction,
  type Row,
  readRows,
  rejectionOf,
  rowOf,
  type Seed,
  seed,
  spyExecutor,
  type TestDatabase,
  waitForLockWaiters,
} from '../testing/outbox-test-database';
import type { NewOutboxMessage } from '../types/new-outbox-message.type';
import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxMessage } from '../types/outbox-message.type';
import type { OutboxTransaction } from '../types/outbox-transaction.type';
import { OutboxStore } from './outbox-store';

const TABLE = 'ob_store';
/** Момент далеко от настоящего: значение по умолчанию (`now()` сервера, часы теста) с ним не совпадёт. */
const NOW = new Date('2026-11-01T12:00:00.000Z');
const at = (offsetMs: number): Date => new Date(NOW.getTime() + offsetMs);
/** Окно перехвата по умолчанию — выведено из потолка: 8 волн × 20 с + волна. */
const RECLAIM_MS = 180_000;
const STUCK_BEFORE = at(-RECLAIM_MS);
const JITTER = Math.floor(0.5 * OUTBOX_DEFAULTS.backoffBaseMs);
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const OTHER_TYPE = 'test.other';

const EVENT_KEYS = [
  'aggregateId',
  'aggregateType',
  'attempts',
  'claimedAt',
  'claimedBy',
  'createdAt',
  'eventType',
  'headers',
  'id',
  'lastError',
  'maxAttempts',
  'nextAttemptAt',
  'payload',
  'publishedAt',
  'status',
];

const newMessage = (label: string, maxAttempts?: number): NewOutboxMessage => ({
  aggregateType: 'agg',
  aggregateId: label,
  eventType: DEFAULT_TYPE,
  payload: { label, version: 7, nested: { tags: ['a', 'b'] } },
  ...(maxAttempts === undefined ? {} : { maxAttempts }),
});

/**
 * Хранилище против Postgres 17: после каждой записи сверяется ПОЛНОЕ состояние
 * строки, прочитанное драйвером pg, а не только ответ метода. Гонки захвата
 * выстраиваются блокировками, а не «запустили параллельно»: без управления
 * порядком вызовы почти всегда сериализуются сами, и проверка зелена при любой
 * реализации.
 */
describeDb('OutboxStore на настоящем Postgres', () => {
  let database: TestDatabase;
  let store: OutboxStore;

  const pool = () => database.pool;
  const read = () => readRows(pool(), TABLE);
  const put = (...rows: Seed[]): Promise<void> => seed(pool(), TABLE, ...rows);
  const storeWith = (
    options: Partial<ConstructorParameters<typeof OutboxStore>[1]> = {},
    db?: OutboxExecutor,
  ) => new OutboxStore(db ?? database.db, { table: TABLE, ...options }, { random: () => 0.5 });
  const enqueueInTransaction = async (
    messages: NewOutboxMessage[],
    afterEnqueue: () => void = () => undefined,
    target: OutboxStore = store,
  ): Promise<void> => {
    await database.db.transaction(async (tx) => {
      await target.enqueue(tx, messages, NOW);
      afterEnqueue();
    });
  };
  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE);
    store = storeWith();
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await pool().query(`TRUNCATE ${TABLE}, test_insert_statements`);
  });

  describe('enqueue в транзакции вызывающего', () => {
    it('коммит: полное состояние строк; created_at и next_attempt_at — переданные часы процесса, а не now() сервера', async () => {
      const result = await database.db.transaction((tx) =>
        store.enqueue(tx, [newMessage('s-1'), newMessage('s-2', 3)], NOW),
      );

      const rows = await read();
      const expected = (label: string, maxAttempts: number): Row => ({
        id: expect.stringMatching(UUID) as unknown as string,
        aggregate_type: 'agg',
        aggregate_id: label,
        event_type: DEFAULT_TYPE,
        payload: { label, version: 7, nested: { tags: ['a', 'b'] } },
        status: OUTBOX_STATUS.pending,
        attempts: 0,
        max_attempts: maxAttempts,
        next_attempt_at: NOW,
        claimed_at: null,
        claimed_by: null,
        published_at: null,
        last_error: null,
        created_at: NOW,
      });
      expect(result).toEqual({ inserted: 2, merged: 0, duplicates: 0 });
      expect(rows.size).toBe(2);
      expect(rowOf(rows, 's-1')).toEqual(expected('s-1', OUTBOX_DEFAULTS.maxAttempts));
      expect(rowOf(rows, 's-2')).toEqual(expected('s-2', 3));
    });

    it('исключение после enqueue внутри транзакции: не остаётся ничего, наружу — исходный отказ', async () => {
      const failure = new Error('сбой после записи события');

      await expect(
        enqueueInTransaction([newMessage('s-1'), newMessage('s-2')], () => {
          throw failure;
        }),
      ).rejects.toBe(failure);

      expect((await read()).size).toBe(0);
      expect(await insertStatements(pool(), TABLE)).toBe(0);
    });

    it('пустой список: ни одного запроса', async () => {
      const spy = spyExecutor(asTransaction(database.db));

      await expect(store.enqueue(spy.executor, [], NOW)).resolves.toEqual({
        inserted: 0,
        merged: 0,
        duplicates: 0,
      });

      expect(spy.texts).toEqual([]);
    });

    it('корневая база вместо транзакции — отказ до первого запроса, даже на пустом списке', async () => {
      const spy = spyExecutor(database.db);
      const root = spy.executor as unknown as OutboxTransaction;

      const errors = [
        await rejectionOf(store.enqueue(root, [newMessage('x')], NOW)),
        await rejectionOf(store.enqueue(root, [], NOW)),
      ];

      const named = (error: unknown) => [
        (error as Error).name,
        (error as Error).message.includes('нужна ТРАНЗАКЦИЯ'),
      ];
      expect(errors.map(named)).toEqual([
        ['TypeError', true],
        ['TypeError', true],
      ]);
      expect(spy.texts).toEqual([]);
      expect((await read()).size).toBe(0);
    });

    it('батчинг: insertBatchSize + 2 события — две инструкции INSERT в одной транзакции', async () => {
      const small = storeWith({ insertBatchSize: 3 });
      const events = Array.from({ length: 5 }, (_, i) => newMessage(`s-${i}`));

      await enqueueInTransaction(events, undefined, small);

      // Строки считает база, а не карта по метке: INSERT без нарезки писал бы
      // каждое событие в каждой инструкции, и карта схлопнула бы дубли.
      const { rows } = await pool().query<{ total: number; distinct: number }>(
        `SELECT count(*)::int AS total, count(DISTINCT aggregate_id)::int AS distinct FROM ${TABLE}`,
      );
      expect(rows).toEqual([{ total: 5, distinct: 5 }]);
      expect(await insertStatements(pool(), TABLE)).toBe(2);
    });

    /** Отказ самой базы на строке `boom` — ограничение, которого проверки до записи не знают. */
    const withBoomCheck = async (work: () => Promise<void>): Promise<void> => {
      await pool().query(
        `ALTER TABLE ${TABLE} ADD CONSTRAINT ${TABLE}_no_boom CHECK (aggregate_id <> 'boom')`,
      );
      try {
        await work();
      } finally {
        await pool().query(`ALTER TABLE ${TABLE} DROP CONSTRAINT ${TABLE}_no_boom`);
      }
    };

    it('отказ ВТОРОГО батча откатывает и первый: enqueue бросает, транзакция целиком', async () => {
      const small = storeWith({ insertBatchSize: 3 });
      const events = Array.from({ length: 5 }, (_, i) => newMessage(`s-${i}`));
      // Ограничение таблицы роняет вставку второго батча.
      events[4] = newMessage('boom');

      await withBoomCheck(async () => {
        await expect(enqueueInTransaction(events, undefined, small)).rejects.toBeInstanceOf(
          OutboxDatabaseError,
        );
      });

      expect((await read()).size).toBe(0);
      expect(await insertStatements(pool(), TABLE)).toBe(0);
    });

    it('отказ enqueue: message — причина Postgres без параметров вставки', async () => {
      // Полный батч, отказ — на ПЕРВОЙ строке: в тексте запроса обёртки drizzle
      // оказались бы все строки с payload.
      const events = Array.from({ length: OUTBOX_DEFAULTS.insertBatchSize }, (_, i) => newMessage(`s-${i}`));
      events[0] = newMessage('boom');

      let error: unknown;
      await withBoomCheck(async () => {
        error = await rejectionOf(enqueueInTransaction(events));
      });

      expect(error).toBeInstanceOf(OutboxDatabaseError);
      const { message, code, operation } = error as OutboxDatabaseError;
      expect({ message, code, operation }).toEqual({
        message: `new row for relation "${TABLE}" violates check constraint "${TABLE}_no_boom"`,
        code: '23514',
        operation: 'enqueue',
      });
    });

    it('вложенная транзакция внутри транзакции вызывающего: отказ внешней работы откатывает и её', async () => {
      const failure = new Error('сбой после вложенной транзакции');

      await expect(
        database.db.transaction(async (tx) => {
          await tx.transaction((inner) => store.enqueue(inner, [newMessage('s-1')], NOW));
          throw failure;
        }),
      ).rejects.toBe(failure);

      expect((await read()).size).toBe(0);
    });

    it('payload: строка ложится jsonb-строкой; undefined, BigInt и неверный maxAttempts — отказ ДО запроса', async () => {
      const spy = spyExecutor(asTransaction(database.db));
      const outcomes: Record<string, string> = {};
      const cases: Array<[string, NewOutboxMessage]> = [
        ['undefined', { ...newMessage('u'), payload: undefined }],
        ['bigint', { ...newMessage('b'), payload: { n: 1n } }],
        ['maxAttempts 0', newMessage('m0', 0)],
        ['maxAttempts 1.5', newMessage('m1', 1.5)],
      ];
      for (const [label, message] of cases) {
        const error = await rejectionOf(store.enqueue(spy.executor, [newMessage('ok'), message], NOW));
        outcomes[label] = (error as Error).name;
      }
      await enqueueInTransaction([{ ...newMessage('str'), payload: 'текст' }]);

      expect(outcomes).toEqual({
        undefined: 'TypeError',
        bigint: 'TypeError',
        'maxAttempts 0': 'RangeError',
        'maxAttempts 1.5': 'RangeError',
      });
      expect(spy.texts).toEqual([]);
      const { rows } = await pool().query<{ kind: string }>(
        `SELECT jsonb_typeof(payload) AS kind FROM ${TABLE} WHERE aggregate_id = 'str'`,
      );
      expect(rows).toEqual([{ kind: 'string' }]);
    });

    it('NUL в payload и payload больше потолка — отказ до запроса; литерал «\\u0000» в строке — пишется', async () => {
      const small = storeWith({ maxPayloadBytes: 64 });
      const spy = spyExecutor(asTransaction(database.db));
      const errors = [
        await rejectionOf(
          small.enqueue(spy.executor, [{ ...newMessage('nul'), payload: { text: 'a\u0000b' } }], NOW),
        ),
        await rejectionOf(
          small.enqueue(spy.executor, [{ ...newMessage('big'), payload: { text: 'x'.repeat(100) } }], NOW),
        ),
      ];
      const literal = { text: 'путь C:\\u0000' };
      await enqueueInTransaction([{ ...newMessage('literal'), payload: literal }], undefined, small);

      expect(errors.map((error) => [(error as Error).name, (error as Error).message.slice(0, 24)])).toEqual([
        ['TypeError', 'outbox: payload содержит'],
        ['RangeError', 'outbox: payload 111 байт'],
      ]);
      expect(spy.texts).toEqual([]);
      expect(rowOf(await read(), 'literal').payload).toEqual(literal);
    });

    it('непарный суррогат в payload — RangeError с именем поля до запроса; пара (эмодзи) — пишется', async () => {
      const spy = spyExecutor(asTransaction(database.db));
      const errors = [
        await rejectionOf(
          store.enqueue(spy.executor, [{ ...newMessage('hi'), payload: { t: 'a\ud800' } }], NOW),
        ),
        await rejectionOf(store.enqueue(spy.executor, [{ ...newMessage('lo'), payload: ['\udfff'] }], NOW)),
        await rejectionOf(
          store.enqueue(spy.executor, [{ ...newMessage('key'), payload: { 'k\ud800': 1 } }], NOW),
        ),
      ];
      const pair = { t: 'обрезано 😀', literal: 'C:\\ud800' };
      await enqueueInTransaction([{ ...newMessage('pair'), payload: pair }]);

      expect(
        errors.map((error) => `${(error as Error).name}: ${(error as Error).message.split(' — ')[0]}`),
      ).toEqual([
        'RangeError: outbox.enqueue: payload',
        'RangeError: outbox.enqueue: payload',
        'RangeError: outbox.enqueue: payload',
      ]);
      expect(spy.texts).toEqual([]);
      expect(rowOf(await read(), 'pair').payload).toEqual(pair);
    });

    it('ключевые поля: не строка, длиннее колонки (в знаках, как varchar) и NUL — отказ ДО запроса; ровно в колонку — пишется', async () => {
      const spy = spyExecutor(asTransaction(database.db));
      const cases: Array<[string, Partial<NewOutboxMessage>]> = [
        ['aggregateType 65', { aggregateType: 't'.repeat(65) }],
        ['aggregateId 129', { aggregateId: 'i'.repeat(129) }],
        ['eventType 65', { eventType: 'e'.repeat(65) }],
        ['aggregateId число', { aggregateId: 42 as unknown as string }],
        ['eventType undefined', { eventType: undefined as unknown as string }],
        ['aggregateType NUL', { aggregateType: 'a\u0000b' }],
        ['aggregateId суррогат', { aggregateId: 'z\ud800' }],
        ['aggregateType суррогат', { aggregateType: '\udc00a' }],
        ['eventType суррогат', { eventType: 'e\ud83d' }],
      ];
      const outcomes: Record<string, string> = {};
      for (const [label, patch] of cases) {
        const error = await rejectionOf(store.enqueue(spy.executor, [{ ...newMessage('k'), ...patch }], NOW));
        outcomes[label] = `${(error as Error).name}: ${(error as Error).message.split(' — ')[0]}`;
      }
      const edge = {
        aggregateType: '😀'.repeat(64),
        aggregateId: '😀'.repeat(128),
        eventType: '😀'.repeat(64),
      };
      await enqueueInTransaction([{ ...newMessage('edge'), ...edge }]);

      expect(outcomes).toEqual({
        'aggregateType 65': 'RangeError: outbox.enqueue: aggregateType',
        'aggregateId 129': 'RangeError: outbox.enqueue: aggregateId',
        'eventType 65': 'RangeError: outbox.enqueue: eventType',
        'aggregateId число': 'RangeError: outbox.enqueue: aggregateId',
        'eventType undefined': 'RangeError: outbox.enqueue: eventType',
        'aggregateType NUL': 'RangeError: outbox.enqueue: aggregateType',
        'aggregateId суррогат': 'RangeError: outbox.enqueue: aggregateId',
        'aggregateType суррогат': 'RangeError: outbox.enqueue: aggregateType',
        'eventType суррогат': 'RangeError: outbox.enqueue: eventType',
      });
      expect(spy.texts).toEqual([]);
      const { rows } = await pool().query(
        `SELECT aggregate_type, aggregate_id, event_type FROM ${TABLE} WHERE status = 'pending'`,
      );
      expect(rows).toEqual([
        { aggregate_type: edge.aggregateType, aggregate_id: edge.aggregateId, event_type: edge.eventType },
      ]);
    });

    it('payload сериализуется ОДИН раз на событие', async () => {
      const stringify = jest.spyOn(JSON, 'stringify');

      await enqueueInTransaction([newMessage('a'), newMessage('b'), newMessage('c')]);

      expect(stringify).toHaveBeenCalledTimes(3);
    });

    it('негодный payload в ПОСЛЕДНЕЙ пачке — отказ до первой инструкции, а не после записанных пачек', async () => {
      const small = storeWith({ insertBatchSize: 1 });
      const spy = spyExecutor(asTransaction(database.db));
      const events = [newMessage('a'), newMessage('b'), { ...newMessage('bad'), payload: { n: 1n } }];

      const error = await rejectionOf(small.enqueue(spy.executor, events, NOW));

      expect(error).toBeInstanceOf(TypeError);
      expect(spy.texts).toEqual([]);
    });
  });

  describe('retireStuck', () => {
    const exhausted = (label: string, claimedAt: Date): Seed => ({
      label,
      status: OUTBOX_STATUS.dispatching,
      claimedAt,
      claimedBy: `token-${label}`,
      attempts: OUTBOX_DEFAULTS.maxAttempts - 1,
      createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs - 1),
    });

    it('снимает только захват СТАРШЕ окна перехвата: свежая доставка с исчерпанными попытками и сроком — не DEAD', async () => {
      await put(
        exhausted('stuck', STUCK_BEFORE),
        exhausted('fresh', at(-RECLAIM_MS + 1)),
        exhausted('just-claimed', NOW),
      );

      const retired = await store.retireStuck(NOW);

      const rows = await read();
      expect(retired).toEqual([DEFAULT_TYPE]);
      expect(
        Object.fromEntries([...rows.values()].map((row) => [row.aggregate_id, [row.status, row.attempts]])),
      ).toEqual({
        stuck: [OUTBOX_STATUS.dead, OUTBOX_DEFAULTS.maxAttempts],
        fresh: [OUTBOX_STATUS.dispatching, OUTBOX_DEFAULTS.maxAttempts - 1],
        'just-claimed': [OUTBOX_STATUS.dispatching, OUTBOX_DEFAULTS.maxAttempts - 1],
      });
    });
  });

  describe('claimBatch', () => {
    it('забирает ровно claimable-строки, включая границы, в порядке created_at; остальные не трогает', async () => {
      // Порядок вставки НЕ совпадает с created_at: без ORDER BY выдача шла бы в порядке вставки.
      await put(
        { label: 'not-due', status: OUTBOX_STATUS.pending, nextAttemptAt: at(1), createdAt: at(-10_000) },
        { label: 'due-boundary', status: OUTBOX_STATUS.pending, nextAttemptAt: NOW, createdAt: at(-5_000) },
        {
          label: 'stuck-fresh',
          status: OUTBOX_STATUS.dispatching,
          claimedAt: at(-RECLAIM_MS + 1),
          claimedBy: 'live-replica',
          createdAt: at(-9_000),
        },
        {
          label: 'stuck-boundary',
          status: OUTBOX_STATUS.dispatching,
          claimedAt: STUCK_BEFORE,
          claimedBy: 'dead-replica',
          attempts: 4,
          lastError: 'прошлый отказ',
          createdAt: at(-7_000),
        },
        {
          label: 'published',
          status: OUTBOX_STATUS.published,
          publishedAt: at(-2_000),
          createdAt: at(-8_000),
        },
        { label: 'dead', status: OUTBOX_STATUS.dead, createdAt: at(-6_000) },
        { label: 'rejected', status: OUTBOX_STATUS.rejected, publishedAt: at(-2_000), createdAt: at(-6_500) },
        { label: 'due-past', status: OUTBOX_STATUS.pending, nextAttemptAt: at(-1), createdAt: at(-3_000) },
      );
      const before = await read();

      const batch = await store.claimBatch(10, NOW);

      const after = await read();
      const claimed = ['stuck-boundary', 'due-boundary', 'due-past'];
      expect(batch.map((event) => event.aggregateId)).toEqual(claimed);
      const token = batch[0]?.claimedBy;
      expect(token).toMatch(UUID);
      for (const label of claimed) {
        const prior = rowOf(before, label);
        expect(rowOf(after, label)).toEqual({
          ...prior,
          status: OUTBOX_STATUS.dispatching,
          claimed_at: NOW,
          claimed_by: token,
          // Перехват зависшей доставки тратит попытку; захват PENDING — нет.
          attempts: Number(prior?.attempts) + (prior?.status === OUTBOX_STATUS.dispatching ? 1 : 0),
        });
      }
      // Контроль фикстуры: среди захваченных есть и перехват, и PENDING.
      expect(claimed.map((label) => rowOf(before, label)?.status)).toEqual(
        expect.arrayContaining([OUTBOX_STATUS.dispatching, OUTBOX_STATUS.pending]),
      );
      for (const label of ['not-due', 'stuck-fresh', 'published', 'dead', 'rejected']) {
        expect(rowOf(after, label)).toEqual(rowOf(before, label));
      }
      // Ответ — ровно строки базы после захвата, как их читает драйвер pg.
      expect(batch.map((event) => Object.keys(event).sort())).toEqual(claimed.map(() => EVENT_KEYS));
      expect(batch).toEqual(claimed.map((label) => messageOf(rowOf(after, label))));
      for (const event of batch) {
        expect(typeof event.attempts).toBe('number');
        expect(event.nextAttemptAt).toBeInstanceOf(Date);
        expect(event.createdAt).toBeInstanceOf(Date);
        expect(event.claimedAt).toBeInstanceOf(Date);
      }
    });

    it('подменённый парсер времени — отказ ДО захвата: события остаются PENDING, попытки не тратятся', async () => {
      await put({ label: 'e', status: OUTBOX_STATUS.pending, nextAttemptAt: at(-1), createdAt: at(-1_000) });
      const before = await read();
      const original = types.getTypeParser(types.builtins.TIMESTAMP);
      types.setTypeParser(types.builtins.TIMESTAMP, (value: string) => value);
      const claiming = storeWith();
      let error: unknown;
      try {
        error = await rejectionOf(claiming.claimBatch(10, NOW));
      } finally {
        types.setTypeParser(types.builtins.TIMESTAMP, original);
      }

      expect(String((error as Error).message)).toContain('парсер типа');
      expect(await read()).toEqual(before);
      // Отказ не запоминается: парсер вернули — то же хранилище захватывает.
      await expect(claiming.claimBatch(10, NOW)).resolves.toHaveLength(1);
    });

    it('limit отбирает САМЫЕ СТАРЫЕ по created_at, а не первые вставленные', async () => {
      await put(
        { label: 'c3', status: OUTBOX_STATUS.pending, createdAt: at(-1_000) },
        { label: 'c2', status: OUTBOX_STATUS.pending, createdAt: at(-2_000) },
        { label: 'c1', status: OUTBOX_STATUS.pending, createdAt: at(-3_000) },
      );
      const before = await read();

      const batch = await store.claimBatch(2, NOW);

      expect(batch.map((event) => event.aggregateId)).toEqual(['c1', 'c2']);
      expect(rowOf(await read(), 'c3')).toEqual(rowOf(before, 'c3'));
    });

    it('limit держит и залипшие DISPATCHING: захват не трогает залипшие строки вне выборки', async () => {
      const stuck = (label: string, createdAt: Date): Seed => ({
        label,
        status: OUTBOX_STATUS.dispatching,
        claimedAt: at(-2 * RECLAIM_MS),
        claimedBy: 'dead-replica',
        createdAt,
      });
      await put(stuck('stuck-3', at(-1_000)), stuck('stuck-2', at(-2_000)), stuck('stuck-1', at(-3_000)));
      const before = await read();

      const batch = await store.claimBatch(1, NOW);

      const after = await read();
      expect(batch.map((event) => event.aggregateId)).toEqual(['stuck-1']);
      expect(rowOf(after, 'stuck-2')).toEqual(rowOf(before, 'stuck-2'));
      expect(rowOf(after, 'stuck-3')).toEqual(rowOf(before, 'stuck-3'));
    });

    it('типы на паузе не забираются ни в PENDING, ни в залипшем DISPATCHING; прочие — забираются', async () => {
      await put(
        { label: 'paused-pending', status: OUTBOX_STATUS.pending, createdAt: at(-3_000) },
        {
          label: 'paused-stuck',
          status: OUTBOX_STATUS.dispatching,
          claimedAt: STUCK_BEFORE,
          claimedBy: 'dead-replica',
          createdAt: at(-2_000),
        },
        { label: 'other', status: OUTBOX_STATUS.pending, eventType: OTHER_TYPE, createdAt: at(-1_000) },
      );
      const before = await read();

      const batch = await store.claimBatch(10, NOW, [DEFAULT_TYPE]);

      expect(batch.map((event) => event.aggregateId)).toEqual(['other']);
      const after = await read();
      for (const label of ['paused-pending', 'paused-stuck']) {
        expect(rowOf(after, label)).toEqual(rowOf(before, label));
      }
      // Пустой список исключений — без условия: забирается всё.
      const rest = await store.claimBatch(10, NOW, []);
      expect(rest.map((event) => event.aggregateId)).toEqual(['paused-pending', 'paused-stuck']);
    });

    it('нет кандидатов или limit 0 — пустой ответ, строки не тронуты', async () => {
      await put(
        { label: 'not-due', status: OUTBOX_STATUS.pending, nextAttemptAt: at(60_000), createdAt: at(-1_000) },
        { label: 'due', status: OUTBOX_STATUS.pending, createdAt: at(-2_000) },
      );
      const before = await read();

      await expect(store.claimBatch(0, NOW)).resolves.toEqual([]);
      expect(await read()).toEqual(before);
      await pool().query(`DELETE FROM ${TABLE} WHERE aggregate_id = 'due'`);
      await expect(store.claimBatch(10, NOW)).resolves.toEqual([]);

      expect(rowOf(await read(), 'not-due')).toEqual(rowOf(before, 'not-due'));
    });

    it('SKIP LOCKED: строку, которую держит другая транзакция, захват пропускает, а не ждёт', async () => {
      await put(
        { label: 'held', status: OUTBOX_STATUS.pending, createdAt: at(-2_000) },
        { label: 'free', status: OUTBOX_STATUS.pending, createdAt: at(-1_000) },
      );
      const holder = await openTransaction(database.url);
      try {
        await holder.query(`SELECT 1 FROM ${TABLE} WHERE aggregate_id = 'held' FOR UPDATE`);
        let timer: NodeJS.Timeout | undefined;
        const waited = new Promise<'ждал блокировку'>((resolve) => {
          timer = setTimeout(() => resolve('ждал блокировку'), 3_000);
        });

        const outcome = await Promise.race([store.claimBatch(10, NOW), waited]);
        clearTimeout(timer);

        expect(outcome === 'ждал блокировку' ? outcome : outcome.map((event) => event.aggregateId)).toEqual([
          'free',
        ]);
      } finally {
        await closeTransaction(holder);
      }
      expect(rowOf(await read(), 'held').status).toBe(OUTBOX_STATUS.pending);
    });

    // Свойство целиком: оба захвата выстроены за блокировкой таблицы и
    // отпущены одновременно. Без FOR UPDATE оба выбрали бы одни и те же
    // строки, и второй UPDATE переписал бы токен первого.
    it('два одновременных claimBatch никогда не возвращают один id', async () => {
      await put(
        ...Array.from({ length: 20 }, (_, i) => ({
          label: `e-${String(i).padStart(2, '0')}`,
          status: OUTBOX_STATUS.pending,
          createdAt: at(-100_000 + i),
        })),
      );
      const locker = await openTransaction(database.url);
      try {
        await locker.query(`LOCK TABLE ${TABLE} IN EXCLUSIVE MODE`);
        const first = store.claimBatch(50, NOW);
        const second = store.claimBatch(50, NOW);
        await waitForLockWaiters(pool(), 'candidates', 2);
        await locker.query('COMMIT');

        const [a, b] = await Promise.all([first, second]);
        const idsA = a.map((event) => event.id);
        const idsB = b.map((event) => event.id);
        expect(idsA.filter((id) => idsB.includes(id))).toEqual([]);
        expect(idsA.length + idsB.length).toBe(20);
        const after = await read();
        for (const event of [...a, ...b]) {
          expect(rowOf(after, event.aggregateId).claimed_by).toBe(event.claimedBy);
        }
      } finally {
        await closeTransaction(locker);
      }
    });

    it('payload — jsonb-строка: claimBatch отдаёт то же, что читает драйвер pg (разбор один раз)', async () => {
      await pool().query(
        `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, next_attempt_at, created_at)
         VALUES ('agg', 's-str', $1, to_jsonb($2::text), 'pending', $3, $3)`,
        [DEFAULT_TYPE, JSON.stringify({ label: 's-str' }), at(-1_000)],
      );
      const raw = rowOf(await read(), 's-str').payload;
      // Фикстура обязана быть строкой — иначе проверка ни о чём.
      expect(typeof raw).toBe('string');

      const batch = await store.claimBatch(10, NOW);

      expect(batch.map((event) => event.payload)).toEqual([raw]);
    });

    it('created_at = -infinity: событие приходит с Date (Invalid), а не с числом', async () => {
      await pool().query(
        `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, next_attempt_at, created_at)
         VALUES ('agg', 'inf', $1, '{}', 'pending', $2, '-infinity')`,
        [DEFAULT_TYPE, at(-1_000)],
      );

      const [event] = await store.claimBatch(10, NOW);

      expect({
        type: event?.createdAt instanceof Date ? 'Date' : typeof event?.createdAt,
        time: event?.createdAt.getTime(),
      }).toEqual({ type: 'Date', time: Number.NaN });
    });

    it('строки после прошлого захвата: PUBLISHED, DEAD и PENDING на backoff не забираются; отложенное и брошенное — забираются', async () => {
      await put(
        { label: 'published', status: OUTBOX_STATUS.pending, createdAt: at(-5_000) },
        {
          label: 'dead',
          status: OUTBOX_STATUS.pending,
          attempts: 9,
          maxAttempts: 10,
          createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs - 4_000),
        },
        { label: 'backoff', status: OUTBOX_STATUS.pending, attempts: 6, createdAt: at(-3_000) },
        { label: 'deferred', status: OUTBOX_STATUS.pending, createdAt: at(-2_000) },
        { label: 'orphaned', status: OUTBOX_STATUS.pending, createdAt: at(-1_000) },
      );
      const first = await store.claimBatch(10, NOW);
      const claimed = (label: string): OutboxMessage => {
        const event = first.find((candidate) => candidate.aggregateId === label);
        if (event === undefined) {
          throw new Error(`claimBatch не вернул ${label}`);
        }
        return event;
      };
      await store.markPublished([claimed('published')], NOW);
      await expect(store.markFailed(claimed('dead'), 'boom', NOW)).resolves.toBe(OUTBOX_FAIL_OUTCOME.dead);
      // attempts 6 → 7: backoff 320 с — к `later` (окно перехвата + 1 мс) срок не настал.
      await store.markFailed(claimed('backoff'), 'boom', NOW);
      // Пауза 30 с + jitter — к `later` срок настал.
      await store.markDeferred(claimed('deferred'), 'later', NOW);
      // 'orphaned' остаётся DISPATCHING: реплика умерла между захватом и отметкой.
      const before = await read();

      const second = await store.claimBatch(10, at(RECLAIM_MS + 1));

      expect(second.map((event) => event.aggregateId)).toEqual(['deferred', 'orphaned']);
      const after = await read();
      for (const label of ['published', 'dead', 'backoff']) {
        expect(rowOf(after, label)).toEqual(rowOf(before, label));
      }
    });
  });

  describe('отметки', () => {
    const dispatching = (label: string, extra: Partial<Seed> = {}): Seed => ({
      label,
      status: OUTBOX_STATUS.dispatching,
      claimedAt: at(-500),
      claimedBy: 'replica',
      createdAt: at(-9_000),
      ...extra,
    });

    it('markPublished: PUBLISHED, published_at = now, причина обнуляется — только у переданных строк своего захвата', async () => {
      await put(
        dispatching('x', { lastError: 'prev', attempts: 2 }),
        dispatching('y', { lastError: 'prev', createdAt: at(-8_000) }),
        dispatching('z', { lastError: 'prev', createdAt: at(-7_000) }),
      );
      const before = await read();

      const marked = await store.markPublished(
        [messageOf(rowOf(before, 'x')), messageOf(rowOf(before, 'y'))],
        NOW,
      );

      const after = await read();
      expect(marked).toBe(2);
      for (const label of ['x', 'y']) {
        expect(rowOf(after, label)).toEqual({
          ...rowOf(before, label),
          status: OUTBOX_STATUS.published,
          published_at: NOW,
          last_error: null,
        });
      }
      expect(rowOf(after, 'z')).toEqual(rowOf(before, 'z'));
    });

    it('markPublished([]) и событие без токена захвата — ни одного запроса', async () => {
      await put({ label: 'p', status: OUTBOX_STATUS.pending, createdAt: at(-1_000) });
      const spy = spyExecutor(database.db);
      const spied = storeWith({}, spy.executor);
      const pending = messageOf(rowOf(await read(), 'p'));

      const outcomes = [
        await spied.markPublished([], NOW),
        await spied.markPublished([pending], NOW),
        await spied.markFailed(pending, 'r', NOW),
        await spied.markDeferred(pending, 'r', NOW),
      ];

      expect(outcomes).toEqual([0, 0, OUTBOX_FAIL_OUTCOME.stale, false]);
      expect(spy.texts).toEqual([]);
    });

    it('markDeferred: PENDING на паузу + jitter без траты попытки; claimed_* не трогает; причина обрезается', async () => {
      await put(
        dispatching('e', { attempts: 9, maxAttempts: 10 }),
        dispatching('other', { createdAt: at(-8_000) }),
      );
      const before = await read();

      const done = await store.markDeferred(messageOf(rowOf(before, 'e')), 'y'.repeat(1_500), NOW);

      const after = await read();
      expect(done).toBe(true);
      expect(rowOf(after, 'e')).toEqual({
        ...rowOf(before, 'e'),
        status: OUTBOX_STATUS.pending,
        last_error: 'y'.repeat(OUTBOX_DEFAULTS.lastErrorMaxLength),
        next_attempt_at: at(OUTBOX_DEFAULTS.backpressureDelayMs + JITTER),
      });
      expect(rowOf(after, 'other')).toEqual(rowOf(before, 'other'));
    });

    it('jitter по умолчанию — Math.random в момент вызова, а не ссылка, снятая при создании', async () => {
      // Хранилище без своего random создаётся ДО подмены: ссылка, снятая при
      // создании, подмены бы не увидела.
      const lazy = new OutboxStore(database.db, { table: TABLE });
      jest.spyOn(Math, 'random').mockReturnValue(0.5);
      await put(dispatching('lazy'));
      const before = await read();

      await lazy.markDeferred(messageOf(rowOf(before, 'lazy')), 'r', NOW);

      expect(rowOf(await read(), 'lazy').next_attempt_at).toEqual(
        at(OUTBOX_DEFAULTS.backpressureDelayMs + JITTER),
      );
    });

    it('markFailed: попытка +1 от ПЕРЕДАННОГО события, backoff с jitter; DEAD — только когда исчерпаны и попытки, и срок', async () => {
      await put(
        dispatching('retry', { attempts: 5 }),
        dispatching('exhaust', { attempts: 9, createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs) }),
        dispatching('exhaust-young', { attempts: 9, createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs + 1) }),
        dispatching('old-not-exhausted', { attempts: 3, createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs - 1) }),
      );
      const before = await read();

      // Событие несёт attempts = 2, в базе — 5: счётчик берётся из события.
      const outcomes = [
        await store.markFailed({ ...messageOf(rowOf(before, 'retry')), attempts: 2 }, 'x'.repeat(1_500), NOW),
        await store.markFailed(messageOf(rowOf(before, 'exhaust')), 'boom', NOW),
        await store.markFailed(messageOf(rowOf(before, 'exhaust-young')), 'boom', NOW),
        await store.markFailed(messageOf(rowOf(before, 'old-not-exhausted')), 'boom', NOW),
      ];

      const after = await read();
      expect(outcomes).toEqual([
        OUTBOX_FAIL_OUTCOME.retry,
        OUTBOX_FAIL_OUTCOME.dead,
        OUTBOX_FAIL_OUTCOME.retry,
        OUTBOX_FAIL_OUTCOME.retry,
      ]);
      expect(rowOf(after, 'retry')).toEqual({
        ...rowOf(before, 'retry'),
        status: OUTBOX_STATUS.pending,
        attempts: 3,
        last_error: 'x'.repeat(OUTBOX_DEFAULTS.lastErrorMaxLength),
        next_attempt_at: at(OUTBOX_DEFAULTS.backoffBaseMs * 4 + JITTER),
      });
      expect(rowOf(after, 'exhaust')).toEqual({
        ...rowOf(before, 'exhaust'),
        status: OUTBOX_STATUS.dead,
        attempts: 10,
        last_error: 'boom',
        next_attempt_at: at(OUTBOX_DEFAULTS.backoffMaxMs + JITTER),
      });
      // Попытки исчерпаны, но срока нет: простой получателя короче суток в DEAD не уводит.
      expect(rowOf(after, 'exhaust-young')).toEqual({
        ...rowOf(before, 'exhaust-young'),
        status: OUTBOX_STATUS.pending,
        attempts: 10,
        last_error: 'boom',
        next_attempt_at: at(OUTBOX_DEFAULTS.backoffMaxMs + JITTER),
      });
      expect(rowOf(after, 'old-not-exhausted').status).toBe(OUTBOX_STATUS.pending);
    });

    it('markFailed с deadAfterMs = 0: DEAD по одним попыткам', async () => {
      const byAttempts = storeWith({ deadAfterMs: 0, maxAttempts: 3 });
      await put(dispatching('young', { attempts: 2, maxAttempts: 3, createdAt: at(-1) }));

      const outcome = await byAttempts.markFailed(messageOf(rowOf(await read(), 'young')), 'boom', NOW);

      expect({ outcome, status: rowOf(await read(), 'young').status }).toEqual({
        outcome: OUTBOX_FAIL_OUTCOME.dead,
        status: OUTBOX_STATUS.dead,
      });
    });
  });

  /**
   * Свой захват — два условия: статус DISPATCHING и токен захвата. Каждое
   * проверяется ОТДЕЛЬНО: в фикстуре, где строка перехвачена и уже
   * опубликована, расходятся оба, и снятие любого одного проверка не видит —
   * второе маскирует его.
   */
  describe('отметки пачкой', () => {
    const claimed = (label: string, extra: Partial<Seed> = {}): Seed => ({
      label,
      status: OUTBOX_STATUS.dispatching,
      claimedAt: at(-1_000),
      claimedBy: 'our-token',
      createdAt: at(-9_000),
      ...extra,
    });

    it('markFailedMany: одна инструкция на пачку; исход у каждого — повтор, DEAD или опоздание (чужой токен)', async () => {
      await put(
        claimed('retry', { attempts: 1 }),
        claimed('dead', { attempts: 9, createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs - 1) }),
        claimed('foreign', { claimedBy: 'other-replica' }),
      );
      const rows = await read();
      const spy = spyExecutor(database.db);
      const marking = storeWith({}, spy.executor);
      const items = ['retry', 'dead', 'foreign'].map((label) => ({
        message: { ...messageOf(rowOf(rows, label)), claimedBy: 'our-token' },
        reason: `отказ ${label}`,
      }));

      const outcomes = await marking.markFailedMany(items, NOW);

      expect(outcomes).toEqual([
        OUTBOX_FAIL_OUTCOME.retry,
        OUTBOX_FAIL_OUTCOME.dead,
        OUTBOX_FAIL_OUTCOME.stale,
      ]);
      expect(spy.texts).toHaveLength(1);
      const after = await read();
      expect(rowOf(after, 'retry')).toMatchObject({
        status: OUTBOX_STATUS.pending,
        attempts: 2,
        last_error: 'отказ retry',
        next_attempt_at: at(2 * OUTBOX_DEFAULTS.backoffBaseMs + JITTER),
      });
      expect(rowOf(after, 'dead')).toMatchObject({ status: OUTBOX_STATUS.dead, attempts: 10 });
      expect(rowOf(after, 'foreign')).toEqual(rowOf(rows, 'foreign'));
    });

    it('markDeferredMany: одна инструкция; у каждого свой срок; попытки не тратятся', async () => {
      await put(claimed('a', { attempts: 3 }), claimed('b'));
      const rows = await read();
      const spy = spyExecutor(database.db);

      const done = await storeWith({}, spy.executor).markDeferredMany(
        [
          { message: messageOf(rowOf(rows, 'a')), reason: 'занят' },
          { message: messageOf(rowOf(rows, 'b')), reason: 'стоп', delayMs: 0 },
        ],
        NOW,
      );

      expect(done).toEqual([true, true]);
      expect(spy.texts).toHaveLength(1);
      const after = await read();
      expect(rowOf(after, 'a')).toMatchObject({
        status: OUTBOX_STATUS.pending,
        attempts: 3,
        next_attempt_at: at(OUTBOX_DEFAULTS.backpressureDelayMs + JITTER),
      });
      expect(rowOf(after, 'b')).toMatchObject({ status: OUTBOX_STATUS.pending, next_attempt_at: at(JITTER) });
    });
  });

  describe('отметки опоздавшего прохода', () => {
    const rejecting = () => storeWith({ rejected: true });

    it('рубеж «токен»: строка DISPATCHING под ЧУЖИМ токеном — ни одна отметка её не трогает, хотя статус совпадает', async () => {
      await put(
        { label: 'p', status: OUTBOX_STATUS.pending, createdAt: at(-4_000) },
        { label: 'f', status: OUTBOX_STATUS.pending, createdAt: at(-3_000) },
        { label: 'd', status: OUTBOX_STATUS.pending, createdAt: at(-2_000) },
        { label: 'r', status: OUTBOX_STATUS.pending, createdAt: at(-1_000) },
      );
      const fromA = await store.claimBatch(10, NOW);
      const later = at(RECLAIM_MS + 1);
      const fromB = await store.claimBatch(10, later);
      expect(fromB.map((event) => event.aggregateId)).toEqual(['p', 'f', 'd', 'r']);
      const [p, f, d, r] = fromA;
      if (!p || !f || !d || !r) {
        throw new Error('claimBatch вернул меньше четырёх событий');
      }
      const inFlight = await read();

      const outcomes = {
        published: await store.markPublished([p], later),
        failed: await store.markFailed(f, 'опоздавший отказ A', later),
        deferred: await store.markDeferred(d, 'опоздавший backpressure A', later),
        rejected: await rejecting().markRejected([{ message: r, reason: 'опоздавший отказ A' }], later),
      };

      expect(outcomes).toEqual({
        published: 0,
        failed: OUTBOX_FAIL_OUTCOME.stale,
        deferred: false,
        rejected: 0,
      });
      const after = await read();
      for (const label of ['p', 'f', 'd', 'r']) {
        expect(rowOf(after, label)).toEqual(rowOf(inFlight, label));
        expect(rowOf(after, label).status).toBe(OUTBOX_STATUS.dispatching);
      }
    });

    it('рубеж «статус»: строка с НАШИМ токеном, уже вышедшая из DISPATCHING, — повторная отметка её не трогает', async () => {
      await put(
        { label: 'p', status: OUTBOX_STATUS.pending, createdAt: at(-4_000) },
        { label: 'f', status: OUTBOX_STATUS.pending, createdAt: at(-3_000) },
        { label: 'd', status: OUTBOX_STATUS.pending, createdAt: at(-2_000) },
        { label: 'r', status: OUTBOX_STATUS.pending, createdAt: at(-1_000) },
      );
      const batch = await store.claimBatch(10, NOW);
      expect(await store.markPublished(batch, NOW)).toBe(4);
      const published = await read();
      // Токен в строке тот же, что у события: различается только статус.
      for (const event of batch) {
        expect(rowOf(published, event.aggregateId).claimed_by).toBe(event.claimedBy);
      }
      const [p, f, d, r] = batch;
      if (!p || !f || !d || !r) {
        throw new Error('claimBatch вернул меньше четырёх событий');
      }

      const outcomes = {
        published: await store.markPublished([p], at(1_000)),
        failed: await store.markFailed(f, 'поздний отказ', at(1_000)),
        deferred: await store.markDeferred(d, 'поздний backpressure', at(1_000)),
        rejected: await rejecting().markRejected([{ message: r, reason: 'поздний отказ' }], at(1_000)),
      };

      expect(outcomes).toEqual({
        published: 0,
        failed: OUTBOX_FAIL_OUTCOME.stale,
        deferred: false,
        rejected: 0,
      });
      expect(await read()).toEqual(published);
    });
  });

  describe('markRejected (опция rejected)', () => {
    it('без опции — отказ настройки, строки не тронуты', async () => {
      await put({ label: 'e', status: OUTBOX_STATUS.pending, createdAt: at(-1_000) });
      const [event] = await store.claimBatch(10, NOW);
      if (!event) {
        throw new Error('нет события');
      }
      const before = await read();

      await expect(store.markRejected([{ message: event, reason: 'r' }], NOW)).rejects.toBeInstanceOf(
        OutboxConfigError,
      );

      expect(await read()).toEqual(before);
    });

    it('REJECTED сразу, попытка +1, своя причина каждому (обрезанная), published_at = now; повтор id — первая причина и одна попытка', async () => {
      const rejecting = storeWith({ rejected: true });
      await put(
        { label: 'a', status: OUTBOX_STATUS.pending, attempts: 2, createdAt: at(-3_000) },
        { label: 'b', status: OUTBOX_STATUS.pending, createdAt: at(-2_000) },
        { label: 'c', status: OUTBOX_STATUS.pending, createdAt: at(-1_000) },
      );
      const batch = await rejecting.claimBatch(10, NOW);
      const [a, b] = batch;
      if (!a || !b) {
        throw new Error('нет событий');
      }
      const before = await read();

      const marked = await rejecting.markRejected(
        [
          { message: a, reason: 'причина a' },
          { message: b, reason: 'z'.repeat(1_500) },
          { message: a, reason: 'вторая причина a' },
        ],
        NOW,
      );

      const after = await read();
      expect(marked).toBe(2);
      expect(rowOf(after, 'a')).toEqual({
        ...rowOf(before, 'a'),
        status: OUTBOX_STATUS.rejected,
        attempts: 3,
        last_error: 'причина a',
        published_at: NOW,
      });
      expect(rowOf(after, 'b')).toEqual({
        ...rowOf(before, 'b'),
        status: OUTBOX_STATUS.rejected,
        attempts: 1,
        last_error: 'z'.repeat(OUTBOX_DEFAULTS.lastErrorMaxLength),
        published_at: NOW,
      });
      expect(rowOf(after, 'c')).toEqual(rowOf(before, 'c'));
    });
  });

  describe('missingIndexes', () => {
    it('таблица из outboxTableSql — все индексы на месте; снятый индекс порядка захвата назван', async () => {
      await expect(store.missingIndexes()).resolves.toEqual([]);
      await pool().query(`DROP INDEX ${TABLE}_claim_order_idx`);
      try {
        await expect(store.missingIndexes()).resolves.toEqual([`${TABLE}_claim_order_idx`]);
      } finally {
        await pool().query(
          `CREATE INDEX ${TABLE}_claim_order_idx ON ${TABLE} (created_at, id) WHERE status IN ('pending', 'dispatching')`,
        );
      }
    });

    const CLAIM_ORDER = `${TABLE}_claim_order_idx`;
    const restoreClaimOrder = async (): Promise<void> => {
      await pool().query(`DROP INDEX IF EXISTS ${CLAIM_ORDER}`);
      await pool().query(
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (created_at, id) WHERE status IN ('pending', 'dispatching')`,
      );
    };

    it('INVALID-индекс (сборка CONCURRENTLY прервана) — не «на месте», а invalid с подсказкой', async () => {
      await pool().query(`DROP INDEX ${CLAIM_ORDER}`);
      // Держатель снимка: CONCURRENTLY ждёт его во второй фазе и падает по lock_timeout,
      // оставляя индекс в каталоге с indisvalid = false — ровно как на живой базе.
      const holder = await openTransaction(database.url);
      const builder = await pool().connect();
      try {
        await holder.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ');
        await holder.query(`SELECT count(*) FROM ${TABLE}`);
        await builder.query("SET lock_timeout = '200ms'");
        const failure = await builder
          .query(
            `CREATE INDEX CONCURRENTLY ${CLAIM_ORDER} ON ${TABLE} (created_at, id) WHERE status IN ('pending', 'dispatching')`,
          )
          .then(
            () => null,
            (error: unknown) => (error as { code?: string }).code,
          );
        await closeTransaction(holder);
        const { rows } = await pool().query<{ valid: boolean }>(
          `SELECT indisvalid AS valid FROM pg_index WHERE indexrelid = '${CLAIM_ORDER}'::regclass`,
        );
        // Фикстура не выродилась: индекс есть, и он INVALID.
        expect({ failure, rows }).toEqual({ failure: '55P03', rows: [{ valid: false }] });

        const problems = await store.checkIndexes();

        expect(problems).toEqual([
          {
            name: CLAIM_ORDER,
            problem: 'invalid',
            detail: expect.stringContaining('DROP INDEX CONCURRENTLY'),
          },
        ]);
        await expect(store.missingIndexes()).resolves.toEqual([CLAIM_ORDER]);
      } finally {
        await builder.query('RESET lock_timeout');
        builder.release();
        await restoreClaimOrder();
      }
    });

    it('индекс с тем же именем и другим определением — definition: колонки, предикат', async () => {
      const variants = [
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (created_at)`,
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (created_at, id)`,
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (created_at, id) WHERE status IN ('pending')`,
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (id, created_at) WHERE status IN ('pending', 'dispatching')`,
        // Те же литералы, обратный смысл: сравнение множества литералов его не видело.
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (created_at, id) WHERE status NOT IN ('pending', 'dispatching')`,
        // Условие на другую колонку сужает индекс: захват им не воспользуется.
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (created_at, id) WHERE status IN ('pending', 'dispatching') AND attempts > 0`,
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (created_at, id) WHERE status IN ('pending', 'dispatching') OR attempts > 0`,
      ];
      const seen: string[][] = [];
      try {
        for (const ddl of variants) {
          await pool().query(`DROP INDEX ${CLAIM_ORDER}`);
          await pool().query(ddl);
          seen.push((await store.checkIndexes()).map((problem) => `${problem.name}:${problem.problem}`));
        }
      } finally {
        await restoreClaimOrder();
      }

      expect(seen).toEqual(variants.map(() => [`${CLAIM_ORDER}:definition`]));
      await expect(store.checkIndexes()).resolves.toEqual([]);
    });

    it('предикат той же СМЫСЛОВОЙ формы — принят: OR равенств, явное приведение, лишний повтор литерала', async () => {
      const variants = [
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (created_at, id) WHERE status = 'pending' OR status = 'dispatching'`,
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (created_at, id) WHERE status::text IN ('dispatching', 'pending')`,
        `CREATE INDEX ${CLAIM_ORDER} ON ${TABLE} (created_at, id) WHERE status IN ('pending', 'dispatching', 'pending')`,
      ];
      const seen: unknown[] = [];
      try {
        for (const ddl of variants) {
          await pool().query(`DROP INDEX ${CLAIM_ORDER}`);
          await pool().query(ddl);
          seen.push(await store.checkIndexes());
        }
      } finally {
        await restoreClaimOrder();
      }

      expect(seen).toEqual(variants.map(() => []));
    });

    it('индексы опций хранилища ожидаются всегда: порядок агрегата и справедливость без своих индексов — missing', async () => {
      const ordered = storeWith({ ordering: 'aggregate', fairness: 'aggregate-type' });

      const problems = await ordered.checkIndexes();

      expect(problems.map((problem) => [problem.name, problem.problem])).toEqual([
        [`${TABLE}_aggregate_order_idx`, 'missing'],
        [`${TABLE}_fairness_idx`, 'missing'],
      ]);
    });

    it('без схемы таблица ищется как её найдёт запрос — по search_path, а не current_schema()', async () => {
      // current_schema() — первая СУЩЕСТВУЮЩАЯ схема пути (пустая), а таблица — во второй.
      await pool().query('CREATE SCHEMA IF NOT EXISTS empty_first');
      const scoped = new Pool({
        connectionString: database.url,
        max: 1,
        options: '-c search_path=empty_first,public',
      });
      try {
        const { rows } = await scoped.query<{ schema: string }>('SELECT current_schema() AS schema');
        expect(rows).toEqual([{ schema: 'empty_first' }]);

        await expect(storeWith({}, drizzle(scoped)).missingIndexes()).resolves.toEqual([]);
      } finally {
        await scoped.end();
      }
    });

    it("НАСТОЯЩАЯ инструкция захвата пригодна для индекса порядка: без сортировки всего backlog'а", async () => {
      // Текст запроса берётся у самого хранилища: копия в тесте осталась бы зелёной,
      // если порядок захвата разойдётся с индексом.
      const spy = spyExecutor(database.db);
      await storeWith({}, spy.executor).claimBatch(200, NOW);
      // Первый захват хранилища сначала проверяет парсер времени — это отдельный запрос.
      const claims = spy.texts.flatMap((text, i) => (text.includes('candidates') ? [i] : []));
      expect(claims).toHaveLength(1);
      const claim = claims[0] as number;
      const client = await pool().connect();
      try {
        // Всё на ОДНОМ соединении: SET через пул ушёл бы на другое.
        await client.query('BEGIN');
        await client.query('SET LOCAL enable_seqscan = off');
        await client.query('SET LOCAL enable_bitmapscan = off');
        await client.query('SET LOCAL enable_sort = off');
        const plan = await client.query<Record<string, string>>(
          `EXPLAIN ${spy.texts[claim]}`,
          spy.params[claim],
        );
        const text = plan.rows.map((row) => row['QUERY PLAN']).join('\n');
        // На пустой таблице планировщик вправе выбрать что угодно: запреты оставляют
        // ему только индексный порядок, и он обязан быть выразим.
        expect(text).toContain(`${TABLE}_claim_order_idx`);
        expect(text).not.toMatch(/\bSort\b/);
      } finally {
        await client.query('ROLLBACK');
        client.release();
      }
    });
  });

  describe('backlogStats', () => {
    it('считает PENDING/DEAD числами; «ждёт с» — у старейшего PENDING, старые строки других статусов не учитываются', async () => {
      await put(
        {
          label: 'dispatching-oldest',
          status: OUTBOX_STATUS.dispatching,
          claimedAt: at(-1_000),
          createdAt: at(-10_000),
        },
        { label: 'dead-old', status: OUTBOX_STATUS.dead, createdAt: at(-9_000) },
        {
          label: 'published',
          status: OUTBOX_STATUS.published,
          publishedAt: at(-1_000),
          createdAt: at(-8_000),
        },
        { label: 'pending-new', status: OUTBOX_STATUS.pending, createdAt: at(-2_000) },
        { label: 'pending-old', status: OUTBOX_STATUS.pending, createdAt: at(-4_000) },
        { label: 'dead-new', status: OUTBOX_STATUS.dead, createdAt: at(-1_000) },
      );

      const stats = await store.backlogStats();

      expect(typeof stats.pending).toBe('number');
      expect(stats).toEqual({
        pending: 2,
        dead: 2,
        dispatching: 1,
        oldestPendingAt: at(-4_000),
        oldestPendingAtByGroup: {},
        pendingByGroup: {},
      });
    });

    it('пустой backlog: нули и null', async () => {
      await put({ label: 'dead', status: OUTBOX_STATUS.dead, createdAt: at(-1_000) });
      await expect(store.backlogStats()).resolves.toEqual({
        pending: 0,
        dead: 1,
        dispatching: 0,
        oldestPendingAt: null,
        oldestPendingAtByGroup: {},
        pendingByGroup: {},
      });
      await pool().query(`TRUNCATE ${TABLE}`);
      await expect(store.backlogStats({ g: [DEFAULT_TYPE] })).resolves.toEqual({
        pending: 0,
        dead: 0,
        dispatching: 0,
        oldestPendingAt: null,
        oldestPendingAtByGroup: { g: null },
        pendingByGroup: { g: 0 },
      });
    });

    it('«ждёт с»: ни разу не отправленное — с next_attempt_at (окно ждёт намеренно); отложенное и неудавшееся — с created_at', async () => {
      const separately = async (row: Seed): Promise<Date | null> => {
        await pool().query(`TRUNCATE ${TABLE}`);
        await put(row);
        return (await store.backlogStats()).oldestPendingAt;
      };

      const waiting = {
        window: await separately({
          label: 'w',
          status: OUTBOX_STATUS.pending,
          nextAttemptAt: at(60_000),
          createdAt: at(-5_000),
        }),
        deferred: await separately({
          label: 'd',
          status: OUTBOX_STATUS.pending,
          lastError: 'busy',
          nextAttemptAt: at(60_000),
          createdAt: at(-5_000),
        }),
        failed: await separately({
          label: 'f',
          status: OUTBOX_STATUS.pending,
          attempts: 1,
          nextAttemptAt: at(60_000),
          createdAt: at(-5_000),
        }),
      };

      expect(waiting).toEqual({ window: at(60_000), deferred: at(-5_000), failed: at(-5_000) });
    });

    it('группы типов: свой «ждёт с» у каждой; группа без PENDING — null; пустая группа — отказ', async () => {
      await put(
        { label: 'a-old', status: OUTBOX_STATUS.pending, eventType: 'a', createdAt: at(-9_000) },
        { label: 'a-dead', status: OUTBOX_STATUS.dead, eventType: 'b', createdAt: at(-20_000) },
        { label: 'b', status: OUTBOX_STATUS.pending, eventType: 'b', createdAt: at(-3_000) },
        { label: 'c', status: OUTBOX_STATUS.pending, eventType: 'c', createdAt: at(-1_000) },
      );

      const stats = await store.backlogStats({ first: ['a'], second: ['b', 'c'], none: ['z'] });

      expect(stats).toEqual({
        pending: 3,
        dead: 1,
        dispatching: 0,
        oldestPendingAt: at(-9_000),
        oldestPendingAtByGroup: { first: at(-9_000), second: at(-3_000), none: null },
        pendingByGroup: { first: 1, second: 2, none: 0 },
      });
      await expect(store.backlogStats({ empty: [] })).rejects.toBeInstanceOf(OutboxConfigError);
    });

    it('created_at = -infinity у отправлявшегося: Date (Invalid), а не число', async () => {
      await pool().query(
        `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, attempts, next_attempt_at, created_at)
         VALUES ('agg', 'inf', $1, '{}', 'pending', 1, $2, '-infinity')`,
        [DEFAULT_TYPE, at(-1_000)],
      );

      const { oldestPendingAt } = await store.backlogStats();

      expect({
        type: oldestPendingAt instanceof Date ? 'Date' : typeof oldestPendingAt,
        time: oldestPendingAt?.getTime(),
      }).toEqual({ type: 'Date', time: Number.NaN });
    });

    it('created_at = -infinity и попытки исчерпаны — DEAD: возраст не определить, решают попытки', async () => {
      await pool().query(
        `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, attempts, max_attempts, next_attempt_at, created_at)
         VALUES ('agg', 'inf-dead', $1, '{}', 'pending', 2, 3, $2, '-infinity')`,
        [DEFAULT_TYPE, at(-1_000)],
      );
      const [claimed] = await store.claimBatch(10, NOW);
      expect(claimed?.createdAt.getTime()).toBeNaN();
      await expect(store.markFailed(claimed as OutboxMessage, 'отказ', NOW)).resolves.toBe(
        OUTBOX_FAIL_OUTCOME.dead,
      );
    });

    /**
     * Зовут его раз в опрос на каждой реплике: без WHERE по статусу запрос
     * читал бы весь хвост доставленных за ретеншн. Число строк, выданных
     * сканом, — из плана выполнения того же запроса с теми же параметрами.
     */
    it('не читает хвост доставленных: строк из скана столько же при 0 и при 300 PUBLISHED', async () => {
      // Сумма по ВСЕМ запросам сбора (статусы захвата и DEAD — отдельно).
      const scanned = async (): Promise<number> => {
        const captured: SQL[] = [];
        const capturing: OutboxExecutor = {
          execute: async (query) => {
            captured.push(query as SQL);
            return await database.db.execute(query as SQL);
          },
        };
        await storeWith({}, capturing).backlogStats();
        await pool().query(`ANALYZE ${TABLE}`);
        let total = 0;
        for (const query of captured) {
          const compiled = new PgDialect().sqlToQuery(query);
          const { rows } = await pool().query<{
            'QUERY PLAN': Array<{ Plan: { Plans?: Array<{ 'Actual Rows': number }> } }>;
          }>(`EXPLAIN (ANALYZE, FORMAT JSON) ${compiled.sql}`, compiled.params);
          total += rows[0]?.['QUERY PLAN'][0]?.Plan.Plans?.[0]?.['Actual Rows'] ?? Number.NaN;
        }
        return captured.length === 0 ? -1 : total;
      };
      await put(
        { label: 'p', status: OUTBOX_STATUS.pending, createdAt: at(-2_000) },
        { label: 'd', status: OUTBOX_STATUS.dead, createdAt: at(-1_000) },
      );
      const without = await scanned();
      await pool().query(
        `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, next_attempt_at, published_at, created_at)
         SELECT 'agg', 'pub-' || g, $1, '{}', 'published', $2, $2, $2 FROM generate_series(1, 300) AS g`,
        [DEFAULT_TYPE, at(-60_000)],
      );

      expect({ without, with: await scanned() }).toEqual({ without: 2, with: 2 });
    });
  });

  describe('prune', () => {
    const CUTOFF = at(-1_000);

    it('удаляет батчами PUBLISHED и REJECTED строго раньше cutoff; DEAD и прочие остаются', async () => {
      const done = (
        label: string,
        publishedAt: Date,
        status: Seed['status'] = OUTBOX_STATUS.published,
      ): Seed => ({
        label,
        status,
        publishedAt,
        createdAt: at(-9_000),
      });
      await put(
        done('p1', at(-5_000)),
        done('p2', at(-4_000)),
        done('r1', at(-3_000), OUTBOX_STATUS.rejected),
        done('p-boundary', CUTOFF),
        done('p-fresh', NOW),
        done('dead-old', at(-5_000), OUTBOX_STATUS.dead),
        { label: 'pending', status: OUTBOX_STATUS.pending, createdAt: at(-9_000) },
      );

      const deleted = [
        await store.prune(CUTOFF, 2),
        await store.prune(CUTOFF, 2),
        await store.prune(CUTOFF, 2),
      ];

      expect(deleted).toEqual([2, 1, 0]);
      expect([...(await read()).keys()].sort()).toEqual(['dead-old', 'p-boundary', 'p-fresh', 'pending']);
    });

    it('без limit удаляет за раз ровно pruneBatchSize строк', async () => {
      const small = storeWith({ pruneBatchSize: 3 });
      await pool().query(
        `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, next_attempt_at, published_at, created_at)
         SELECT 'agg', 'pub-' || g, $1, '{}', 'published', $2, $2, $2 FROM generate_series(1, 4) AS g`,
        [DEFAULT_TYPE, at(-60_000)],
      );

      const deleted = await small.prune(CUTOFF);

      expect({ deleted, left: (await read()).size }).toEqual({ deleted: 3, left: 1 });
    });
  });

  describe('отказы и пределы', () => {
    it('исполнитель без числа строк (rowCount null): методы с итогом «сколько» отказывают, а не отвечают 0', async () => {
      await put(
        {
          label: 'd',
          status: OUTBOX_STATUS.dispatching,
          claimedAt: at(-500),
          claimedBy: 'r',
          createdAt: at(-9_000),
        },
        { label: 'dead', status: OUTBOX_STATUS.dead, createdAt: at(-9_000) },
        { label: 'pub', status: OUTBOX_STATUS.published, publishedAt: at(-5_000), createdAt: at(-9_000) },
      );
      const event = messageOf(rowOf(await read(), 'd'));
      const blindOf = <T extends OutboxExecutor>(inner: T): T =>
        ({
          ...inner,
          execute: async (query: Parameters<OutboxExecutor['execute']>[0]) => ({
            ...(await inner.execute(query)),
            rowCount: null,
          }),
          ...('rollback' in inner
            ? { rollback: () => (inner as unknown as OutboxTransaction).rollback() }
            : {}),
        }) as T;
      const blind = storeWith({ rejected: true }, blindOf(database.db as unknown as OutboxExecutor));
      const calls: Array<[string, () => Promise<unknown>]> = [
        ['markPublished', () => blind.markPublished([event], NOW)],
        ['markRejected', () => blind.markRejected([{ message: event, reason: 'r' }], NOW)],
        ['prune', () => blind.prune(NOW, 10)],
        ['requeueDead', () => blind.requeueDead({ all: true }, NOW, 10)],
        ['deleteDead', () => blind.deleteDead({ all: true }, 10)],
        [
          'enqueue с id',
          () =>
            database.db.transaction((tx) =>
              blind.enqueue(blindOf(tx as unknown as OutboxTransaction), [
                { ...newMessage('with-id'), id: '6f1c8a2e-3b4d-4c5e-8f90-a1b2c3d4e5f6' },
              ]),
            ),
        ],
      ];

      const outcomes: Record<string, string> = {};
      for (const [method, call] of calls) {
        const error = await call().then(
          (value) => `ответил ${JSON.stringify(value)}`,
          (failure: unknown) => failure,
        );
        outcomes[method] =
          error instanceof OutboxDatabaseError && error.message.includes('rowCount')
            ? 'отказ rowCount'
            : String(error);
      }

      expect(outcomes).toEqual(Object.fromEntries(calls.map(([method]) => [method, 'отказ rowCount'])));
    });

    it('отказ базы: каждый метод бросает OutboxDatabaseError с причиной Postgres, операцией и SQLSTATE', async () => {
      await put({
        label: 'e',
        status: OUTBOX_STATUS.dispatching,
        claimedAt: at(-500),
        claimedBy: 'replica',
        createdAt: at(-9_000),
      });
      const event = messageOf(rowOf(await read(), 'e'));
      const rejecting = storeWith({ rejected: true });
      const calls: Array<[string, () => Promise<unknown>]> = [
        ['claimBatch', () => store.claimBatch(10, NOW)],
        ['backlogStats', () => store.backlogStats()],
        ['prune', () => store.prune(NOW, 10)],
        ['markPublished', () => store.markPublished([event], NOW)],
        ['markDeferred', () => store.markDeferred(event, 'reason', NOW)],
        ['markFailed', () => store.markFailed(event, 'reason', NOW)],
        ['markRejected', () => rejecting.markRejected([{ message: event, reason: 'r' }], NOW)],
        ['enqueue', () => database.db.transaction((tx) => store.enqueue(tx, [newMessage('x')], NOW))],
      ];

      const outcomes: Record<string, unknown> = {};
      await pool().query(`ALTER TABLE ${TABLE} RENAME TO ${TABLE}_away`);
      try {
        for (const [method, call] of calls) {
          const error = await call().then(
            () => 'не бросил',
            (failure: unknown) => failure,
          );
          outcomes[method] =
            error instanceof OutboxDatabaseError
              ? { message: error.message, operation: error.operation, code: error.code }
              : error;
        }
      } finally {
        await pool().query(`ALTER TABLE ${TABLE}_away RENAME TO ${TABLE}`);
      }

      expect(outcomes).toEqual(
        Object.fromEntries(
          calls.map(([method]) => [
            method,
            { message: `relation "${TABLE}" does not exist`, operation: method, code: '42P01' },
          ]),
        ),
      );
    });

    /**
     * Предел, который не смогли определить, обязан быть отказом: drizzle при
     * отрицательном или NaN LIMIT не пишет вовсе, и «без предела» захватило бы
     * или удалило всю таблицу.
     */
    it('limit: NaN, отрицательный, дробный, строка, null, Infinity — отказ без изменений', async () => {
      const labels = ['d1', 'd2', 'p1', 'p2'];
      const reseed = async (): Promise<Map<string, Row>> => {
        await pool().query(`TRUNCATE ${TABLE}`);
        await put(
          { label: 'd1', status: OUTBOX_STATUS.pending, createdAt: at(-5_000) },
          { label: 'd2', status: OUTBOX_STATUS.pending, createdAt: at(-4_000) },
          { label: 'p1', status: OUTBOX_STATUS.published, publishedAt: at(-5_000), createdAt: at(-9_000) },
          { label: 'p2', status: OUTBOX_STATUS.published, publishedAt: at(-5_000), createdAt: at(-9_000) },
        );
        return await read();
      };
      const changedSince = async (before: Map<string, Row>): Promise<number> => {
        const after = await read();
        return labels.filter((label) => !isDeepStrictEqual(after.get(label), before.get(label))).length;
      };
      const cases: Array<[string, unknown]> = [
        ['NaN', Number.NaN],
        ['-1', -1],
        ['1.5', 1.5],
        ["'2'", '2'],
        ['Infinity', Number.POSITIVE_INFINITY],
        ['null', null],
        ['1', 1],
      ];

      const outcomes: Record<string, string> = {};
      for (const [label, limit] of cases) {
        let before = await reseed();
        const claimed = await store.claimBatch(limit as number, NOW).then(
          (batch) => `забрал ${batch.length}`,
          (error: unknown) => (error as Error).name,
        );
        outcomes[`claimBatch(${label})`] = `${claimed}, изменено ${await changedSince(before)}`;
        before = await reseed();
        const pruned = await store.prune(NOW, limit as number).then(
          (deleted) => `удалил ${deleted}`,
          (error: unknown) => (error as Error).name,
        );
        outcomes[`prune(${label})`] = `${pruned}, изменено ${await changedSince(before)}`;
      }

      expect(outcomes).toEqual({
        'claimBatch(NaN)': 'RangeError, изменено 0',
        'prune(NaN)': 'RangeError, изменено 0',
        'claimBatch(-1)': 'RangeError, изменено 0',
        'prune(-1)': 'RangeError, изменено 0',
        'claimBatch(1.5)': 'RangeError, изменено 0',
        'prune(1.5)': 'RangeError, изменено 0',
        "claimBatch('2')": 'RangeError, изменено 0',
        "prune('2')": 'RangeError, изменено 0',
        'claimBatch(Infinity)': 'RangeError, изменено 0',
        'prune(Infinity)': 'RangeError, изменено 0',
        'claimBatch(null)': 'RangeError, изменено 0',
        'prune(null)': 'RangeError, изменено 0',
        'claimBatch(1)': 'забрал 1, изменено 1',
        'prune(1)': 'удалил 1, изменено 1',
      });
    });

    /**
     * Прод зовёт без `now`/`limit`. Мутация «все умолчания now = new Date(0),
     * limit = 1» иначе осталась бы зелёной. Умолчания — окном [до, после].
     */
    it('аргументы по умолчанию: limit = batchSize, now = текущее время', async () => {
      const total = OUTBOX_DEFAULTS.batchSize + 1;
      const within = (value: Date | null, lo: number, hi: number): boolean =>
        value instanceof Date && value.getTime() >= lo && value.getTime() <= hi;
      const t0 = Date.now();
      await pool().query(
        `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, next_attempt_at, created_at)
         SELECT 'agg', 'due-' || lpad(g::text, 4, '0'), $1, '{}', 'pending', $2, $3::timestamp + g * interval '1 millisecond'
           FROM generate_series(1, $4::int) AS g`,
        [DEFAULT_TYPE, new Date(t0 - 5_000), new Date(t0 - 100_000), total],
      );

      const batch = await store.claimBatch();
      const t1 = Date.now();

      expect(batch.length).toBe(OUTBOX_DEFAULTS.batchSize);
      expect(batch.every((event) => within(event.claimedAt, t0, t1))).toBe(true);
      const [published, deferred, failed] = batch;
      if (!published || !deferred || !failed) {
        throw new Error('claimBatch() вернул меньше трёх событий');
      }
      const t2 = Date.now();
      await store.markPublished([published]);
      await store.markDeferred(deferred, 'backpressure');
      await store.markFailed(failed, 'boom');
      const t3 = Date.now();
      const rows = await read();
      expect(within(rowOf(rows, published.aggregateId).published_at, t2, t3)).toBe(true);
      const delay = OUTBOX_DEFAULTS.backpressureDelayMs + JITTER;
      expect(within(rowOf(rows, deferred.aggregateId).next_attempt_at, t2 + delay, t3 + delay)).toBe(true);
      const backoff = OUTBOX_DEFAULTS.backoffBaseMs + JITTER;
      expect(within(rowOf(rows, failed.aggregateId).next_attempt_at, t2 + backoff, t3 + backoff)).toBe(true);

      const t4 = Date.now();
      await database.db.transaction((tx) => store.enqueue(tx, [newMessage('enq')]));
      const t5 = Date.now();
      const enq = rowOf(await read(), 'enq');
      expect(within(enq.next_attempt_at, t4, t5) && within(enq.created_at, t4, t5)).toBe(true);
    });

    it('таблица в своей схеме: опция schema адресует её, а не search_path', async () => {
      await pool().query('CREATE SCHEMA IF NOT EXISTS other_schema');
      await pool().query(`CREATE TABLE other_schema.${TABLE} (LIKE public.${TABLE} INCLUDING ALL)`);
      const scoped = storeWith({ schema: 'other_schema' });

      await database.db.transaction((tx) => scoped.enqueue(tx, [newMessage('scoped')], NOW));

      const { rows } = await pool().query<{ n: number }>(
        `SELECT count(*)::int AS n FROM other_schema.${TABLE}`,
      );
      expect({ scoped: rows[0]?.n, public: (await read()).size }).toEqual({ scoped: 1, public: 0 });
      expect((await scoped.claimBatch(10, NOW)).map((event) => event.aggregateId)).toEqual(['scoped']);
    });
  });
});
