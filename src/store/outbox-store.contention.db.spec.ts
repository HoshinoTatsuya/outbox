import type { Client } from 'pg';

import { pgExecutor } from '../adapters/pg/pg-executor';
import { OUTBOX_FAIRNESS } from '../constants/outbox-fairness.constant';
import { OUTBOX_ORDERING } from '../constants/outbox-ordering.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OutboxInbox } from '../inbox/outbox-inbox';
import {
  closeTransaction,
  createOutboxTable,
  createTestDatabase,
  describeDb,
  openTransaction,
  pause,
  spyExecutor,
  type TestDatabase,
} from '../testing/outbox-test-database';
import type { OutboxOptions } from '../types/outbox-options.type';
import { OutboxStore } from './outbox-store';

const TABLE = 'ob_contention';
const INBOX = 'ob_contention_inbox';
const NOW = new Date('2026-11-01T12:00:00.000Z');
const at = (offsetMs: number): Date => new Date(NOW.getTime() + offsetMs);
/** Сколько ждём операцию второй реплики, прежде чем назвать её заблокированной. */
const BLOCKED_AFTER_MS = 3_000;

/**
 * Несколько реплик одновременно: операция второй реплики идёт, пока первая
 * держит свои строки в незакрытой транзакции (так выглядит её инструкция в
 * полёте). Вторая обязана ни ждать первую, ни остаться без работы, когда
 * свободной работы достаточно.
 */
describeDb('OutboxStore: одновременные реплики', () => {
  let database: TestDatabase;
  let holder: Client | null = null;

  const pool = () => database.pool;
  const storeOf = (options: Partial<OutboxOptions> = {}) =>
    new OutboxStore(database.db, { table: TABLE, ...options }, { random: () => 0.5 });
  /** Хранилище первой реплики: её инструкции идут в незакрытой транзакции `holder`. */
  const holderStore = async (options: Partial<OutboxOptions> = {}): Promise<OutboxStore> => {
    holder = await openTransaction(database.url);
    return new OutboxStore(pgExecutor(holder), { table: TABLE, ...options }, { random: () => 0.5 });
  };
  /** Готовые события: у каждого типа свои, тип «a» старше «b» — строгий порядок отдал бы всю пачку ему. */
  const ready = async (kinds: readonly string[], perKind: number): Promise<void> => {
    await pool().query(
      `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, next_attempt_at, created_at)
       SELECT k.kind, k.kind || '-' || g, 'test.changed', '{}', 'pending', $1,
              $2::timestamp + ascii(k.kind) * interval '1 s' + g * interval '1 ms'
         FROM unnest($3::text[]) AS k(kind), generate_series(1, $4) AS g`,
      [at(-1), at(-100_000), kinds, perKind],
    );
  };
  const outcomeWithin = async <T>(work: Promise<T>): Promise<{ value: T } | 'blocked'> =>
    await Promise.race([
      work.then((value) => ({ value })),
      pause(BLOCKED_AFTER_MS).then(() => 'blocked' as const),
    ]);

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE, {
      indexNames: { aggregateOrder: `${TABLE}_aggregate_order_idx`, fairness: `${TABLE}_fairness_idx` },
    });
    await database.pool.query(
      `CREATE TABLE ${INBOX} (consumer varchar(128) NOT NULL, message_id varchar(128) NOT NULL,
         processed_at timestamptz NOT NULL, PRIMARY KEY (consumer, message_id))`,
    );
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await pool().query(`TRUNCATE ${TABLE}, ${INBOX}`);
  });

  afterEach(async () => {
    if (holder !== null) {
      await closeTransaction(holder);
      holder = null;
    }
  });

  describe('захват во время чужого захвата', () => {
    it.each([
      ['строгий порядок', {}, ['a', 'b', 'c']],
      ['справедливость, три типа', { fairness: OUTBOX_FAIRNESS.aggregateType }, ['a', 'b', 'c']],
      ['справедливость, один тип', { fairness: OUTBOX_FAIRNESS.aggregateType }, ['a']],
      [
        'справедливость и порядок агрегата',
        { fairness: OUTBOX_FAIRNESS.aggregateType, ordering: OUTBOX_ORDERING.aggregate },
        ['a', 'b'],
      ],
    ] as const)(
      '%s: вторая реплика получает полную пачку из свободных строк',
      async (_name, options, kinds) => {
        await ready(kinds, 40);
        const first = await (await holderStore(options)).claimBatch(20, NOW);

        const second = await storeOf(options).claimBatch(20, NOW);

        const firstIds = new Set(first.map((event) => event.id));
        expect({
          first: first.length,
          second: second.length,
          overlap: second.filter((event) => firstIds.has(event.id)).length,
        }).toEqual({ first: 20, second: 20, overlap: 0 });
      },
    );

    it('справедливость под конкуренцией: вторая пачка — по-прежнему из всех типов', async () => {
      await ready(['a', 'b', 'c'], 40);
      await (await holderStore({ fairness: OUTBOX_FAIRNESS.aggregateType })).claimBatch(21, NOW);

      const second = await storeOf({ fairness: OUTBOX_FAIRNESS.aggregateType }).claimBatch(21, NOW);

      const kinds = second.reduce<Record<string, number>>((acc, event) => {
        acc[event.aggregateType] = (acc[event.aggregateType] ?? 0) + 1;
        return acc;
      }, {});
      expect(kinds).toEqual({ a: 7, b: 7, c: 7 });
    });
  });

  it('прунинг во время чужого прунинга: вторая реплика не ждёт строк первой и удаляет другие', async () => {
    await pool().query(
      `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, next_attempt_at, published_at, created_at)
       SELECT 'agg', 'pub-' || g, 'test.changed', '{}', 'published', $1, $1, $1 FROM generate_series(1, 10) AS g`,
      [at(-60_000)],
    );
    const firstDeleted = await (await holderStore()).prune(at(-1_000), 5);

    const second = await outcomeWithin(storeOf().prune(at(-1_000), 5));

    expect({ firstDeleted, second }).toEqual({ firstDeleted: 5, second: { value: 5 } });
  });

  it('прунинг inbox во время чужого: вторая реплика не ждёт строк первой и удаляет другие', async () => {
    await pool().query(`INSERT INTO ${INBOX} SELECT 'c', 'm-' || g, $1 FROM generate_series(1, 10) AS g`, [
      at(-60_000),
    ]);
    holder = await openTransaction(database.url);
    const firstDeleted = await new OutboxInbox(pgExecutor(holder), { table: INBOX }).prune(at(-1_000), 5);

    const second = await outcomeWithin(new OutboxInbox(database.db, { table: INBOX }).prune(at(-1_000), 5));

    expect({ firstDeleted, second }).toEqual({ firstDeleted: 5, second: { value: 5 } });
  });

  it('фикстура не выродилась: первая реплика действительно держит свои строки', async () => {
    await ready(['a'], 5);
    await (await holderStore()).claimBatch(5, NOW);

    const locked = await outcomeWithin(
      pool().query(`UPDATE ${TABLE} SET attempts = attempts WHERE status = '${OUTBOX_STATUS.pending}'`),
    );

    expect(locked).toBe('blocked');
  });

  it('шпион исполнителя принимает и строковый запрос — как pgExecutor и drizzle', async () => {
    const spy = spyExecutor(pgExecutor(database.pool));

    const result = await spy.executor.execute('SELECT 1 AS one');

    expect({ rows: result.rows, texts: spy.texts, params: spy.params }).toEqual({
      rows: [{ one: 1 }],
      texts: ['SELECT 1 AS one'],
      params: [[]],
    });
  });
});
