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

/** Объединение списков без дублей: первыми — уже собранные. */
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
 * Слияние событий одного ключа при записи (опция `coalescing`): окно в базе,
 * advisory-блокировка ключа на транзакцию, guard по числу изменённых строк.
 */
describeDb('OutboxStore: слияние событий одного ключа', () => {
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

  it('события одного ключа в РАЗНЫХ транзакциях → одна строка со всеми данными; срок — quietMs после последнего слияния', async () => {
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

  it('несколько событий ключа в ОДНОМ вызове → одна строка и одна блокировка', async () => {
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

  it('срок не дальше maxDelayMs от создания окна и никогда не назад', async () => {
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

  it('окно, в которое нельзя сливать, — созревшее, отправлявшееся, отложенное, захваченное — не трогается: открывается новое', async () => {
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

  it('окно на повторе и свежее окно того же ключа: новое событие вливается в свежее', async () => {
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

  it('разные ключи и типы без правила не сливаются; тип без правила — без окна (срок — сейчас)', async () => {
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

  it('claimBatch не выдаёт событие до конца окна, после — одно со всеми данными', async () => {
    await enqueue([message('k', ['a'])], NOW);
    await enqueue([message('k', ['b'])], at(1_000));

    const early = await store.claimBatch(10, at(QUIET_MS));
    const due = await store.claimBatch(10, at(1_000 + QUIET_MS));

    expect({ early: early.length, due: due.map((event) => event.payload) }).toEqual({
      early: 0,
      due: [{ links: ['a', 'b'] }],
    });
  });

  it('guard по числу изменённых строк: окно увели между SELECT и UPDATE → новое окно, увезённое не тронуто', async () => {
    await put(window('k'));
    const before = rowOf(await read(), 'k');

    await database.db.transaction(async (tx) => {
      const spied = spyExecutor(tx, async (text) => {
        if (text.trimStart().startsWith('SELECT') && text.includes('last_error IS NULL')) {
          // «Релей» другой сессии забрал окно, пока наша транзакция между SELECT и UPDATE.
          await pool().query(
            `UPDATE ${TABLE} SET status = 'dispatching', claimed_at = $1, claimed_by = 'relay' WHERE id = $2`,
            [NOW, before.id],
          );
        }
      });
      await storeOn(spied.executor).enqueue(spied.executor, [message('k', ['n'])], NOW);
      // Guard действительно сработал: UPDATE слияния был, но строку не нашёл.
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

  it('блокировка ключа — настоящая advisory-блокировка транзакции: держится до COMMIT и снимается с ним', async () => {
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
   * Переход с собственной реализации: ключ блокировки обязан совпасть с прежним
   * (`тип|агрегат`), иначе на время выкатки старые и новые поды берут разные
   * блокировки одного ключа и открывают два окна.
   */
  it('keySeparator: блокировка берётся по ключу с заданным разделителем, а не по умолчанию', async () => {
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

  it('ПАРАЛЛЕЛЬНЫЕ транзакции одного ключа: вторая ждёт первую и вливается в её окно; разные ключи не ждут', async () => {
    const holder = await openTransaction(database.url);
    try {
      // Первая транзакция держит блокировку ключа k (как держала бы enqueue до COMMIT).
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

  it('слияние N ключей — константа раундтрипов: окна ищутся пачками по insertBatchSize ключей, слияния — одним UPDATE', async () => {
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
    // Поиск окон — пачками ключей: в каждом запросе не больше insertBatchSize пар.
    const windowKeys = texts.flatMap((text, i) =>
      text.includes('last_error IS NULL') && text.trimStart().startsWith('SELECT')
        ? [((params[i] ?? []).find((param) => Array.isArray(param)) as unknown[] | undefined)?.length ?? -1]
        : [],
    );
    expect(windowKeys).toEqual([2, 2, 1]);

    const kinds = texts.map((text) => text.trimStart().split(/\s/)[0]);
    expect(result).toEqual({ inserted: 0, merged: 5, duplicates: 0 });
    // Блокировки — 1, поиск окон — ⌈5 / 2⌉ = 3, слияние — 1 UPDATE, вставок нет.
    expect(kinds).toEqual(['SELECT', 'SELECT', 'SELECT', 'SELECT', 'UPDATE']);
    expect(texts.filter((text) => text.includes('pg_advisory_xact_lock'))).toHaveLength(1);
    expect(rowOf(await read(), 'k3').payload).toEqual({ links: ['old', 'n'] });
  });

  it('блокировки — ОДНИМ запросом, по возрастанию id блокировки: встречные транзакции не сцепятся', async () => {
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

    // Порядок — по числу id блокировки, а не по строке ключа: у этих ключей они не совпадают.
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

  it('свой keySeparator внутри полей: ключи (a, «b:c») и («a:b», c) — два окна, событие не теряется', async () => {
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

  it('maxAttempts окна — наибольший в группе: в одном вызове и при слиянии в открытое окно', async () => {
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

  it('слитый payload больше потолка — RangeError ДО первого запроса, обычное событие того же вызова не записано', async () => {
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

  it('слияние, которое бросает, — отказ ДО первого запроса', async () => {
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
                throw new Error('merge отказал');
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
      message: 'merge отказал',
      texts: [],
    });
  });

  it('слияние с ОТКРЫТЫМ окном дало payload больше потолка — отказ до любой записи вызова (ни INSERT, ни UPDATE)', async () => {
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
      // Контроль фикстуры: до отказа дошли блокировка и поиск окна.
      reads: texts.length,
    }).toEqual({ name: 'RangeError', writes: 0, reads: 2 });
  });
});
