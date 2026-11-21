import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import {
  createOutboxTable,
  createTestDatabase,
  describeDb,
  spyExecutor,
  type TestDatabase,
} from '../testing/outbox-test-database';
import { OutboxStore } from './outbox-store';

const TABLE = 'ob_backlog_dead';
const DEAD_ROWS = 50_000;

/**
 * DEAD копятся до разбора, а сбор backlog'а идёт на каждом периоде скрейпа.
 * Подсчёт DEAD в общем запросе со статусами захвата читал кучу целиком
 * (Seq Scan 50 010 строк, ~2000 буферов на 50 тыс. DEAD, растёт с DEAD).
 * Отдельный индексный подсчёт читает только индекс.
 */
describeDb('backlogStats: цена сбора при тысячах DEAD', () => {
  let database: TestDatabase;

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE);
    await database.pool.query(
      `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, attempts, max_attempts,
                             next_attempt_at, created_at, last_error)
       SELECT 'agg', 'd' || g, 'test.dead', '{"padding":"${'x'.repeat(200)}"}', $1, 10, 10,
              now(), now() - interval '1 day', 'отказ получателя'
         FROM generate_series(1, ${DEAD_ROWS}) AS g`,
      [OUTBOX_STATUS.dead],
    );
    await database.pool.query(
      `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, attempts, max_attempts,
                             next_attempt_at, created_at)
       SELECT 'agg', 'p' || g, 'test.pending', '{}', $1, 0, 10, now(), now() FROM generate_series(1, 10) AS g`,
      [OUTBOX_STATUS.pending],
    );
    await database.pool.query(`VACUUM ANALYZE ${TABLE}`);
  });

  afterAll(async () => {
    await database?.drop();
  });

  it('итог верен, а буферов на ВСЕ запросы сбора — в десятки раз меньше, чем страниц кучи', async () => {
    const spy = spyExecutor(database.db);
    const store = new OutboxStore(spy.executor, { table: TABLE });

    const stats = await store.backlogStats({ g: ['test.pending'] });
    let buffers = 0;
    for (const [i, text] of spy.texts.entries()) {
      const { rows } = await database.pool.query<{ 'QUERY PLAN': Array<{ Plan: Record<string, number> }> }>(
        `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${text}`,
        spy.params[i],
      );
      const plan = rows[0]?.['QUERY PLAN'][0]?.Plan ?? {};
      buffers += (plan['Shared Hit Blocks'] ?? 0) + (plan['Shared Read Blocks'] ?? 0);
    }
    const { rows: heap } = await database.pool.query<{ pages: number }>(
      'SELECT relpages AS pages FROM pg_class WHERE relname = $1',
      [TABLE],
    );

    expect({ pending: stats.pending, dead: stats.dead, groupPending: stats.pendingByGroup }).toEqual({
      pending: 10,
      dead: DEAD_ROWS,
      groupPending: { g: 10 },
    });
    // Контроль фикстуры: куча действительно большая.
    expect(heap[0]?.pages).toBeGreaterThan(1_500);
    // Замер (Postgres 17): 44 буфера на оба запроса после правки; до неё —
    // больше, чем страниц кучи (Seq Scan по 2273 страницам).
    expect({ buffers, cheap: buffers < 200 }).toEqual({ buffers: expect.any(Number), cheap: true });
  });
});
