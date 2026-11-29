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
 * DEAD pile up until triage, while backlog collection runs on every scrape period.
 * Counting DEAD in the shared query with the claim statuses read the heap entirely
 * (Seq Scan of 50,010 rows, ~2000 buffers for 50 thousand DEAD, growing with DEAD).
 * A separate index count reads only the index.
 */
describeDb('backlogStats: collection cost with thousands of DEAD', () => {
  let database: TestDatabase;

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE);
    await database.pool.query(
      `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, attempts, max_attempts,
                             next_attempt_at, created_at, last_error)
       SELECT 'agg', 'd' || g, 'test.dead', '{"padding":"${'x'.repeat(200)}"}', $1, 10, 10,
              now(), now() - interval '1 day', 'receiver failure'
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

  it('the result is correct, and the buffers for ALL collection queries are tens of times fewer than the heap pages', async () => {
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
    // Fixture control: the heap really is large.
    expect(heap[0]?.pages).toBeGreaterThan(1_500);
    // Measured (Postgres 17): 44 buffers for both queries after the fix; before it,
    // more than the heap pages (a Seq Scan over 2273 pages).
    expect({ buffers, cheap: buffers < 200 }).toEqual({ buffers: expect.any(Number), cheap: true });
  });
});
