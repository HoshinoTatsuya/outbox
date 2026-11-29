import { Pool } from 'pg';

import { OUTBOX_STATUS } from '../../constants/outbox-status.constant';
import { OUTBOX_TIMESTAMP } from '../../constants/outbox-timestamp.constant';
import { OutboxStore } from '../../store/outbox-store';
import {
  createOutboxTable,
  createTestDatabase,
  describeDb,
  rejectionOf,
  type TestDatabase,
} from '../../testing/outbox-test-database';
import { OutboxPgRollbackError } from './outbox-pg-rollback.error';
import { pgExecutor } from './pg-executor';
import { withPgTransaction } from './with-pg-transaction';

const NOW = new Date('2026-11-01T12:00:00.000Z');

/**
 * The store without drizzle on the consumer side: a pg Pool directly. The process zone is
 * Moscow, the server zone is UTC: a naive column must get the wall time of the
 * process, as through drizzle.
 */
describeDb('pg adapter: the store on top of pg without drizzle', () => {
  let database: TestDatabase;

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, 'ob_pg_naive', { timestamps: OUTBOX_TIMESTAMP.naiveLocal });
    await createOutboxTable(database.pool, 'ob_pg_zoned', { timestamps: OUTBOX_TIMESTAMP.zoned });
  });

  afterAll(async () => {
    await database?.drop();
  });

  it.each([
    ['ob_pg_naive', '2026-11-01 15:00:00'],
    ['ob_pg_zoned', '2026-11-01 12:00:00+00'],
  ])('%s: write in a transaction, claim, marks; time as through drizzle (%s)', async (table, stored) => {
    const store = new OutboxStore(pgExecutor(database.pool), { table });

    const result = await withPgTransaction(database.pool, (tx) =>
      store.enqueue(tx, [{ aggregateType: 'a', aggregateId: 'x', eventType: 't', payload: { v: 1 } }], NOW),
    );
    const batch = await store.claimBatch(10, NOW);
    const [message] = batch;
    const failed = await store.markFailed(message as NonNullable<typeof message>, 'failure', NOW);

    const { rows } = await database.pool.query<{ created: string; status: string; next: string }>(
      `SELECT created_at::text AS created, status, (next_attempt_at - created_at)::text AS next FROM ${table}`,
    );
    expect(result).toEqual({ inserted: 1, merged: 0, duplicates: 0 });
    expect(batch.map((event) => [event.createdAt, event.payload])).toEqual([[NOW, { v: 1 }]]);
    expect(failed).toBe('retry');
    expect(rows).toEqual([
      { created: stored, status: OUTBOX_STATUS.pending, next: expect.stringMatching(/^00:00:0[5-9]/) },
    ]);
  });

  it('rollback: a work throw and tx.rollback() write nothing, the connection went back to the pool', async () => {
    const store = new OutboxStore(pgExecutor(database.pool), { table: 'ob_pg_naive' });
    await database.pool.query('TRUNCATE ob_pg_naive');
    const event = { aggregateType: 'a', aggregateId: 'y', eventType: 't', payload: {} };

    const thrown = await rejectionOf(
      withPgTransaction(database.pool, async (tx) => {
        await store.enqueue(tx, [event], NOW);
        throw new Error('work failure');
      }),
    );
    const rolledBack = await rejectionOf(
      withPgTransaction(database.pool, async (tx) => {
        await store.enqueue(tx, [event], NOW);
        tx.rollback();
      }),
    );

    expect((thrown as Error).message).toBe('work failure');
    expect(rolledBack).toBeInstanceOf(OutboxPgRollbackError);
    expect((await database.pool.query('SELECT count(*)::int AS n FROM ob_pg_naive')).rows).toEqual([
      { n: 0 },
    ]);
    expect(database.pool.idleCount).toBe(database.pool.totalCount);
  });

  it('BEGIN failed (the connection was released to the pool in an aborted transaction): the connection is destroyed, the next call works', async () => {
    const pool = new Pool({ connectionString: database.url, max: 1 });
    try {
      // Foreign code returned the connection to the pool in the middle of an aborted transaction, without ROLLBACK.
      const dirty = await pool.connect();
      const { rows } = await dirty.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
      await dirty.query('BEGIN');
      await dirty.query('SELECT 1/0').catch(() => undefined);
      dirty.release();

      const failed = await rejectionOf(withPgTransaction(pool, async () => 'never reached'));
      const next = await withPgTransaction(pool, async (tx) => {
        const result = await tx.execute('SELECT pg_backend_pid() AS pid');
        return (result.rows[0] as { pid: number }).pid;
      });

      expect({ code: (failed as { code?: string }).code, fresh: next !== rows[0]?.pid }).toEqual({
        code: '25P02',
        fresh: true,
      });
    } finally {
      await pool.end();
    }
  });
});
