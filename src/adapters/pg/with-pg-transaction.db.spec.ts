import { Pool } from 'pg';

import {
  createTestDatabase,
  describeDb,
  pause,
  rejectionOf,
  type TestDatabase,
} from '../../testing/outbox-test-database';
import { withPgTransaction } from './with-pg-transaction';

/**
 * A server disconnect while the work holds the connection without a query. pg-pool
 * removes its own `'error'` handler on checkout, and without our own handler
 * during the checkout the event goes unhandled and the process crashes. It is also terminated by
 * `idle_in_transaction_session_timeout`, which the README asks to enable for all
 * roles: this is a regular path, not an accident.
 */
describeDb('withPgTransaction: the server closed the connection during the work', () => {
  let database: TestDatabase;

  beforeAll(async () => {
    database = await createTestDatabase();
  });

  afterAll(async () => {
    await database?.drop();
  });

  it('pg_terminate_backend while the work waits: the call fails, the process lives, the connection did not go back to the pool', async () => {
    const pool = new Pool({ connectionString: database.url, max: 1 });
    try {
      const failure = await rejectionOf(
        withPgTransaction(pool, async (tx) => {
          const { rows } = await tx.execute('SELECT pg_backend_pid() AS pid');
          const pid = (rows[0] as { pid: number }).pid;
          await database.pool.query('SELECT pg_terminate_backend($1)', [pid]);
          await pause(300);
          return 'never reached';
        }),
      );
      const next = await withPgTransaction(pool, async (tx) => (await tx.execute('SELECT 1 AS one')).rows);

      expect({
        failed: failure instanceof Error,
        total: pool.totalCount,
        next,
      }).toEqual({ failed: true, total: 1, next: [{ one: 1 }] });
    } finally {
      await pool.end();
    }
  });

  it('pg_terminate_backend: the closed connection is destroyed, zero connections in the pool right after the failure', async () => {
    const pool = new Pool({ connectionString: database.url, max: 1 });
    try {
      await rejectionOf(
        withPgTransaction(pool, async (tx) => {
          const { rows } = await tx.execute('SELECT pg_backend_pid() AS pid');
          await database.pool.query('SELECT pg_terminate_backend($1)', [(rows[0] as { pid: number }).pid]);
          await pause(300);
        }),
      );

      expect({ total: pool.totalCount, idle: pool.idleCount }).toEqual({ total: 0, idle: 0 });
    } finally {
      await pool.end();
    }
  });

  it('idle_in_transaction_session_timeout fired in the middle of the work: a failure with the server code, not a process crash', async () => {
    const pool = new Pool({ connectionString: database.url, max: 1 });
    try {
      const failure = await rejectionOf(
        withPgTransaction(pool, async (tx) => {
          await tx.execute("SET LOCAL idle_in_transaction_session_timeout = '300ms'");
          await pause(800);
          return 'never reached';
        }),
      );

      expect({
        code: (failure as { code?: string }).code,
        total: pool.totalCount,
      }).toEqual({ code: '25P03', total: 0 });
    } finally {
      await pool.end();
    }
  });
});
