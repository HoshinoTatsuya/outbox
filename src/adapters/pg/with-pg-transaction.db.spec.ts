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
 * Обрыв соединения сервером, пока работа держит его без запроса. pg-pool при
 * выдаче соединения снимает свой обработчик `'error'`, и без своего обработчика
 * на время выдачи событие уходит необработанным — процесс падает. Обрывает и
 * `idle_in_transaction_session_timeout`, который README требует включать всем
 * ролям: это штатный путь, а не авария.
 */
describeDb('withPgTransaction: сервер оборвал соединение во время работы', () => {
  let database: TestDatabase;

  beforeAll(async () => {
    database = await createTestDatabase();
  });

  afterAll(async () => {
    await database?.drop();
  });

  it('pg_terminate_backend, пока работа ждёт: вызов отказывает, процесс жив, соединение не вернулось в пул', async () => {
    const pool = new Pool({ connectionString: database.url, max: 1 });
    try {
      const failure = await rejectionOf(
        withPgTransaction(pool, async (tx) => {
          const { rows } = await tx.execute('SELECT pg_backend_pid() AS pid');
          const pid = (rows[0] as { pid: number }).pid;
          await database.pool.query('SELECT pg_terminate_backend($1)', [pid]);
          await pause(300);
          return 'не дошло';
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

  it('pg_terminate_backend: оборванное соединение уничтожено — в пуле ноль соединений сразу после отказа', async () => {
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

  it('idle_in_transaction_session_timeout сработал посреди работы: отказ с кодом сервера, а не падение процесса', async () => {
    const pool = new Pool({ connectionString: database.url, max: 1 });
    try {
      const failure = await rejectionOf(
        withPgTransaction(pool, async (tx) => {
          await tx.execute("SET LOCAL idle_in_transaction_session_timeout = '300ms'");
          await pause(800);
          return 'не дошло';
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
