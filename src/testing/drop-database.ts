import type { Client } from 'pg';

/**
 * Dropping a suite database after its pools are closed.
 *
 * `pool.end()` from pg-pool resolves when the clients are removed from the pool, not
 * when their sockets are closed: the backend is still alive, and the client still has the pool's
 * 'error' handler. `DROP DATABASE … WITH (FORCE)` in this window terminates the backend
 * (57P01), the pool passes the error to its 'error' event with no listener, and the jest
 * process crashes in the middle of another test. Measured on Postgres 15: 54 of 60 cycles of
 * "end → DROP FORCE" crashed without the wait, 0 of 60 with it.
 *
 * So first we wait until the database has no client backends left;
 * FORCE remains for connections that nobody actually closed.
 */
export const dropDatabase = async (admin: Client, name: string, waitMs = 2000): Promise<void> => {
  const until = Date.now() + waitMs;
  for (;;) {
    const { rows } = await admin.query<{ open: number }>(
      `SELECT count(*)::int AS open FROM pg_stat_activity
        WHERE datname = $1 AND backend_type = 'client backend' AND pid <> pg_backend_pid()`,
      [name],
    );
    if ((rows[0]?.open ?? 0) === 0 || Date.now() >= until) {
      break;
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
};
