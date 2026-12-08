import { Client } from 'pg';

import { pgExecutor } from '../adapters/pg/pg-executor';
import {
  closeTransaction,
  createOutboxTable,
  createTestDatabase,
  describeDb,
  openTransaction,
  type TestDatabase,
} from '../testing/outbox-test-database';
import { OutboxStore } from './outbox-store';

const TABLE = 'ob_horizon_holders';
/** pids of the substituted rows: no real process has them in the test container. */
const STARTING = 900_001;
const WALSENDER = 900_002;
const HIDDEN_WALSENDER = 900_003;
const HIDDEN_OTHER = 900_004;
const LAUNCHER = 900_005;
const OTHER_DB_GID = 'outbox-spec-other-db';
const THIS_DB_GID = 'outbox-spec-this-db';

/**
 * Which processes WITHOUT a database hold the horizon. They appear at random moments (a
 * client backend of ANY database is briefly `starting` with no database and, at moments, a
 * `backend_xmin`; a walsender needs a standby), so they are substituted, as in the
 * background-process spec of the horizon elsewhere: a temporary view adds fixture rows to the
 * real `pg_stat_activity` (whose rows are kept only for pids the test registered, so that a
 * neighbour's session or an autovacuum pass cannot become the answer), another one adds fixture
 * pids to `pg_stat_replication`, and a query wrapper redirects `pg_catalog.*` to them.
 * Everything else is the real server, under the application role.
 *
 * Prepared transactions are substituted the same way (`pg_prepared_xacts`): the test server runs with
 * the image default `max_prepared_transactions = 0`, so `PREPARE TRANSACTION` is refused there.
 *
 * Each fixture holder without a database has an OLDER xmin than the rows it must lose to: if it
 * were counted, it would be the answer.
 */
describeDb('readOutboxHorizon: holders without a database, prepared transactions of other databases', () => {
  let database: TestDatabase;
  let client: Client;
  let substituted = 0;
  let older: string;
  let old: string;

  const store = () =>
    new OutboxStore(
      pgExecutor({
        query: (text: string, values?: unknown[]) => {
          if (text.includes('pg_catalog.pg_stat_activity')) {
            substituted += 1;
          }
          return client.query(
            text
              .replaceAll('pg_catalog.pg_stat_activity', 'pg_temp.activity_fixture')
              .replaceAll('pg_catalog.pg_stat_replication', 'pg_temp.replication_fixture')
              .replaceAll('pg_catalog.pg_prepared_xacts', 'pg_temp.prepared_fixture'),
            values,
          );
        },
      }),
      { table: TABLE },
    );
  const addActivity = (row: {
    pid: number;
    datname: string | null;
    backendType: string | null;
    state: string | null;
    name: string | null;
    xmin: string;
  }) =>
    client.query(
      `INSERT INTO pg_temp.activity_rows (pid, datname, backend_type, state, application_name, backend_xmin)
       VALUES ($1, $2, $3, $4, $5, $6::xid)`,
      [row.pid, row.datname, row.backendType, row.state, row.name, row.xmin],
    );
  /** The xmin the next transaction would see, then a few transaction ids burnt: it grows older. */
  const takeXmin = async (): Promise<string> => {
    const { rows } = await client.query<{ xmin: string }>(
      'SELECT pg_snapshot_xmin(pg_current_snapshot())::text AS xmin',
    );
    for (let i = 0; i < 3; i += 1) {
      await client.query('SELECT pg_current_xact_id()');
    }
    return rows[0]?.xmin as string;
  };

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE);
    client = new Client({ connectionString: database.url });
    await client.connect();
    await client.query(`CREATE TEMP TABLE real_pids (pid int PRIMARY KEY)`);
    await client.query(`CREATE TEMP TABLE activity_rows (
      pid int, datname name, backend_type text, state text, application_name text, backend_xmin xid)`);
    await client.query(`CREATE TEMP TABLE replication_pids (pid int)`);
    await client.query(`CREATE TEMP TABLE prepared_rows (
      transaction xid, gid text, prepared timestamptz, owner name, database name)`);
    await client.query(`CREATE TEMP VIEW activity_fixture AS
      SELECT pid, datname, backend_type, state, application_name, backend_xmin, xact_start
        FROM pg_catalog.pg_stat_activity WHERE pid IN (SELECT pid FROM pg_temp.real_pids)
      UNION ALL
      SELECT pid, datname, backend_type, state, application_name, backend_xmin, NULL::timestamptz
        FROM pg_temp.activity_rows`);
    await client.query(`CREATE TEMP VIEW replication_fixture AS
      SELECT pid FROM pg_catalog.pg_stat_replication UNION ALL SELECT pid FROM pg_temp.replication_pids`);
    await client.query(`CREATE TEMP VIEW prepared_fixture AS
      SELECT transaction, gid, prepared, owner, database FROM pg_catalog.pg_prepared_xacts
      UNION ALL
      SELECT transaction, gid, prepared, owner, database FROM pg_temp.prepared_rows`);
    older = await takeXmin();
    old = await takeXmin();
  });

  afterAll(async () => {
    await client?.end();
    await database?.drop();
  });

  beforeEach(async () => {
    await client.query(
      'TRUNCATE pg_temp.real_pids, pg_temp.activity_rows, pg_temp.replication_pids, pg_temp.prepared_rows',
    );
    substituted = 0;
  });

  it('the fixture did not degenerate: two distinct xmins, the older one really older', async () => {
    const { rows } = await client.query<{ older: number; old: number }>(
      'SELECT age($1::xid) AS older, age($2::xid) AS old',
      [older, old],
    );
    expect(older).not.toBe(old);
    expect(rows[0]?.older).toBeGreaterThan(rows[0]?.old as number);
    expect(rows[0]?.old).toBeGreaterThan(0);
  });

  it('a client backend still starting (no database yet, with a snapshot) is not a holder; a session of this database is', async () => {
    await addActivity({
      pid: STARTING,
      datname: null,
      backendType: 'client backend',
      state: 'starting',
      name: '',
      xmin: older,
    });
    const visible = await client.query(
      'SELECT pid FROM pg_temp.activity_fixture WHERE backend_xmin IS NOT NULL',
    );
    expect(visible.rows).toEqual([{ pid: STARTING }]);

    await expect(store().horizon()).resolves.toMatchObject({
      holder: null,
      xminAgeXids: null,
      xminAgeMs: null,
    });

    const holder = await openTransaction(database.url);
    try {
      await holder.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ');
      await holder.query('SELECT 1');
      const { rows } = await holder.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
      await client.query('INSERT INTO pg_temp.real_pids (pid) VALUES ($1)', [rows[0]?.pid]);

      const horizon = await store().horizon();

      expect(horizon.holder).toEqual({
        source: 'backend',
        pid: rows[0]?.pid,
        state: 'idle in transaction',
        name: expect.any(String),
      });
    } finally {
      await closeTransaction(holder);
    }
    expect(substituted).toBe(2);
  });

  it('a physical walsender (no database, hot_standby_feedback) holds the horizon of every database: counted; another background process without a database is not', async () => {
    // procarray.c ComputeXidHorizons: without this database's id only PROC_AFFECTS_ALL_HORIZONS
    // (set by a walsender connected without a database) reaches the data horizon.
    await addActivity({
      pid: LAUNCHER,
      datname: null,
      backendType: 'autovacuum launcher',
      state: null,
      name: '',
      xmin: older,
    });
    await addActivity({
      pid: STARTING,
      datname: null,
      backendType: 'client backend',
      state: 'starting',
      name: '',
      xmin: older,
    });
    await addActivity({
      pid: WALSENDER,
      datname: null,
      backendType: 'walsender',
      state: 'active',
      name: 'standby',
      xmin: old,
    });

    const horizon = await store().horizon();

    expect(horizon.holder).toEqual({ source: 'backend', pid: WALSENDER, state: 'active', name: 'standby' });
    expect(horizon.xminAgeXids).toBeGreaterThan(0);
    expect(substituted).toBe(1);
  });

  it('a hidden process without a database (another role) counts only as a walsender listed in pg_stat_replication', async () => {
    await addActivity({
      pid: HIDDEN_OTHER,
      datname: null,
      backendType: null,
      state: null,
      name: null,
      xmin: older,
    });
    await addActivity({
      pid: HIDDEN_WALSENDER,
      datname: null,
      backendType: null,
      state: null,
      name: null,
      xmin: old,
    });
    await client.query('INSERT INTO pg_temp.replication_pids (pid) VALUES ($1)', [HIDDEN_WALSENDER]);

    expect(await store().horizon()).toMatchObject({
      holder: { source: 'backend', pid: HIDDEN_WALSENDER, state: null },
    });

    await client.query('TRUNCATE pg_temp.replication_pids');
    await expect(store().horizon()).resolves.toMatchObject({ holder: null, xminAgeXids: null });
    expect(substituted).toBe(2);
  });

  it('a prepared transaction of another database is not a holder; one of this database is', async () => {
    // twophase.c MarkAsPreparingGuts: the dummy PGPROC of a prepared transaction carries the
    // databaseId it was prepared in and no status flags, so procarray.c ComputeXidHorizons counts it
    // for that database's data horizon only.
    const { rows: names } = await client.query<{ here: string; other: string }>(
      'SELECT current_database() AS here, $1::text AS other',
      [new URL(process.env.PG_TEST_URL as string).pathname.slice(1)],
    );
    const here = names[0]?.here as string;
    const other = names[0]?.other as string;
    expect(other).not.toBe('');
    expect(other).not.toBe(here);
    const { rows: real } = await client.query(
      'SELECT gid FROM pg_catalog.pg_prepared_xacts WHERE gid IN ($1, $2)',
      [OTHER_DB_GID, THIS_DB_GID],
    );
    expect(real).toEqual([]);

    const prepare = (gid: string, xid: string, database: string) =>
      client.query(
        `INSERT INTO pg_temp.prepared_rows (transaction, gid, prepared, owner, database)
         VALUES ($1::xid, $2, clock_timestamp() - interval '5 seconds', current_user, $3)`,
        [xid, gid, database],
      );
    await prepare(OTHER_DB_GID, older, other);

    await expect(store().horizon()).resolves.toMatchObject({
      holder: null,
      xminAgeXids: null,
      xminAgeMs: null,
    });

    await prepare(THIS_DB_GID, old, here);

    const horizon = await store().horizon();

    expect(horizon.holder).toEqual({
      source: 'prepared-transaction',
      pid: null,
      state: null,
      name: THIS_DB_GID,
    });
    expect(horizon.xminAgeXids).toBeGreaterThan(0);
    expect(horizon.xminAgeMs).toBeGreaterThanOrEqual(5_000);
    expect(substituted).toBe(2);
  });
});
