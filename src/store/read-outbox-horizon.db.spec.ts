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
 * A fixture xid: the id assigned to a fresh transaction of its own, so each call returns a later one. The
 * snapshot xmin is not used: a long transaction of a neighbouring suite on the same server holds it, and two
 * calls returned the same value (seen in a full run).
 */
const takeXid = async (client: Client): Promise<string> => {
  const { rows } = await client.query<{ xid: string }>('SELECT pg_current_xact_id()::xid::text AS xid');
  return rows[0]?.xid as string;
};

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
    older = await takeXid(client);
    old = await takeXid(client);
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

const PLAIN_TABLE = 'ob_horizon_slots_plain';
const CATALOG_TABLE = 'ob_horizon_slots_catalog';
const HELD_PID = 900_101;
/** The expression the query uses for "logical decoding information is written"; the spec swaps it. */
const LOGICAL_INFO = `COALESCE(current_setting('effective_wal_level', true), current_setting('wal_level'))`;
/** The oldest normal xid: far older than any snapshot taken here, so the two ages cannot meet. */
const OLDEST = '3';
/** A restart_lsn the fixture slots keep (any valid LSN: the query only tests it for NULL). */
const RESTART_LSN = '0/3000000';

type SlotShape = 'slots15' | 'slots16' | 'slots17';

/**
 * Which replication slots hold the horizon. Slots cannot be invalidated on demand in a test container (that
 * needs removed WAL, a standby or an idle timeout), so `pg_replication_slots` is substituted by temporary
 * views of the three shapes the view has had: 15 (no `conflicting`, no `invalidation_reason`), 16 (with
 * `conflicting`) and 17-19 (with both). Each fixture row is what `pg_get_replication_slots` prints for the
 * state named in the test (src/backend/replication/slotfuncs.c of that branch): a logical slot has a
 * `database`, a physical one does not; a slot invalidated by removed WAL has no `restart_lsn`. `pg_stat_activity` is
 * replaced by an empty view, so that an autovacuum pass of this database cannot become the answer.
 *
 * An invalidated fixture slot always carries an OLDER xid than the valid one: if it were counted, it
 * would be the answer.
 */
describeDb('readOutboxHorizon: replication slots (invalidated slots, user catalog tables)', () => {
  let database: TestDatabase;
  let client: Client;
  let older: string;
  let old: string;
  let here: string;
  let slotsSubstituted = 0;
  let logicalSubstituted = 0;

  const store = (shape: SlotShape, options: { table?: string; logical?: boolean } = {}) =>
    new OutboxStore(
      pgExecutor({
        query: (text: string, values?: unknown[]) => {
          if (text.includes('pg_catalog.pg_replication_slots')) {
            slotsSubstituted += 1;
          }
          let sent = text
            .replaceAll('pg_catalog.pg_replication_slots', `pg_temp.${shape}`)
            .replaceAll('pg_catalog.pg_stat_activity', 'pg_temp.no_activity');
          if (options.logical === true && sent.includes(LOGICAL_INFO)) {
            logicalSubstituted += 1;
            sent = sent.replaceAll(LOGICAL_INFO, `'logical'::text`);
          }
          return client.query(sent, values);
        },
      }),
      { table: options.table ?? PLAIN_TABLE },
    );
  const addSlot = (row: {
    name: string;
    database?: string | null;
    restartLsn?: string | null;
    activePid?: number | null;
    xmin?: string | null;
    catalogXmin?: string | null;
    walStatus: string;
    conflicting?: boolean | null;
    reason?: string | null;
  }) =>
    client.query(
      `INSERT INTO pg_temp.slot_rows
         (slot_name, database, restart_lsn, active_pid, slot_xmin, catalog_xmin, wal_status, conflicting,
          invalidation_reason)
       VALUES ($1, $2, $3::pg_lsn, $4, $5::xid, $6::xid, $7, $8, $9)`,
      [
        row.name,
        row.database ?? null,
        row.restartLsn ?? null,
        row.activePid ?? null,
        row.xmin ?? null,
        row.catalogXmin ?? null,
        row.walStatus,
        row.conflicting ?? null,
        row.reason ?? null,
      ],
    );
  const age = async (xid: string): Promise<number> => {
    const { rows } = await client.query<{ age: number }>('SELECT age($1::xid) AS age', [xid]);
    return rows[0]?.age as number;
  };
  const slotHolder = (name: string, pid: number | null = null) => ({
    source: 'replication-slot',
    pid,
    state: null,
    name,
  });

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, PLAIN_TABLE);
    await createOutboxTable(database.pool, CATALOG_TABLE);
    await database.pool.query(`ALTER TABLE ${CATALOG_TABLE} SET (user_catalog_table = on)`);
    client = new Client({ connectionString: database.url });
    await client.connect();
    await client.query(`CREATE TEMP TABLE slot_rows (
      slot_name text, database name, restart_lsn pg_lsn, active_pid int, slot_xmin xid, catalog_xmin xid,
      wal_status text, conflicting boolean, invalidation_reason text)`);
    await client.query(`CREATE TEMP VIEW slots15 AS
      SELECT slot_name, database, restart_lsn, active_pid, slot_xmin AS xmin, catalog_xmin, wal_status
        FROM pg_temp.slot_rows`);
    await client.query(`CREATE TEMP VIEW slots16 AS
      SELECT slot_name, database, restart_lsn, active_pid, slot_xmin AS xmin, catalog_xmin, wal_status, conflicting
        FROM pg_temp.slot_rows`);
    await client.query(`CREATE TEMP VIEW slots17 AS
      SELECT slot_name, database, restart_lsn, active_pid, slot_xmin AS xmin, catalog_xmin, wal_status, conflicting,
             invalidation_reason
        FROM pg_temp.slot_rows`);
    await client.query(`CREATE TEMP VIEW no_activity AS
      SELECT * FROM pg_catalog.pg_stat_activity WHERE false`);
    older = await takeXid(client);
    old = await takeXid(client);
    const { rows } = await client.query<{ here: string }>('SELECT current_database() AS here');
    here = rows[0]?.here as string;
  });

  afterAll(async () => {
    await client?.end();
    await database?.drop();
  });

  beforeEach(async () => {
    await client.query('TRUNCATE pg_temp.slot_rows');
    slotsSubstituted = 0;
    logicalSubstituted = 0;
  });

  it('the fixture did not degenerate: three view shapes, xids ordered, the real server not under logical decoding', async () => {
    const { rows: shapes } = await client.query<{ view: string; columns: string[] }>(
      `SELECT c.relname AS view, array_agg(a.attname::text ORDER BY a.attnum) AS columns
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0
        WHERE c.relname IN ('slots15', 'slots16', 'slots17') AND c.relpersistence = 't'
        GROUP BY c.relname ORDER BY c.relname`,
    );
    const base = ['slot_name', 'database', 'restart_lsn', 'active_pid', 'xmin', 'catalog_xmin', 'wal_status'];
    expect(shapes).toEqual([
      { view: 'slots15', columns: base },
      { view: 'slots16', columns: [...base, 'conflicting'] },
      { view: 'slots17', columns: [...base, 'conflicting', 'invalidation_reason'] },
    ]);
    expect(older).not.toBe(old);
    expect(await age(older)).toBeGreaterThan(await age(old));
    expect(await age(OLDEST)).toBeGreaterThan((await age(old)) + 100);
    // The "not under logical decoding" cases below rely on the real setting.
    const { rows } = await client.query<{ level: string }>(`SELECT ${LOGICAL_INFO} AS level`);
    expect(rows[0]?.level).toBe('replica');
    const { rows: options } = await client.query<{ options: string[] | null }>(
      'SELECT reloptions AS options FROM pg_catalog.pg_class WHERE oid = to_regclass($1)',
      [CATALOG_TABLE],
    );
    expect(options[0]?.options).toEqual(['user_catalog_table=on']);
  });

  it.each([
    ['slots15', { conflicting: null, reason: null }],
    ['slots16', { conflicting: null, reason: null }],
    ['slots17', { conflicting: null, reason: 'wal_removed' }],
  ] as const)(
    '%s: a valid slot with xmin holds the horizon; a slot invalidated by removed WAL (wal_status lost) does not',
    async (shape, lost) => {
      // slot.c ReplicationSlotsComputeRequiredXmin: "invalidated slots need not apply". A physical slot
      // invalidated by removed WAL has an invalid restart_lsn, so slotfuncs.c prints 'lost' on every branch.
      await addSlot({ name: 'lost', xmin: older, walStatus: 'lost', ...lost });

      await expect(store(shape).horizon()).resolves.toMatchObject({ holder: null, xminAgeXids: null });

      await addSlot({ name: 'valid', xmin: old, restartLsn: RESTART_LSN, walStatus: 'reserved' });
      const horizon = await store(shape).horizon();

      expect(horizon.holder).toEqual(slotHolder('valid'));
      expect(horizon.xminAgeXids).toBeGreaterThan(0);
      expect(slotsSubstituted).toBe(2);
    },
  );

  it('slots16: a logical slot invalidated by rows_removed reads unreserved while held; conflicting marks it, and it is not a holder', async () => {
    // slotfuncs.c (16) prints 'unreserved' for an invalidated slot whose restart_lsn is valid while a
    // process holds it; conflicting is true for any invalidated logical slot.
    await addSlot({
      name: 'rows-removed-held',
      database: here,
      restartLsn: RESTART_LSN,
      activePid: HELD_PID,
      catalogXmin: older,
      walStatus: 'unreserved',
      conflicting: true,
    });

    await expect(store('slots16', { table: CATALOG_TABLE, logical: true }).horizon()).resolves.toMatchObject({
      holder: null,
      xminAgeXids: null,
    });

    await addSlot({
      name: 'logical-valid',
      database: here,
      restartLsn: RESTART_LSN,
      catalogXmin: old,
      walStatus: 'reserved',
      conflicting: false,
    });
    const horizon = await store('slots16', { table: CATALOG_TABLE, logical: true }).horizon();

    expect(horizon.holder).toEqual(slotHolder('logical-valid'));
    expect(logicalSubstituted).toBe(2);
  });

  it('slots15: a slot whose WAL is gone but which is not invalidated yet (lost, restart_lsn set) is a holder; an invalidated one (lost, no restart_lsn) is not', async () => {
    // 15 slot.c ReplicationSlotsComputeRequiredXmin skips a slot only when invalidated_at is set and restart_lsn
    // is not (slot.c:924-930); slotfuncs.c prints 'lost' for that pair and also for a slot whose WAL is gone
    // while restart_lsn is still valid and nobody holds it (slotfuncs.c:317-323, 357-372).
    await addSlot({ name: 'invalidated', xmin: OLDEST, walStatus: 'lost' });

    await expect(store('slots15').horizon()).resolves.toMatchObject({ holder: null, xminAgeXids: null });

    await addSlot({
      name: 'lost-not-yet-invalidated',
      restartLsn: RESTART_LSN,
      xmin: old,
      walStatus: 'lost',
    });
    const horizon = await store('slots15').horizon();

    expect(horizon.holder).toEqual(slotHolder('lost-not-yet-invalidated'));
    expect(horizon.xminAgeXids).toBeGreaterThan(0);
    expect(horizon.xminAgeXids).toBeLessThan(await age(OLDEST));
    expect(slotsSubstituted).toBe(2);
  });

  it('slots16: a logical slot is decided by conflicting alone: lost with conflicting false (not invalidated yet) is a holder, lost with conflicting true is not', async () => {
    // 16 slotfuncs.c:405-413: conflicting is true for any invalidated logical slot and false otherwise, while
    // wal_status reads 'lost' for a slot whose WAL is gone before the checkpointer invalidates it.
    await addSlot({
      name: 'logical-invalidated',
      database: here,
      catalogXmin: OLDEST,
      walStatus: 'lost',
      conflicting: true,
    });

    await expect(store('slots16', { table: CATALOG_TABLE, logical: true }).horizon()).resolves.toMatchObject({
      holder: null,
      xminAgeXids: null,
    });

    await addSlot({
      name: 'logical-lost-not-yet-invalidated',
      database: here,
      restartLsn: RESTART_LSN,
      catalogXmin: old,
      walStatus: 'lost',
      conflicting: false,
    });
    const horizon = await store('slots16', { table: CATALOG_TABLE, logical: true }).horizon();

    expect(horizon.holder).toEqual(slotHolder('logical-lost-not-yet-invalidated'));
    expect(horizon.xminAgeXids).toBeGreaterThan(0);
    expect(horizon.xminAgeXids).toBeLessThan(await age(OLDEST));
    expect(logicalSubstituted).toBe(2);
  });

  it('slots16: a physical slot that reads lost is not a holder even with a restart_lsn (the documented limit: it may be an invalidated slot a standby streamed from again)', async () => {
    // A physical slot invalidated by removed WAL gets restart_lsn back from PhysicalConfirmReceivedLocation
    // (walsender.c:2110-2113) and, once the standby disconnects, reads 'lost' with a restart_lsn, like a slot
    // whose WAL is gone but which is not invalidated yet; the two cannot be told apart, so it is excluded.
    await addSlot({ name: 'physical-lost', restartLsn: RESTART_LSN, xmin: older, walStatus: 'lost' });

    await expect(store('slots16').horizon()).resolves.toMatchObject({ holder: null, xminAgeXids: null });

    await addSlot({ name: 'physical-valid', restartLsn: RESTART_LSN, xmin: old, walStatus: 'reserved' });

    expect((await store('slots16').horizon()).holder).toEqual(slotHolder('physical-valid'));
    expect(slotsSubstituted).toBe(2);
  });

  it('slots17: invalidation_reason alone decides: a held idle_timeout slot (unreserved) is not a holder, a lost slot not yet invalidated is', async () => {
    // 18 added idle_timeout: restart_lsn stays valid, so a held slot reads 'unreserved'; conflicting is
    // false for it (only rows_removed and wal_level_insufficient). A slot whose WAL is gone but which the
    // checkpointer has not invalidated yet reads 'lost' with no reason, and slot.c still applies its xmin.
    await addSlot({
      name: 'idle-timeout-held',
      restartLsn: RESTART_LSN,
      activePid: HELD_PID,
      xmin: OLDEST,
      walStatus: 'unreserved',
      conflicting: null,
      reason: 'idle_timeout',
    });

    await expect(store('slots17').horizon()).resolves.toMatchObject({ holder: null, xminAgeXids: null });

    await addSlot({
      name: 'lost-not-yet-invalidated',
      restartLsn: RESTART_LSN,
      xmin: old,
      walStatus: 'lost',
      conflicting: null,
    });
    const horizon = await store('slots17').horizon();

    expect(horizon.holder).toEqual(slotHolder('lost-not-yet-invalidated'));
    expect(slotsSubstituted).toBe(2);
  });

  it('catalog_xmin holds a user catalog table under logical decoding only; it holds neither a plain table nor any table without logical decoding', async () => {
    // procarray.c GlobalVisHorizonKindForRel: user_catalog_table (RelationIsAccessibleInLogicalDecoding,
    // which also needs XLogLogicalInfoActive) selects the catalog horizon, which adds slot_catalog_xmin.
    await addSlot({ name: 'logical', catalogXmin: older, walStatus: 'reserved', conflicting: false });

    await expect(store('slots17', { table: PLAIN_TABLE, logical: true }).horizon()).resolves.toMatchObject({
      holder: null,
    });
    await expect(store('slots17', { table: CATALOG_TABLE }).horizon()).resolves.toMatchObject({
      holder: null,
    });

    const horizon = await store('slots17', { table: CATALOG_TABLE, logical: true }).horizon();

    expect(horizon.holder).toEqual(slotHolder('logical'));
    expect(horizon.xminAgeXids).toBeGreaterThan(0);

    await client.query(`ALTER TABLE ${CATALOG_TABLE} SET (user_catalog_table = off)`);
    try {
      await expect(
        store('slots17', { table: CATALOG_TABLE, logical: true }).horizon(),
      ).resolves.toMatchObject({ holder: null });
    } finally {
      await client.query(`ALTER TABLE ${CATALOG_TABLE} SET (user_catalog_table = on)`);
    }
    expect(logicalSubstituted).toBe(3);
  });

  it('a slot with both xids: a plain table sees the age of xmin, a user catalog table the older catalog_xmin', async () => {
    await addSlot({
      name: 'both',
      xmin: old,
      catalogXmin: OLDEST,
      walStatus: 'reserved',
      conflicting: false,
    });

    const plain = await store('slots17', { table: PLAIN_TABLE, logical: true }).horizon();
    const oldAfter = await age(old);
    const oldestBefore = await age(OLDEST);
    const catalog = await store('slots17', { table: CATALOG_TABLE, logical: true }).horizon();

    expect(plain.holder).toEqual(slotHolder('both'));
    expect(plain.xminAgeXids).toBeLessThanOrEqual(oldAfter);
    expect(catalog.holder).toEqual(slotHolder('both'));
    expect(catalog.xminAgeXids).toBeGreaterThanOrEqual(oldestBefore);
    expect(logicalSubstituted).toBe(2);
  });
});
