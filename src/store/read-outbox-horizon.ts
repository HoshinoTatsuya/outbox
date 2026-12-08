import { type SQL, sql } from 'drizzle-orm';

import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxHorizon } from '../types/outbox-horizon.type';
import { runOutboxQuery } from './run-outbox-query';

/**
 * The cleanup horizon and the cost of the claim index head: two read queries.
 *
 * The holder is the oldest by `age(xmin)` of three sources: sessions of this database
 * (`pg_stat_activity.backend_xmin`, our own session does not count) and physical walsenders,
 * replication slots (`xmin`: a physical slot with `hot_standby_feedback`) and prepared
 * transactions of this database. `backend_xmin` of other roles is visible without privileges, but the
 * transaction start time only with `pg_read_all_stats` (otherwise `xminAgeMs` is
 * `null`).
 *
 * A process WITHOUT a database (`datname IS NULL`) holds the data horizon of this database only
 * as a physical walsender: PostgreSQL's `ComputeXidHorizons` (src/backend/storage/ipc/procarray.c)
 * counts a process for the data horizon when its `databaseId` is this database or it carries
 * `PROC_AFFECTS_ALL_HORIZONS`, which only a walsender connected without a database sets
 * (`InitWalSender`, src/backend/replication/walsender.c), for `hot_standby_feedback`. Every other
 * process without a database does not hold it: above all a client backend that is still starting
 * (state `starting`, no database chosen yet, at moments a `backend_xmin`), which would make any
 * connection to any database of the server a holder of this one. The type of another role's process
 * is hidden without `pg_read_all_stats` (`backend_type IS NULL`); such a process without a database
 * counts only if its pid is in `pg_stat_replication`, i.e. it is a walsender.
 *
 * A prepared transaction holds the data horizon of its own database only: it keeps a dummy PGPROC
 * whose `databaseId` is the database it was prepared in and whose status flags are zero
 * (`MarkAsPreparingGuts`, src/backend/access/transam/twophase.c, REL_18_STABLE), so `ComputeXidHorizons` counts it
 * for that database's data horizon and, like any other database's session, only for the shared
 * horizon elsewhere. A prepared transaction left in a neighbouring database is not a holder here.
 *
 * Replication slots are counted from every database, by `xmin` only: `ComputeXidHorizons` applies the
 * slots' aggregated data `xmin` (`ReplicationSlotsComputeRequiredXmin`, src/backend/replication/slot.c,
 * over all slots regardless of database) to the data horizon of every database, and their
 * `catalog_xmin` (what a logical slot holds) only to the catalog and shared horizons, which do not
 * keep dead versions of a user table.
 *
 * System views are named with `pg_catalog.`: a temporary relation of the same name would otherwise
 * shadow them (`pg_temp` is searched before `pg_catalog` for relations).
 */
export const readOutboxHorizon = async (db: OutboxExecutor, table: SQL): Promise<OutboxHorizon> => {
  const holders = await runOutboxQuery(
    'horizon',
    db,
    sql`SELECT h.source, h.pid, h.state, h.name, h.xids::float8 AS xids, h.age_ms
          FROM (
            SELECT 'backend' AS source, pid, state, application_name::text AS name, age(backend_xmin) AS xids,
                   (extract(epoch FROM clock_timestamp() - xact_start) * 1000)::float8 AS age_ms
              FROM pg_catalog.pg_stat_activity
             WHERE backend_xmin IS NOT NULL AND pid <> pg_backend_pid()
               -- The horizon of a user table is held by sessions of THIS database and by physical
               -- walsenders (no database, hot_standby_feedback); sessions of neighbouring databases
               -- and other processes without a database (a client backend still starting) are not.
               AND (datname = current_database()
                    OR (datname IS NULL
                        AND (backend_type = 'walsender'
                             OR (backend_type IS NULL
                                 AND pid IN (SELECT pid FROM pg_catalog.pg_stat_replication WHERE pid IS NOT NULL)))))
            UNION ALL
            SELECT 'replication-slot', active_pid, NULL, slot_name::text, age(xmin), NULL::float8
              FROM pg_catalog.pg_replication_slots WHERE xmin IS NOT NULL
            UNION ALL
            SELECT 'prepared-transaction', NULL, NULL, gid, age(transaction),
                   (extract(epoch FROM clock_timestamp() - prepared) * 1000)::float8
              FROM pg_catalog.pg_prepared_xacts
             -- A prepared transaction holds only the horizon of ITS database (see the comment above).
             WHERE database = current_database()
          ) AS h
         ORDER BY h.xids DESC NULLS LAST
         LIMIT 1`,
  );
  const probe = await runOutboxQuery(
    'horizon',
    db,
    sql`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
        SELECT c.id FROM ${table} AS c
         WHERE c.status IN (${OUTBOX_STATUS.pending}, ${OUTBOX_STATUS.dispatching})
         ORDER BY c.created_at, c.id
         LIMIT 1`,
  );
  const top = (probe.rows[0] ?? {}) as Record<string, unknown>;
  const raw = top['QUERY PLAN'];
  const plan = (typeof raw === 'string' ? JSON.parse(raw) : raw) as Array<{ Plan: Record<string, unknown> }>;
  const node = plan[0]?.Plan ?? {};
  const row = holders.rows[0] as
    | {
        source: string;
        pid: number | null;
        state: string | null;
        name: string | null;
        xids: number | null;
        age_ms: number | null;
      }
    | undefined;
  return {
    xminAgeXids: row?.xids ?? null,
    xminAgeMs: row?.age_ms === null || row?.age_ms === undefined ? null : Math.round(Number(row.age_ms)),
    holder:
      row === undefined
        ? null
        : {
            source: row.source as NonNullable<OutboxHorizon['holder']>['source'],
            pid: row.pid,
            state: row.state,
            name: row.name,
          },
    claimHeadBuffers: Number(node['Shared Hit Blocks'] ?? 0) + Number(node['Shared Read Blocks'] ?? 0),
  };
};
