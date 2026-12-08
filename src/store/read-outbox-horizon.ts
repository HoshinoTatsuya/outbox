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
 * Replication slots are counted from every database: `ComputeXidHorizons` applies the slots' aggregated
 * data `xmin` (`ReplicationSlotsComputeRequiredXmin`, src/backend/replication/slot.c, over all slots
 * regardless of database) to the data horizon of every database, and their `catalog_xmin` (what a
 * logical slot holds) only to the catalog and shared horizons. A user table normally uses the data
 * horizon, with one exception: a table with `user_catalog_table = true` uses the CATALOG horizon while
 * logical decoding information is written (`GlobalVisHorizonKindForRel`, procarray.c:
 * `RelationIsAccessibleInLogicalDecoding`, src/include/utils/rel.h, = `XLogLogicalInfoActive()` and a
 * WAL-logged relation and `RelationIsUsedAsCatalogTable`, i.e. the reloption on a plain table or
 * materialized view; identical in REL_15_STABLE through REL_19_STABLE). For such an outbox table a
 * slot's `catalog_xmin` counts too. "Logical information is written" is `wal_level = logical` up to 18
 * (`XLogLogicalInfoActive`, src/include/access/xlog.h) and, from 19, also `wal_level = replica` with a
 * valid logical slot; 19 shows the outcome as `effective_wal_level` (src/backend/replication/logical/
 * logicalctl.c), a setting 15-18 do not have (`current_setting(..., true)` is NULL there).
 *
 * An INVALIDATED slot holds nothing: `ReplicationSlotsComputeRequiredXmin` skips it ("invalidated slots
 * need not apply", slot.c, every branch 15-19), while `pg_replication_slots` keeps showing its `xmin`
 * and `catalog_xmin` (`pg_get_replication_slots`, src/backend/replication/slotfuncs.c, prints
 * `data.xmin`/`data.catalog_xmin` with no invalidation check), so its age would only grow. Which column
 * marks invalidation, per `pg_get_replication_slots` (line numbers as of 2026-12-08):
 *
 * - 15 (neither `conflicting` nor `invalidation_reason`): the only cause is removed WAL, and slot.c counts a
 *   slot invalidated exactly when `invalidated_at` is set and `restart_lsn` is not (slot.c:924-930; the
 *   invalidation clears `restart_lsn`, slot.c:1365). The view prints `restart_lsn` NULL for an invalid LSN
 *   (slotfuncs.c:306-309), takes `WALAVAIL_REMOVED` for exactly that pair (slotfuncs.c:317-323) and, with
 *   `restart_lsn` invalid, skips the "unreserved" override and prints 'lost' (slotfuncs.c:357-372). A slot
 *   with no reserved WAL has a NULL `restart_lsn` and a NULL `wal_status` (`WALAVAIL_INVALID_LSN`,
 *   slotfuncs.c:329-331). So `wal_status <> 'lost' OR restart_lsn IS NOT NULL` is exact: it also counts a slot
 *   whose WAL is gone but which the checkpointer has not invalidated yet ('lost' with `restart_lsn` still
 *   set), which slot.c still applies.
 * - 16 (`conflicting`, no `invalidation_reason`): every invalidation takes `WALAVAIL_REMOVED`
 *   (slotfuncs.c:321-322), but the override prints 'unreserved' when `restart_lsn` is still valid and the slot
 *   is held (`active_pid <> 0`, slotfuncs.c:356-371), so `wal_status` alone cannot tell. A LOGICAL slot
 *   (`database` not NULL, slotfuncs.c:284-287) has `conflicting` true exactly when it is invalidated by any
 *   cause (slotfuncs.c:405-413), so it alone decides: a logical slot that reads 'lost' with `conflicting`
 *   false is one whose WAL is gone but which is not invalidated yet, and it is counted. A PHYSICAL slot
 *   (`conflicting` NULL) can only be invalidated by removed WAL (`RS_INVAL_HORIZON` and `RS_INVAL_WAL_LEVEL`
 *   apply to logical slots only, slot.c:1436-1454), which clears `restart_lsn` (slot.c:1487-1488), so it reads
 *   'lost' and `wal_status <> 'lost'` is used. Limits, both physical only: a standby may stream from a
 *   physical slot invalidated by removed WAL again on 16 (`StartReplication` does not refuse it and
 *   `PhysicalConfirmReceivedLocation` sets `restart_lsn` again, walsender.c:2110-2113); while it is connected
 *   the row reads 'unreserved' with `conflicting` NULL, nothing in the view tells it from a valid slot, and it
 *   is counted. Once disconnected the same slot reads 'lost' with a `restart_lsn`, exactly like a physical slot
 *   whose WAL is gone but which is not invalidated yet, so that short window is excluded for physical slots.
 * - 17, 18, 19: `invalidation_reason` is non-NULL exactly when the slot is invalidated (slotfuncs.c
 *   17:435-438, 18:437-440, 19:466-469); `conflicting` covers only `rows_removed` and
 *   `wal_level_insufficient`, and 18 added `idle_timeout`, which keeps `restart_lsn` and reads
 *   'unreserved' while held. `invalidation_reason IS NULL` is used alone there: 'lost' with no reason is
 *   a slot whose WAL is gone but which is not invalidated yet, and slot.c still applies its `xmin`.
 *
 * A column that a version lacks cannot be named in a query that must run on 15, so the row is read
 * through `to_jsonb`: `j -> 'invalidation_reason'` is SQL NULL when the key is absent (15, 16) and JSON
 * `null` (not SQL NULL) when present with no value.
 *
 * System views are named with `pg_catalog.`: a temporary relation of the same name would otherwise
 * shadow them (`pg_temp` is searched before `pg_catalog` for relations).
 */
export const readOutboxHorizon = async (
  db: OutboxExecutor,
  table: SQL,
  qualifiedTable: string,
): Promise<OutboxHorizon> => {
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
            SELECT 'replication-slot', s.active_pid, NULL, s.slot_name::text,
                   GREATEST(age(s.xmin), CASE WHEN u.catalog THEN age(s.catalog_xmin) END), NULL::float8
              FROM pg_catalog.pg_replication_slots AS s
             CROSS JOIN LATERAL (SELECT to_jsonb(s) AS j) AS r
             CROSS JOIN (
               -- catalog_xmin holds this table only as a user catalog table under logical decoding.
               SELECT COALESCE(current_setting('effective_wal_level', true), current_setting('wal_level')) = 'logical'
                      AND COALESCE((SELECT bool_or(o.option_value::boolean)
                                      FROM pg_catalog.pg_class AS c,
                                           pg_catalog.pg_options_to_table(c.reloptions) AS o
                                     WHERE c.oid = to_regclass(${qualifiedTable})
                                       AND c.relkind IN ('r', 'm') AND c.relpersistence = 'p'
                                       AND o.option_name = 'user_catalog_table'), false) AS catalog
             ) AS u
             WHERE (s.xmin IS NOT NULL OR (u.catalog AND s.catalog_xmin IS NOT NULL))
               -- An invalidated slot holds nothing (see the comment above for the per-version columns).
               AND CASE
                     WHEN r.j -> 'invalidation_reason' IS NOT NULL THEN r.j ->> 'invalidation_reason' IS NULL
                     WHEN r.j -> 'conflicting' IS NOT NULL AND s.database IS NOT NULL
                       THEN (r.j ->> 'conflicting') IS DISTINCT FROM 'true'
                     WHEN r.j -> 'conflicting' IS NOT NULL THEN s.wal_status IS DISTINCT FROM 'lost'
                     ELSE s.wal_status IS DISTINCT FROM 'lost' OR s.restart_lsn IS NOT NULL
                   END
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
