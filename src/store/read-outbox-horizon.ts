import { type SQL, sql } from 'drizzle-orm';

import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxHorizon } from '../types/outbox-horizon.type';
import { runOutboxQuery } from './run-outbox-query';

/**
 * The cleanup horizon and the cost of the claim index head: two read queries.
 *
 * The holder is the oldest by `age(xmin)` of three sources: sessions of this database
 * (`pg_stat_activity.backend_xmin`, our own session does not count), replication slots
 * (`xmin`: a physical slot with `hot_standby_feedback`) and prepared
 * transactions. `backend_xmin` of other roles is visible without privileges, but the
 * transaction start time only with `pg_read_all_stats` (otherwise `xminAgeMs` is
 * `null`).
 */
export const readOutboxHorizon = async (db: OutboxExecutor, table: SQL): Promise<OutboxHorizon> => {
  const holders = await runOutboxQuery(
    'horizon',
    db,
    sql`SELECT h.source, h.pid, h.state, h.name, h.xids::float8 AS xids, h.age_ms
          FROM (
            SELECT 'backend' AS source, pid, state, application_name::text AS name, age(backend_xmin) AS xids,
                   (extract(epoch FROM clock_timestamp() - xact_start) * 1000)::float8 AS age_ms
              FROM pg_stat_activity
             WHERE backend_xmin IS NOT NULL AND pid <> pg_backend_pid()
               -- The horizon of a user table is held by sessions of THIS database
               -- (and processes without a database); sessions of neighbouring databases are not.
               AND (datname = current_database() OR datname IS NULL)
            UNION ALL
            SELECT 'replication-slot', active_pid, NULL, slot_name::text, age(xmin), NULL::float8
              FROM pg_replication_slots WHERE xmin IS NOT NULL
            UNION ALL
            SELECT 'prepared-transaction', NULL, NULL, gid, age(transaction),
                   (extract(epoch FROM clock_timestamp() - prepared) * 1000)::float8
              FROM pg_prepared_xacts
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
