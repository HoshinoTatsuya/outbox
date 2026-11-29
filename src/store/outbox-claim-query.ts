import { type SQL, sql } from 'drizzle-orm';

import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import type { OutboxConfig } from '../types/outbox-config.type';
import type { OutboxClaimQueryInput } from './outbox-claim-query-input.type';

/**
 * One claim statement: candidates `FOR UPDATE SKIP LOCKED` (the CTE is
 * `MATERIALIZED`: the subquery with LIMIT must run once), marking
 * DISPATCHING with the claim token, `RETURNING`. A reclaim of DISPATCHING spends
 * an attempt. Order and fairness (`ordering`, `fairness`) change only the
 * choice of candidates.
 */
export const outboxClaimQuery = (
  config: Pick<OutboxConfig, 'ordering' | 'fairness'>,
  input: OutboxClaimQueryInput,
): SQL => {
  /** Row `c` is ready to claim: PENDING whose time has come, or DISPATCHING older than the reclaim window. */
  const ready = (): SQL =>
    sql`((c.status = ${OUTBOX_STATUS.pending} AND c.next_attempt_at <= ${input.now})
          OR (c.status = ${OUTBOX_STATUS.dispatching} AND c.claimed_at <= ${input.stuckBefore}))
         AND c.event_type <> ALL(${sql.param([...input.excludeEventTypes])}::varchar[])`;

  /**
   * Aggregate FIFO: the row has no earlier undelivered event of the same
   * aggregate. An earlier one being delivered or retried holds the following ones; otherwise
   * events on backoff would be overtaken by later ones. The `aggregateOrder` index.
   */
  const firstOfAggregate = (): SQL =>
    sql` AND NOT EXISTS (
           SELECT 1 FROM ${input.table} AS o
            WHERE o.aggregate_type = c.aggregate_type AND o.aggregate_id = c.aggregate_id
              AND o.status IN (${OUTBOX_STATUS.pending}, ${OUTBOX_STATUS.dispatching})
              AND (o.created_at, o.id) < (c.created_at, c.id))`;

  /**
   * Candidates in a round robin between `aggregate_type`: an index skip scan through
   * distinct values (recursion: one index descent per value),
   * each with its oldest ready ones, then the batch is filled with the first of each,
   * the second ones and so on. The cost is a descent per value with undelivered events, so
   * the option is for tens to hundreds of values, not millions.
   *
   * Replicas claim at the same time, and the `picks` choice does not see locks:
   * the second replica picks the same rows the first one already holds. So
   * `LIMIT` stands AFTER `SKIP LOCKED` (`fair`: locked ones are skipped, and the batch
   * gets the next ones in the round), and `rest` fills the shortfall with free ones in the ordinary
   * claim order, except those already taken. `rest` runs only if part of `picks`
   * turned out locked: otherwise `picks` already has all ready rows (each type
   * fell short of the limit), and walking the order index on an empty poll would be
   * wasted. Without this the second replica got
   * an empty batch with thousands ready: fairness under contention
   * weakens to "first in a round, the rest in order", but does not take away
   * throughput.
   */
  const fairCandidates = (filter: SQL): SQL =>
    sql`WITH RECURSIVE kinds AS (
          (SELECT k.aggregate_type AS kind FROM ${input.table} AS k
            WHERE k.status IN (${OUTBOX_STATUS.pending}, ${OUTBOX_STATUS.dispatching})
            ORDER BY k.aggregate_type LIMIT 1)
          UNION ALL
          SELECT (SELECT k.aggregate_type FROM ${input.table} AS k
                   WHERE k.status IN (${OUTBOX_STATUS.pending}, ${OUTBOX_STATUS.dispatching})
                     AND k.aggregate_type > kinds.kind
                   ORDER BY k.aggregate_type LIMIT 1)
            FROM kinds WHERE kinds.kind IS NOT NULL
        ),
        picks AS (
          SELECT p.id, p.created_at, p.rank
            FROM kinds CROSS JOIN LATERAL (
                   SELECT c.id, c.created_at, row_number() OVER (ORDER BY c.created_at, c.id) AS rank
                     FROM ${input.table} AS c
                    WHERE c.aggregate_type = kinds.kind AND ${filter}
                    ORDER BY c.created_at, c.id
                    LIMIT ${input.limit}
                 ) AS p
           WHERE kinds.kind IS NOT NULL
        ),
        fair AS MATERIALIZED (
          SELECT c.id FROM ${input.table} AS c JOIN picks ON picks.id = c.id
           WHERE ${filter}
           ORDER BY picks.rank, picks.created_at, picks.id
           LIMIT ${input.limit}
           FOR UPDATE OF c SKIP LOCKED
        ),
        rest AS MATERIALIZED (
          SELECT c.id FROM ${input.table} AS c
           WHERE ${filter} AND c.id NOT IN (SELECT fair.id FROM fair)
           ORDER BY c.created_at, c.id
           LIMIT CASE WHEN (SELECT count(*) FROM fair) < (SELECT count(*) FROM picks)
                      THEN ${input.limit} - (SELECT count(*) FROM fair) ELSE 0 END
           FOR UPDATE SKIP LOCKED
        ),
        candidates AS (SELECT fair.id FROM fair UNION ALL SELECT rest.id FROM rest)`;

  const filter = config.ordering === null ? ready() : sql`${ready()}${firstOfAggregate()}`;
  const candidates =
    config.fairness === null
      ? sql`WITH candidates AS MATERIALIZED (
              SELECT c.id FROM ${input.table} AS c
               WHERE ${filter}
               ORDER BY c.created_at, c.id
               LIMIT ${input.limit}
               FOR UPDATE SKIP LOCKED
            )`
      : fairCandidates(filter);
  return sql`${candidates}
          UPDATE ${input.table} AS t
             SET status = ${OUTBOX_STATUS.dispatching}, claimed_at = ${input.now}, claimed_by = ${input.token},
                 attempts = t.attempts + CASE WHEN t.status = ${OUTBOX_STATUS.dispatching} THEN 1 ELSE 0 END
            FROM candidates
           WHERE t.id = candidates.id
       RETURNING ${input.returning}`;
};
