import { type SQL, sql } from 'drizzle-orm';

import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import type { OutboxConfig } from '../types/outbox-config.type';
import type { OutboxClaimQueryInput } from './outbox-claim-query-input.type';

/**
 * Одна инструкция захвата: кандидаты `FOR UPDATE SKIP LOCKED` (CTE
 * `MATERIALIZED` — подзапрос с LIMIT обязан выполниться один раз), пометка
 * DISPATCHING с токеном захвата, `RETURNING`. Перехват DISPATCHING тратит
 * попытку. Порядок и справедливость (`ordering`, `fairness`) меняют только
 * выбор кандидатов.
 */
export const outboxClaimQuery = (
  config: Pick<OutboxConfig, 'ordering' | 'fairness'>,
  input: OutboxClaimQueryInput,
): SQL => {
  /** Строка `c` готова к захвату: PENDING, чей срок настал, или DISPATCHING старше окна перехвата. */
  const ready = (): SQL =>
    sql`((c.status = ${OUTBOX_STATUS.pending} AND c.next_attempt_at <= ${input.now})
          OR (c.status = ${OUTBOX_STATUS.dispatching} AND c.claimed_at <= ${input.stuckBefore}))
         AND c.event_type <> ALL(${sql.param([...input.excludeEventTypes])}::varchar[])`;

  /**
   * FIFO агрегата: у строки нет более раннего недоставленного события того же
   * агрегата. Раннее в доставке или на повторе держит следующие — иначе
   * событие на backoff обгоняли бы поздние. Индекс `aggregateOrder`.
   */
  const firstOfAggregate = (): SQL =>
    sql` AND NOT EXISTS (
           SELECT 1 FROM ${input.table} AS o
            WHERE o.aggregate_type = c.aggregate_type AND o.aggregate_id = c.aggregate_id
              AND o.status IN (${OUTBOX_STATUS.pending}, ${OUTBOX_STATUS.dispatching})
              AND (o.created_at, o.id) < (c.created_at, c.id))`;

  /**
   * Кандидаты по кругу между `aggregate_type`: пропуск по индексу через
   * различные значения (рекурсия — по одному индексному спуску на значение),
   * у каждого — его старейшие готовые, затем пачка набирается первыми каждого,
   * вторыми и т. д. Цена — спуск на каждое значение с недоставленными, поэтому
   * опция для десятков-сотен значений, а не миллионов.
   *
   * Реплики захватывают одновременно, а выбор `picks` блокировок не видит:
   * вторая реплика выбирает те же строки, что первая уже держит. Поэтому
   * `LIMIT` стоит ПОСЛЕ `SKIP LOCKED` (`fair`: занятые пропускаются, и в пачку
   * идут следующие по кругу), а нехватку добирает `rest` — свободные в обычном
   * порядке захвата, кроме уже взятых. `rest` идёт, только если часть `picks`
   * оказалась занята: иначе в `picks` уже все готовые строки (каждый тип
   * недобрал до предела), и обход индекса порядка на пустом опросе был бы
   * лишним. Без этого вторая реплика получала
   * пустую пачку при тысячах готовых: справедливость под конкуренцией
   * ослабевает до «сначала по кругу, остаток — по порядку», но не отнимает
   * пропускную способность.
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
