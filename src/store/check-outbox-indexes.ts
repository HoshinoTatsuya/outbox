import { sql } from 'drizzle-orm';

import { OUTBOX_INDEX_PROBLEM } from '../constants/outbox-index-problem.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import type { OutboxIndexSpec } from '../schema/outbox-index-spec.type';
import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxIndexProblem } from '../types/outbox-index-problem.type';
import { runOutboxQuery } from './run-outbox-query';

/**
 * Table indexes against the expected ones (`outboxIndexSpecs`), by the CATALOG, not
 * by name: an INVALID index (a failed `CREATE INDEX CONCURRENTLY`) and an index with
 * the same name but other columns or without the predicate do not help the planner,
 * while a check by name counted them as present.
 *
 * The table is looked up with `to_regclass`, the same way the store query itself
 * finds it: by the connection's `search_path` or in the given schema. The predicate
 * is compared by MEANING, and the database evaluates it itself: the canonical text
 * (`pg_get_expr`) is substituted into a query over each status value, and
 * the set of statuses it covers must match the expected one.
 * Comparing literals accepted `NOT IN` with the same literals, and a textual comparison
 * would depend on the Postgres version. A predicate that cannot be evaluated on a single
 * status (a condition on another column) is a mismatch: "could not
 * determine" is not "matched". The text is taken from the index catalog of this table:
 * whoever can write it already owns the table.
 */
export const checkOutboxIndexes = async (
  db: OutboxExecutor,
  qualifiedTable: string,
  specs: readonly OutboxIndexSpec[],
): Promise<OutboxIndexProblem[]> => {
  const result = await runOutboxQuery(
    'checkIndexes',
    db,
    sql`SELECT c.relname AS name, i.indisvalid AND i.indisready AS valid, am.amname AS method,
               array(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY AS k(n, o)
                       JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.n ORDER BY k.o) AS columns,
               i.indexprs IS NOT NULL AS expressions,
               pg_get_expr(i.indpred, i.indrelid) AS predicate
          FROM (SELECT to_regclass(${qualifiedTable}) AS rel) AS r
          JOIN pg_index i ON i.indrelid = r.rel
          JOIN pg_class c ON c.oid = i.indexrelid
          JOIN pg_am am ON am.oid = c.relam`,
  );
  const present = new Map(
    (
      result.rows as Array<{
        name: string | null;
        valid: boolean;
        method: string;
        columns: string[];
        expressions: boolean;
        predicate: string | null;
      }>
    )
      .filter((row) => row.name !== null)
      .map((row) => [row.name as string, row]),
  );
  // Statuses covered by the predicate; `null` means it cannot be evaluated on a single status.
  const covered = async (predicate: string): Promise<string | null> => {
    try {
      const evaluated = await runOutboxQuery(
        'checkIndexes',
        db,
        sql`SELECT coalesce(string_agg(v.status::text, ',' ORDER BY v.status::text COLLATE "C")
                               FILTER (WHERE ${sql.raw(predicate)}), '') AS covered
              FROM unnest(${sql.param(Object.values(OUTBOX_STATUS))}::varchar[]) AS v(status)`,
      );
      const value = (evaluated.rows[0] as { covered?: unknown } | undefined)?.covered;
      return typeof value === 'string' ? value : null;
    } catch {
      return null;
    }
  };

  const problems: OutboxIndexProblem[] = [];
  for (const spec of specs) {
    const found = present.get(spec.name);
    const expected =
      `btree (${spec.columns.join(', ')})` +
      (spec.statuses === null ? '' : ` WHERE status IN (${[...spec.statuses].sort().join(', ')})`);
    if (found === undefined) {
      problems.push({
        name: spec.name,
        problem: OUTBOX_INDEX_PROBLEM.missing,
        detail: `expected ${expected}`,
      });
      continue;
    }
    const actual =
      `${found.method} (${found.columns.join(', ')}${found.expressions ? ', <expressions>' : ''})` +
      (found.predicate === null ? '' : ` WHERE ${found.predicate}`);
    const predicateMatches =
      spec.statuses === null
        ? found.predicate === null
        : found.predicate !== null &&
          (await covered(found.predicate)) === [...spec.statuses].sort().join(',');
    const definitionMatches =
      found.method === 'btree' &&
      !found.expressions &&
      found.columns.join(',') === spec.columns.join(',') &&
      predicateMatches;
    if (!definitionMatches) {
      problems.push({
        name: spec.name,
        problem: OUTBOX_INDEX_PROBLEM.definition,
        detail: `expected ${expected}, the database has ${actual}`,
      });
    } else if (!found.valid) {
      problems.push({
        name: spec.name,
        problem: OUTBOX_INDEX_PROBLEM.invalid,
        detail:
          'indisvalid = false: the CONCURRENTLY build did not finish; DROP INDEX CONCURRENTLY and rebuild',
      });
    }
  }
  return problems;
};
