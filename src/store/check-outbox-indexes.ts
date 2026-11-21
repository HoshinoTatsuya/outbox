import { sql } from 'drizzle-orm';

import { OUTBOX_INDEX_PROBLEM } from '../constants/outbox-index-problem.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import type { OutboxIndexSpec } from '../schema/outbox-index-spec.type';
import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxIndexProblem } from '../types/outbox-index-problem.type';
import { runOutboxQuery } from './run-outbox-query';

/**
 * Индексы таблицы против ожидаемых (`outboxIndexSpecs`) — по КАТАЛОГУ, а не
 * по имени: INVALID-индекс (упавший `CREATE INDEX CONCURRENTLY`) и индекс с
 * тем же именем, но другими колонками или без предиката, планировщику не
 * помогут, а проверка по имени считала их присутствующими.
 *
 * Таблица ищется `to_regclass` — так же, как её найдёт сам запрос
 * хранилища: по `search_path` соединения или в заданной схеме. Предикат
 * сравнивается по СМЫСЛУ, и вычисляет его сама база: канонический текст
 * (`pg_get_expr`) подставляется в запрос над каждым значением статуса, и
 * множество статусов, которые он покрывает, обязано совпасть с ожидаемым.
 * Сравнение литералов принимало `NOT IN` с теми же литералами, а текстовое —
 * зависело бы от версии Postgres. Предикат, который не вычисляется по одному
 * статусу (условие на другую колонку), — несовпадение: «не смогли
 * определить» — не «совпало». Текст берётся из каталога индекса этой таблицы:
 * кто может его записать, тот уже владеет таблицей.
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
  // Статусы, которые покрывает предикат; `null` — не вычисляется по одному статусу.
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
        detail: `ожидался ${expected}`,
      });
      continue;
    }
    const actual =
      `${found.method} (${found.columns.join(', ')}${found.expressions ? ', <выражения>' : ''})` +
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
        detail: `ожидался ${expected}, в базе ${actual}`,
      });
    } else if (!found.valid) {
      problems.push({
        name: spec.name,
        problem: OUTBOX_INDEX_PROBLEM.invalid,
        detail:
          'indisvalid = false: сборка CONCURRENTLY не завершилась — DROP INDEX CONCURRENTLY и пересобрать',
      });
    }
  }
  return problems;
};
