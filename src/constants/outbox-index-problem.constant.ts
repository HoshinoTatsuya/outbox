import { deepFreeze } from '../deep-freeze';

/** What makes a table index unusable (`OutboxStore.checkIndexes`). */
export const OUTBOX_INDEX_PROBLEM = {
  /** No index with this name (or no table at all). */
  missing: 'missing',
  /**
   * The index exists, but `indisvalid = false`: `CREATE INDEX CONCURRENTLY` failed
   * in the middle of the build. The planner does not use it, and `IF NOT EXISTS` on a
   * repeated migration skips it: it needs `DROP INDEX CONCURRENTLY` and
   * a rebuild.
   */
  invalid: 'invalid',
  /** The name matches, but the definition differs: columns, their order, the predicate or the method. */
  definition: 'definition',
} as const;

deepFreeze(OUTBOX_INDEX_PROBLEM);
