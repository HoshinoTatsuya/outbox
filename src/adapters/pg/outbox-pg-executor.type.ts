import type { OutboxExecutor, OutboxQueryResult } from '../../types/outbox-executor.type';

/**
 * The executor `pgExecutor` makes: an `OutboxExecutor` whose answer is always ONE `QueryResult` (pg's
 * `query(text, values)` answers so), so code that runs its own queries through it reads `rows` directly.
 */
export interface OutboxPgExecutor extends OutboxExecutor {
  execute(query: string | { getSQL(): unknown }): Promise<OutboxQueryResult>;
}
