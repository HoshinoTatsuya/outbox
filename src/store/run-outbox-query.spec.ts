import { sql } from 'drizzle-orm';

import { OutboxDatabaseError } from '../errors/outbox-database.error';
import type { OutboxExecutor, OutboxQueryResult } from '../types/outbox-executor.type';
import { runOutboxQuery } from './run-outbox-query';

const answering = (answer: OutboxQueryResult | readonly OutboxQueryResult[]): OutboxExecutor => ({
  execute: async () => answer,
});

/**
 * drizzle-orm 1.0 types the raw answer of node-postgres as one result or a list (one per statement of a
 * multi-statement text), and 0.45 returns the same list at runtime. A list read as a result has no `rows`, and
 * the store would take it for "no rows"; it must be refused.
 */
describe('runOutboxQuery: the answer of a query', () => {
  it('one result is returned as is', async () => {
    const result: OutboxQueryResult = { rows: [{ one: 1 }], rowCount: 1 };

    await expect(runOutboxQuery('claimBatch', answering(result), sql`SELECT 1`)).resolves.toBe(result);
  });

  it('a list of results is an OutboxDatabaseError of the operation, not a result without rows', async () => {
    const list = [
      { rows: [], rowCount: 0 },
      { rows: [{ one: 1 }], rowCount: 1 },
    ];

    const failure = await runOutboxQuery('claimBatch', answering(list), sql`SELECT 1`).catch(
      (error) => error,
    );

    expect(failure).toBeInstanceOf(OutboxDatabaseError);
    expect(failure).toMatchObject({
      operation: 'claimBatch',
      message: 'the executor answered with 2 results: one statement per query is required',
    });
  });

  it('an empty list is refused too: "no results" is not "no rows"', async () => {
    const failure = await runOutboxQuery('enqueue', answering([]), sql`SELECT 1`).catch((error) => error);

    expect(failure).toBeInstanceOf(OutboxDatabaseError);
    expect(failure).toMatchObject({ operation: 'enqueue' });
  });
});
