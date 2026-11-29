import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

import { sql } from 'drizzle-orm';

import { pgExecutor } from './adapters/pg/pg-executor';

/**
 * `pnpm test` runs the suite twice: against drizzle-orm 0.45 (jest.config.js, the root devDependency) and
 * against 1.0 (jest.drizzle-1.config.js, test-deps/drizzle-1). Each config names its line in
 * `OUTBOX_DRIZZLE_LINE`, and this spec proves that the drizzle-orm the code under test loads IS that line:
 * without it a resolver that fell back to the root copy would turn the second run into a repeat of the first.
 */
describe('drizzle-orm line of this run', () => {
  it('the loaded drizzle-orm belongs to the line the config names', () => {
    const line = (globalThis as { OUTBOX_DRIZZLE_LINE?: unknown }).OUTBOX_DRIZZLE_LINE;
    expect(['0.45', '1']).toContain(line);
    const manifestAt = (dir: string): { name?: unknown; version?: unknown } | undefined => {
      try {
        return JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8')) as {
          name?: unknown;
          version?: unknown;
        };
      } catch {
        return undefined;
      }
    };
    let dir = dirname(require.resolve('drizzle-orm'));
    let manifest = manifestAt(dir);
    while (manifest?.name !== 'drizzle-orm') {
      const parent = dirname(dir);
      if (parent === dir) {
        throw new Error('the package.json of drizzle-orm was not found');
      }
      dir = parent;
      manifest = manifestAt(dir);
    }
    expect(String(manifest.version).startsWith(`${String(line)}.`)).toBe(true);
  });

  it('the library builds its queries with the same copy (one SQL class, not two)', async () => {
    // pgExecutor compiles a drizzle SQL with its own PgDialect: a second copy of drizzle-orm in the
    // graph would not recognise the chunks of this `sql` and would compile them to an empty query.
    const queries: { text: string; values: unknown }[] = [];
    const executor = pgExecutor({
      query: async (text: string, values?: unknown[]) => {
        queries.push({ text, values });
        return { rows: [], rowCount: 0 };
      },
    });
    await executor.execute(sql`SELECT ${1}::int AS one`);
    expect(queries).toEqual([{ text: 'SELECT $1::int AS one', values: [1] }]);
  });
});
