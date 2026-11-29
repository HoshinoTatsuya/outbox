/**
 * A consumer of the PUBLISHED declarations (scripts/check-public-types.sh): compiled against the emitted `.d.ts`
 * once with drizzle-orm 0.45 and once with 1.0, with `skipLibCheck: false`, so a declaration that names a drizzle
 * type of only one line fails here instead of silently turning into `any` for the other line's consumers.
 */
import {
  defineInboxTable,
  defineOutboxTable,
  naiveLocalTimestamp,
  OUTBOX_TIMESTAMP,
  OutboxStore,
  zonedTimestamp,
} from '@hoshinotatsuya/outbox';
import { pgExecutor, withPgTransaction } from '@hoshinotatsuya/outbox/pg';
import { getTableName } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import { pgTable } from 'drizzle-orm/pg-core';
import type { Pool } from 'pg';

type IsAny<T> = 0 extends 1 & T ? true : false;
type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
type Expect<T extends true> = T;
type RequiredKeys<T> = { [K in keyof T]-?: object extends Pick<T, K> ? never : K }[keyof T];

const outbox = defineOutboxTable({ name: 'app_outbox', timestamps: OUTBOX_TIMESTAMP.zoned });
const traced = defineOutboxTable({ name: 'app_traced', timestamps: OUTBOX_TIMESTAMP.zoned, headers: true });
const inbox = defineInboxTable({ name: 'app_inbox', timestamps: OUTBOX_TIMESTAMP.naiveLocal });
const own = pgTable('own', { at: naiveLocalTimestamp('at').notNull(), zoned: zonedTimestamp('zoned') });

type Row = typeof outbox.$inferSelect;
type Insert = typeof outbox.$inferInsert;

export type Checks = [
  Expect<Equal<IsAny<typeof outbox>, false>>,
  Expect<Equal<IsAny<typeof outbox.aggregateType>, false>>,
  Expect<Equal<IsAny<Row>, false>>,
  Expect<Equal<Row['id'], string>>,
  Expect<Equal<Row['aggregateType'], string>>,
  Expect<Equal<Row['payload'], unknown>>,
  Expect<Equal<Row['attempts'], number>>,
  Expect<Equal<Row['nextAttemptAt'], Date>>,
  Expect<Equal<Row['claimedAt'], Date | null>>,
  Expect<Equal<Row['claimedBy'], string | null>>,
  Expect<Equal<Row['lastError'], string | null>>,
  Expect<Equal<RequiredKeys<Insert>, 'aggregateType' | 'aggregateId' | 'eventType' | 'payload' | 'nextAttemptAt'>>,
  Expect<Equal<(typeof traced.$inferSelect)['headers'], Record<string, string> | null>>,
  Expect<Equal<(typeof inbox.$inferSelect)['processedAt'], Date>>,
  Expect<Equal<RequiredKeys<typeof inbox.$inferInsert>, 'consumer' | 'messageId'>>,
  Expect<Equal<(typeof own.$inferSelect)['at'], Date>>,
  Expect<Equal<(typeof own.$inferSelect)['zoned'], Date | null>>,
];

// @ts-expect-error: a table without the headers option has no headers column.
export const absent: unknown = outbox.headers;

export const run = async (pool: Pool): Promise<unknown[]> => {
  const db = drizzle({ client: pool });
  const store = new OutboxStore(db, { table: getTableName(outbox) });
  await db.transaction((tx) =>
    store.enqueue(tx, [{ aggregateType: 'a', aggregateId: '1', eventType: 't', payload: {} }]),
  );
  await db
    .insert(outbox)
    .values({ aggregateType: 'a', aggregateId: '1', eventType: 't', payload: {}, nextAttemptAt: new Date() });
  await db.select({ headers: traced.headers }).from(traced);
  await withPgTransaction(pool, (tx) =>
    store.enqueue(tx, [{ aggregateType: 'a', aggregateId: '2', eventType: 't', payload: {} }]),
  );
  const { rows } = await pgExecutor(pool).execute('SELECT 1 AS one');
  return rows.concat(await withPgTransaction(pool, async (tx) => (await tx.execute('SELECT 2 AS two')).rows));
};
