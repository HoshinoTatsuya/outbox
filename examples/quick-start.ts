import {
  defineOutboxTable,
  OUTBOX_TIMESTAMP,
  OutboxHandlers,
  OutboxMaintenance,
  OutboxRelay,
  OutboxStore,
  outboxTableSql,
} from '@hoshinotatsuya/outbox';
import { drizzle } from 'drizzle-orm/node-postgres';
import { integer, pgTable, text } from 'drizzle-orm/pg-core';
import type { Pool } from 'pg';

// 1. The table. With drizzle-kit, export it from your schema and let drizzle-kit write the migration;
//    without it, run outboxTableSql(OUTBOX_TABLE) once (it returns the CREATE TABLE/INDEX statements).
export const OUTBOX_TABLE = { name: 'app_outbox_events', timestamps: OUTBOX_TIMESTAMP.zoned } as const;
export const outboxEvents = defineOutboxTable(OUTBOX_TABLE);
export const createOutboxTableSql = outboxTableSql(OUTBOX_TABLE);

export const orders = pgTable('orders', {
  id: text('id').primaryKey(),
  total: integer('total').notNull(),
});

export function createOutbox(pool: Pool, send: (payload: unknown, signal: AbortSignal) => Promise<void>) {
  const db = drizzle({ client: pool });
  const store = new OutboxStore(db, { table: OUTBOX_TABLE.name });

  // 2. Delivery: one handler per event type. Throwing means "retry later" (with backoff, then DEAD).
  const handlers = new OutboxHandlers().register('order.created', async (payload, _delivery, { signal }) => {
    await send(payload, signal); // must be idempotent: delivery is at least once
  });
  const relay = new OutboxRelay({ store, deliver: handlers.deliver });
  const maintenance = new OutboxMaintenance({ store });
  return { db, store, relay, maintenance };
}

type Outbox = ReturnType<typeof createOutbox>;

// 3. Write the event in the SAME transaction as the business row: both are committed or neither is.
export async function placeOrder({ db, store }: Outbox, id: string, total: number): Promise<void> {
  await db.transaction(async (tx) => {
    await tx.insert(orders).values({ id, total });
    await store.enqueue(tx, [
      { aggregateType: 'order', aggregateId: id, eventType: 'order.created', payload: { id, total } },
    ]);
  });
}

// 4. Run the relay and housekeeping; stop them on shutdown.
export async function start({ store, relay, maintenance }: Outbox): Promise<void> {
  for (const problem of await store.checkIndexes()) {
    console.warn(`outbox index ${problem.name}: ${problem.problem} (${problem.detail})`);
  }
  relay.start(2_000); // every tick drains: while batches come back full, the next claim follows at once
  maintenance.start({ backlogIntervalMs: 15_000, pruneIntervalMs: 6 * 60 * 60_000 });
}

export async function stop({ relay, maintenance }: Outbox): Promise<void> {
  await relay.stop({ deadlineMs: 20_000 }); // in-flight deliveries are aborted at the deadline
  await maintenance.stop();
}
