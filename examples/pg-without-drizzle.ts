import { type NewOutboxMessage, OutboxStore } from '@hoshinotatsuya/outbox';
import { pgExecutor, withPgTransaction } from '@hoshinotatsuya/outbox/pg';
import { sql } from 'drizzle-orm';
import type { Pool } from 'pg';

// No drizzle database or schema: the store runs on pool.query. Your own statements in the same
// transaction are a plain string or drizzle's `sql` template (for parameters).
export function createPgOutbox(pool: Pool) {
  const store = new OutboxStore(pgExecutor(pool), { table: 'app_outbox_events' });
  const markShipped = (orderId: string, event: NewOutboxMessage) =>
    withPgTransaction(pool, async (tx) => {
      await tx.execute(sql`UPDATE orders SET shipped = true WHERE id = ${orderId}`);
      await store.enqueue(tx, [event]);
    });
  return { store, markShipped };
}
