import { defineInboxTable, OUTBOX_TIMESTAMP, OutboxInbox } from '@hoshinotatsuya/outbox';
import type { NodePgDatabase } from 'drizzle-orm/node-postgres';
import { integer, pgTable, text } from 'drizzle-orm/pg-core';

// Receiver side: export the inbox table from your drizzle schema (or use inboxTableSql for raw DDL).
export const inboxTable = defineInboxTable({ name: 'app_inbox', timestamps: OUTBOX_TIMESTAMP.zoned });
export const invoices = pgTable('invoices', {
  orderId: text('order_id').primaryKey(),
  total: integer('total'),
});

export function createReceiver(db: NodePgDatabase) {
  const inbox = new OutboxInbox(db, { table: 'app_inbox' });
  return async (messageId: string, order: { readonly id: string; readonly total: number }) =>
    // The inbox row and the effect commit together: a redelivered message is skipped, a failed one retried.
    db.transaction((tx) =>
      inbox.once(tx, 'billing', messageId, async () => {
        await tx.insert(invoices).values({ orderId: order.id, total: order.total });
      }),
    );
}
