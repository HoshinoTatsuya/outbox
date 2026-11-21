import { OutboxStore } from '@hoshinotatsuya/outbox';
import type { NodePgDatabase } from 'drizzle-orm/node-postgres';

interface InvoiceChange {
  readonly fields: Readonly<Record<string, unknown>>;
}

/** Associative and non-mutating: called both at write time and at delivery time. */
const mergeChanges = (target: unknown, source: unknown): InvoiceChange => ({
  fields: { ...(target as InvoiceChange).fields, ...(source as InvoiceChange).fields },
});

export function createCoalescingStore(db: NodePgDatabase): OutboxStore {
  return new OutboxStore(db, {
    table: 'app_outbox_events',
    coalescing: {
      lockNamespace: 0x0b0c_0001, // first int4 of the advisory lock key; unique per table
      rules: {
        // invoice.updated events of one invoice merge into one delivery: at most once per 10 minutes,
        // never later than one hour after the first change. Needs the indexNames.aggregateEvent index.
        'invoice.updated': { quietMs: 10 * 60_000, maxDelayMs: 60 * 60_000, merge: mergeChanges },
      },
    },
  });
}
