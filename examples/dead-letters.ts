import type { OutboxStore } from '@hoshinotatsuya/outbox';

export async function replayTimedOutInvoices(store: OutboxStore, since: Date): Promise<number> {
  // Filters combine with AND; an empty filter is refused (use { all: true } explicitly).
  const dead = await store.deadLetters({ eventTypes: ['invoice.sent'], errorContains: 'timeout' });
  console.log(`DEAD invoice.sent with timeout: ${dead.length}`);
  // Back to PENDING from scratch: attempts 0, no last error. Returns the number of requeued events.
  return await store.requeueDead({
    eventTypes: ['invoice.sent'],
    errorContains: 'timeout',
    createdFrom: since,
  });
}
