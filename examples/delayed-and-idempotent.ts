import type { OutboxStore, OutboxTransaction } from '@hoshinotatsuya/outbox';

export async function scheduleReminder(
  store: OutboxStore,
  tx: OutboxTransaction,
  orderId: string,
  stepEventId: string,
): Promise<number> {
  const result = await store.enqueue(tx, [
    {
      aggregateType: 'order',
      aggregateId: orderId,
      eventType: 'order.reminder',
      payload: { orderId },
      deliverAt: new Date(Date.now() + 60 * 60_000), // not before one hour from now
    },
    {
      aggregateType: 'order',
      aggregateId: orderId,
      eventType: 'order.step-done',
      payload: { orderId },
      id: stepEventId, // your own uuid: the same id is never written twice (e.g. a uuid v5 of the step key)
    },
  ]);
  return result.duplicates; // events skipped because their id was already stored
}
