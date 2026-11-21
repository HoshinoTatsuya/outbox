import {
  OUTBOX_FAIRNESS,
  OUTBOX_ORDERING,
  OUTBOX_VERDICT,
  OutboxDeliveryDeferredError,
  OutboxDeliveryRejectedError,
  OutboxRelay,
  OutboxStore,
} from '@hoshinotatsuya/outbox';
import type { NodePgDatabase } from 'drizzle-orm/node-postgres';

/** An HTTP-ish failure from your client library. */
class HttpError extends Error {
  public constructor(public readonly status: number) {
    super(`HTTP ${status}`);
  }
}

export function createRelay(
  db: NodePgDatabase,
  send: (payload: unknown, signal: AbortSignal) => Promise<void>,
) {
  const store = new OutboxStore(db, {
    table: 'app_outbox_events',
    deliveryTimeoutMs: 10_000, // per delivery; the relay stops waiting at this ceiling
    maxAttempts: 8,
    deadAfterMs: 6 * 60 * 60_000, // DEAD only when BOTH attempts and age are exhausted
    ordering: OUTBOX_ORDERING.aggregate, // FIFO per aggregate (needs indexNames.aggregateOrder index)
    fairness: OUTBOX_FAIRNESS.aggregateType, // round-robin between aggregate_type values (needs its index)
    rejected: true, // the `reject` verdict moves events to REJECTED at once
  });
  return new OutboxRelay({
    store,
    deliver: async (delivery, { signal }) => {
      try {
        await send(delivery.payload, signal);
      } catch (error) {
        if (error instanceof HttpError && error.status === 429) {
          // Receiver is overloaded: no attempt is spent, the event type pauses for backpressureDelayMs.
          throw new OutboxDeliveryDeferredError('receiver asked to slow down');
        }
        if (error instanceof HttpError && error.status === 422) {
          throw new OutboxDeliveryRejectedError('receiver will never accept this payload');
        }
        throw error; // anything else: retry with backoff
      }
    },
    // Optional: your own verdicts. A throwing classifier means `retry`, never "delivered".
    classify: (error) =>
      error instanceof HttpError && error.status === 409 ? OUTBOX_VERDICT.satisfied : OUTBOX_VERDICT.retry,
  });
}
