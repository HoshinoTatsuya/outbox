import { createHash } from 'node:crypto';

import type { OutboxDelivery } from '../types/outbox-delivery.type';

/**
 * A stable delivery request key, for deduplication at the receiver (a queue jobId,
 * `Idempotency-Key`). One event: its id; a coalesced request: a hash of the ids
 * of all its events, so a repeat of the same set gives the same key.
 */
export const outboxDeliveryKey = (delivery: OutboxDelivery): string => {
  const ids = delivery.messages.map((message) => message.id);
  if (ids.length === 1 && ids[0] !== undefined) {
    return ids[0];
  }
  return `outbox-${createHash('sha256').update(ids.join(',')).digest('hex').slice(0, 32)}`;
};
