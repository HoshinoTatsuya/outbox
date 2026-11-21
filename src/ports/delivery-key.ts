import { createHash } from 'node:crypto';

import type { OutboxDelivery } from '../types/outbox-delivery.type';

/**
 * Стабильный ключ запроса доставки — для дедупликации у получателя (jobId
 * очереди, `Idempotency-Key`). Одно событие — его id; слитый запрос — хэш id
 * всех его событий: повтор того же набора даёт тот же ключ.
 */
export const outboxDeliveryKey = (delivery: OutboxDelivery): string => {
  const ids = delivery.messages.map((message) => message.id);
  if (ids.length === 1 && ids[0] !== undefined) {
    return ids[0];
  }
  return `outbox-${createHash('sha256').update(ids.join(',')).digest('hex').slice(0, 32)}`;
};
