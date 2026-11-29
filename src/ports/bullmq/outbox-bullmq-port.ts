import type { OutboxDeliveryPort } from '../../types/outbox-delivery-port.type';
import { outboxDeliveryKey } from '../delivery-key';
import type { OutboxBullmqPortOptions } from './outbox-bullmq-port-options.type';

/**
 * The "outbox → BullMQ queue" port: an event becomes a job with `jobId` = the delivery
 * key. A repeated delivery of the same event (a mark failed, a reclaim)
 * does not create a second job: BullMQ returns the existing one with the same id.
 *
 * The other side of the same deduplication: a job left in the queue after a
 * failure (`removeOnFail` with retention) blocks re-adding: a repeat of the
 * event quietly returns the failed job. Retries after handing over to the queue are the
 * queue's business (`attempts`/`backoff` in `jobOptions`), not outbox's.
 *
 * An `add` failure (Redis unavailable) is an ordinary outbox retry. The ceiling signal
 * does not interrupt `add` (BullMQ does not accept it): a pass at the ceiling does not wait for it.
 */
export const outboxBullmqPort = (options: OutboxBullmqPortOptions): OutboxDeliveryPort => {
  return async (delivery) => {
    const queue = typeof options.queue === 'function' ? options.queue(delivery) : options.queue;
    const data = options.data?.(delivery) ?? {
      id: outboxDeliveryKey(delivery),
      eventType: delivery.eventType,
      aggregateType: delivery.aggregateType,
      aggregateId: delivery.aggregateId,
      payload: delivery.payload,
      headers: delivery.headers,
    };
    await queue.add(options.jobName?.(delivery) ?? delivery.eventType, data, {
      ...options.jobOptions?.(delivery),
      jobId: outboxDeliveryKey(delivery),
    });
  };
};
