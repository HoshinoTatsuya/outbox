import type { OutboxDelivery } from '../../types/outbox-delivery.type';
import type { OutboxBullmqQueue } from './outbox-bullmq-queue.type';

/** Settings of the BullMQ delivery port. */
export interface OutboxBullmqPortOptions {
  /** The queue: one, or one per event type. */
  readonly queue: OutboxBullmqQueue | ((delivery: OutboxDelivery) => OutboxBullmqQueue);
  /** Job name; by default, the event type. */
  readonly jobName?: (delivery: OutboxDelivery) => string;
  /** Job data; by default id, type, aggregate, payload and headers. */
  readonly data?: (delivery: OutboxDelivery) => unknown;
  /** Job options (attempts, backoff, removeOnComplete…); the port sets `jobId`. */
  readonly jobOptions?: (delivery: OutboxDelivery) => Record<string, unknown>;
}
