import type { OutboxDelivery } from '../../types/outbox-delivery.type';
import type { OutboxBullmqQueue } from './outbox-bullmq-queue.type';

/** Настройки порта доставки в BullMQ. */
export interface OutboxBullmqPortOptions {
  /** Очередь — одна или своя на тип события. */
  readonly queue: OutboxBullmqQueue | ((delivery: OutboxDelivery) => OutboxBullmqQueue);
  /** Имя задачи; по умолчанию — тип события. */
  readonly jobName?: (delivery: OutboxDelivery) => string;
  /** Данные задачи; по умолчанию — id, тип, агрегат, payload и заголовки. */
  readonly data?: (delivery: OutboxDelivery) => unknown;
  /** Опции задачи (attempts, backoff, removeOnComplete…); `jobId` ставит порт. */
  readonly jobOptions?: (delivery: OutboxDelivery) => Record<string, unknown>;
}
