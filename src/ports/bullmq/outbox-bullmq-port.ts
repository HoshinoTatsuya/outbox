import type { OutboxDeliveryPort } from '../../types/outbox-delivery-port.type';
import { outboxDeliveryKey } from '../delivery-key';
import type { OutboxBullmqPortOptions } from './outbox-bullmq-port-options.type';

/**
 * Порт «outbox → очередь BullMQ»: событие становится задачей с `jobId` = ключ
 * доставки. Повторная доставка того же события (отметка не прошла, перехват)
 * не создаёт вторую задачу: BullMQ возвращает существующую с тем же id.
 *
 * Обратная сторона той же дедупликации: задача, оставшаяся в очереди после
 * провала (`removeOnFail` с хранением), блокирует повторную постановку — повтор
 * события тихо вернёт упавшую задачу. Повторы после передачи в очередь — забота
 * очереди (`attempts`/`backoff` в `jobOptions`), а не outbox.
 *
 * Отказ `add` (Redis недоступен) — обычный повтор outbox. Сигнал потолка
 * `add` не прерывает (BullMQ его не принимает) — проход по потолку его не ждёт.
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
