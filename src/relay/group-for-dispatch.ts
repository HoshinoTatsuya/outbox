import { coalescingKey } from '../store/coalescing-key';
import type { OutboxCoalescingOptions } from '../types/outbox-coalescing-options.type';
import type { OutboxDelivery } from '../types/outbox-delivery.type';
import type { OutboxMessage } from '../types/outbox-message.type';

/**
 * Режет батч на запросы: события одного ключа (тип + агрегат) типов с правилом
 * слияния — один запрос со слитым payload, остальные — по одному. Порядок
 * запросов — по первому событию, события группы — в порядке батча.
 *
 * Без этого два события одного ключа ушли бы параллельно, а получатель,
 * проверяющий «уже есть» до своей блокировки, пропустил бы оба и создал
 * дубль; последовательная отправка дубль убрала бы, но второй запрос получил
 * бы «уже есть» и потерял свои данные. Несколько событий ключа в батче бывает,
 * когда к открытому окну добавилось событие, вернувшееся на повтор, или окно
 * закрылось посреди серии.
 */
export const groupForDispatch = (
  batch: readonly OutboxMessage[],
  coalescing: OutboxCoalescingOptions | null,
): OutboxDelivery[] => {
  const deliveries: Array<{ payload: unknown; messages: OutboxMessage[]; first: OutboxMessage }> = [];
  const byKey = new Map<string, { payload: unknown; messages: OutboxMessage[]; first: OutboxMessage }>();

  for (const message of batch) {
    const rule = coalescing?.rules[message.eventType];
    if (rule === undefined) {
      deliveries.push({ payload: message.payload, messages: [message], first: message });
      continue;
    }
    const key = coalescingKey(message.eventType, message.aggregateId);
    const group = byKey.get(key);
    if (group === undefined) {
      const created = { payload: message.payload, messages: [message], first: message };
      byKey.set(key, created);
      deliveries.push(created);
      continue;
    }
    group.payload = rule.merge(group.payload, message.payload);
    group.messages.push(message);
  }

  return deliveries.map(({ payload, messages, first }) => ({
    eventType: first.eventType,
    aggregateType: first.aggregateType,
    aggregateId: first.aggregateId,
    payload,
    messages,
    headers: first.headers ?? {},
    traceparent: first.headers?.traceparent ?? null,
  }));
};
