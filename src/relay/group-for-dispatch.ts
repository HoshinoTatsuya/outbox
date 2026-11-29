import { coalescingKey } from '../store/coalescing-key';
import type { OutboxCoalescingOptions } from '../types/outbox-coalescing-options.type';
import type { OutboxDelivery } from '../types/outbox-delivery.type';
import type { OutboxMessage } from '../types/outbox-message.type';

/**
 * Cuts a batch into requests: events of one key (type + aggregate) of types with a coalescing
 * rule go as one request with the merged payload, the rest one by one. The order
 * of requests follows the first event, the events of a group follow the batch order.
 *
 * Without this, two events of one key would go in parallel, and a receiver
 * that checks "already exists" before its own lock would let both through and create
 * a duplicate; sequential sending would remove the duplicate, but the second request would get
 * "already exists" and lose its data. Several events of a key in a batch happen
 * when an event that came back for a retry joined an open window, or the window
 * closed in the middle of a series.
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
