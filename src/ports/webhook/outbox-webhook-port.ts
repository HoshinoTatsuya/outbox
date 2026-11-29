import { OutboxDeliveryDeferredError } from '../../errors/outbox-delivery-deferred.error';
import { OutboxDeliveryRejectedError } from '../../errors/outbox-delivery-rejected.error';
import type { OutboxDeliveryPort } from '../../types/outbox-delivery-port.type';
import { outboxDeliveryKey } from '../delivery-key';
import type { OutboxWebhookPortOptions } from './outbox-webhook-port-options.type';
import { readWebhookReason } from './read-webhook-reason';

/**
 * The "outbox → HTTP webhook" port: POST JSON with `Idempotency-Key` = the delivery key and
 * the event's `traceparent`. The answer is classified by status code:
 *
 *  - 2xx: delivered; 409: delivered with `conflictIsDelivered`;
 *  - 429 and 503: a deferral (`OutboxDeliveryDeferredError`): the receiver is
 *    overloaded, the attempt is not spent, the type is paused;
 *  - 408, 425, other 5xx and a network failure: a retry with backoff;
 *  - other 4xx: a final refusal (`OutboxDeliveryRejectedError`): a retry
 *    would return the same answer. Without the store `rejected` option, an ordinary retry.
 *
 * The failure reason is the status code and the start of the answer body (up to 200 characters): DEAD is
 * triaged by it. The body is always read (otherwise the connection does not go back to the agent pool), but
 * at most 4 KiB: the rest is cut off. Custom headers replace the defaults
 * case-insensitively.
 */
export const outboxWebhookPort = (options: OutboxWebhookPortOptions): OutboxDeliveryPort => {
  return async (delivery, { signal }) => {
    const key = outboxDeliveryKey(delivery);
    const body = JSON.stringify(
      options.body?.(delivery) ?? {
        id: key,
        eventType: delivery.eventType,
        aggregateType: delivery.aggregateType,
        aggregateId: delivery.aggregateId,
        payload: delivery.payload,
      },
    );
    const trace = Object.fromEntries(
      ['traceparent', 'tracestate'].flatMap((name) => {
        const value = delivery.headers[name];
        return value === undefined ? [] : [[name, value]];
      }),
    );
    const url = typeof options.url === 'function' ? options.url(delivery) : options.url;
    // HTTP headers are case-insensitive: a custom `Idempotency-Key` must
    // REPLACE the default, not go out as a second header ("k, mine" at the receiver
    // breaks its deduplication). Custom ones take precedence over the defaults.
    const headers = new Map<string, [string, string]>();
    for (const [name, value] of Object.entries({
      'content-type': 'application/json',
      'idempotency-key': key,
      ...trace,
    })) {
      headers.set(name.toLowerCase(), [name, value]);
    }
    for (const [name, value] of Object.entries(options.headers?.(delivery, body) ?? {})) {
      headers.set(name.toLowerCase(), [name, value]);
    }
    const response = await options.fetch(url, {
      method: 'POST',
      headers: Object.fromEntries(headers.values()),
      body,
      signal,
    });
    // Body ceiling: the reason needs 200 characters, not the receiver's whole answer.
    const text = await readWebhookReason(response, 4_096);
    const { status } = response;
    if ((status >= 200 && status < 300) || (status === 409 && options.conflictIsDelivered === true)) {
      return;
    }
    const reason = `webhook answered ${status}${text.length > 0 ? `: ${text.slice(0, 200)}` : ''}`;
    if (status === 429 || status === 503) {
      throw new OutboxDeliveryDeferredError(reason);
    }
    if (status >= 400 && status < 500 && status !== 408 && status !== 425) {
      throw new OutboxDeliveryRejectedError(reason);
    }
    throw new Error(reason);
  };
};
