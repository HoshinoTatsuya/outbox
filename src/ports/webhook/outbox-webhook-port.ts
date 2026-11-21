import { OutboxDeliveryDeferredError } from '../../errors/outbox-delivery-deferred.error';
import { OutboxDeliveryRejectedError } from '../../errors/outbox-delivery-rejected.error';
import type { OutboxDeliveryPort } from '../../types/outbox-delivery-port.type';
import { outboxDeliveryKey } from '../delivery-key';
import type { OutboxWebhookPortOptions } from './outbox-webhook-port-options.type';
import { readWebhookReason } from './read-webhook-reason';

/**
 * Порт «outbox → HTTP-вебхук»: POST JSON с `Idempotency-Key` = ключ доставки и
 * `traceparent` события. Классификация ответа — по коду:
 *
 *  - 2xx — доставлено; 409 — доставлено с `conflictIsDelivered`;
 *  - 429 и 503 — отсрочка (`OutboxDeliveryDeferredError`): получатель
 *    перегружен, попытка не тратится, тип на паузе;
 *  - 408, 425, прочие 5xx и сетевой отказ — повтор с backoff;
 *  - прочие 4xx — окончательный отказ (`OutboxDeliveryRejectedError`): повтор
 *    вернул бы тот же ответ. Без опции `rejected` хранилища — обычный повтор.
 *
 * Причина отказа — код и начало тела ответа (до 200 знаков): по ней разбирают
 * DEAD. Тело читается всегда (иначе соединение не вернётся в пул агента), но
 * не больше 4 КиБ: остальное обрывается. Свои заголовки заменяют умолчания
 * без учёта регистра.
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
    // Заголовки HTTP не различают регистр: свой `Idempotency-Key` обязан
    // ЗАМЕНИТЬ умолчание, а не уйти вторым заголовком («k, mine» у получателя
    // ломает его дедупликацию). Свои — важнее умолчаний.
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
    // Потолок тела: причине нужно 200 знаков, а не весь ответ получателя.
    const text = await readWebhookReason(response, 4_096);
    const { status } = response;
    if ((status >= 200 && status < 300) || (status === 409 && options.conflictIsDelivered === true)) {
      return;
    }
    const reason = `вебхук ответил ${status}${text.length > 0 ? `: ${text.slice(0, 200)}` : ''}`;
    if (status === 429 || status === 503) {
      throw new OutboxDeliveryDeferredError(reason);
    }
    if (status >= 400 && status < 500 && status !== 408 && status !== 425) {
      throw new OutboxDeliveryRejectedError(reason);
    }
    throw new Error(reason);
  };
};
