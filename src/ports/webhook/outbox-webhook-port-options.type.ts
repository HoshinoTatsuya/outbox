import type { OutboxDelivery } from '../../types/outbox-delivery.type';
import type { OutboxWebhookFetch } from './outbox-webhook-fetch.type';

/** Настройки порта доставки HTTP-вебхуком. */
export interface OutboxWebhookPortOptions {
  /** `fetch` вызывающего — с его агентом, прокси и защитой адресов. */
  readonly fetch: OutboxWebhookFetch;
  /** Адрес — один или свой на запрос. */
  readonly url: string | ((delivery: OutboxDelivery) => string);
  /** Свои заголовки запроса (подпись, авторизация). */
  readonly headers?: (delivery: OutboxDelivery, body: string) => Record<string, string>;
  /** Тело; по умолчанию — id, тип, агрегат и payload. */
  readonly body?: (delivery: OutboxDelivery) => unknown;
  /** 409 — «уже есть», цель достигнута. По умолчанию — окончательный отказ. */
  readonly conflictIsDelivered?: boolean;
}
