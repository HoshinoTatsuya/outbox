import type { OutboxMessage } from './outbox-message.type';

/**
 * Один запрос доставки. Обычно — одно событие; с опцией `coalescing` — все
 * события одного ключа из батча, слитые правилом: исход запроса разделяют все.
 */
export interface OutboxDelivery {
  readonly eventType: string;
  readonly aggregateType: string;
  readonly aggregateId: string;
  /** Payload события (или слитый payload группы). */
  readonly payload: unknown;
  /** События запроса в порядке `created_at`. */
  readonly messages: readonly OutboxMessage[];
  /** Заголовки первого события запроса (опция `headers`); нет — пустой объект. */
  readonly headers: Readonly<Record<string, string>>;
  /** `traceparent` первого события — родитель трейса доставки; нет — `null`. */
  readonly traceparent: string | null;
}
