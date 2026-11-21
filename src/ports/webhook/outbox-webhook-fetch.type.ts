import type { OutboxWebhookResponse } from './outbox-webhook-response.type';

/**
 * `fetch` вызывающего — структурно (глобальный `fetch`, undici, обёртка с
 * защитой от SSRF): порт не выбирает агента и не ходит в сеть сам.
 */
export type OutboxWebhookFetch = (
  url: string,
  init: {
    readonly method: 'POST';
    readonly headers: Record<string, string>;
    readonly body: string;
    readonly signal: AbortSignal;
  },
) => Promise<OutboxWebhookResponse>;
