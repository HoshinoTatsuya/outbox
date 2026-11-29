import type { OutboxWebhookResponse } from './outbox-webhook-response.type';

/**
 * The caller's `fetch`, structurally (global `fetch`, undici, a wrapper with
 * SSRF protection): the port does not choose an agent and does not go to the network itself.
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
