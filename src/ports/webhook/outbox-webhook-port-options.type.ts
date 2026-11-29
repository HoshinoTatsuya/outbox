import type { OutboxDelivery } from '../../types/outbox-delivery.type';
import type { OutboxWebhookFetch } from './outbox-webhook-fetch.type';

/** Settings of the HTTP webhook delivery port. */
export interface OutboxWebhookPortOptions {
  /** The caller's `fetch`, with its agent, proxy and address protection. */
  readonly fetch: OutboxWebhookFetch;
  /** The URL: one, or one per request. */
  readonly url: string | ((delivery: OutboxDelivery) => string);
  /** Custom request headers (a signature, authorization). */
  readonly headers?: (delivery: OutboxDelivery, body: string) => Record<string, string>;
  /** Body; by default id, type, aggregate and payload. */
  readonly body?: (delivery: OutboxDelivery) => unknown;
  /** 409 means "already exists", the goal is reached. By default, a final refusal. */
  readonly conflictIsDelivered?: boolean;
}
