import type { OutboxMessage } from './outbox-message.type';

/**
 * One delivery request. Usually one event; with the `coalescing` option, all
 * events of one key from the batch, merged by the rule: they all share the request outcome.
 */
export interface OutboxDelivery {
  readonly eventType: string;
  readonly aggregateType: string;
  readonly aggregateId: string;
  /** The event payload (or the merged payload of the group). */
  readonly payload: unknown;
  /** Request events in `created_at` order. */
  readonly messages: readonly OutboxMessage[];
  /** Headers of the first event of the request (the `headers` option); none means an empty object. */
  readonly headers: Readonly<Record<string, string>>;
  /** `traceparent` of the first event, the parent of the delivery trace; none means `null`. */
  readonly traceparent: string | null;
}
