import type { NewOutboxMessage } from '../types/new-outbox-message.type';

/** Incoming events of one coalescing key, merged in memory before the first query. */
export interface OutboxCoalescingGroup {
  readonly message: NewOutboxMessage;
  payload: unknown;
  /** The merged payload, checked by `outboxPayloadJson` (NUL, surrogates, ceiling). */
  payloadJson: string;
  notBefore: Date;
  readonly headers: string | null;
  /** The largest `maxAttempts` of the merged ones (by default, from the setting). */
  maxAttempts: number;
  /** How many events were merged into the first one. */
  mergedIn: number;
}
