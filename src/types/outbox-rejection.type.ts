import type { OutboxMessage } from './outbox-message.type';

/** The receiver's final refusal of an event and its reason. */
export interface OutboxRejection {
  readonly message: OutboxMessage;
  readonly reason: string;
}
