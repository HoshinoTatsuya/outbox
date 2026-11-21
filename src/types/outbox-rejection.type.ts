import type { OutboxMessage } from './outbox-message.type';

/** Окончательный отказ получателя по событию и его причина. */
export interface OutboxRejection {
  readonly message: OutboxMessage;
  readonly reason: string;
}
