import type { NewOutboxMessage } from '../types/new-outbox-message.type';

/** An event after the check: the JSON of the payload and the headers is computed ONCE. */
export interface OutboxPrepared {
  readonly message: NewOutboxMessage;
  readonly payload: string;
  readonly headers: string | null;
  /** Not earlier than this moment: `now` or `deliverAt`, whichever is later. */
  readonly notBefore: Date;
}
