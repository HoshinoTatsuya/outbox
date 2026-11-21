import type { NewOutboxMessage } from '../types/new-outbox-message.type';

/** Событие после проверки: JSON payload и заголовков посчитаны ОДИН раз. */
export interface OutboxPrepared {
  readonly message: NewOutboxMessage;
  readonly payload: string;
  readonly headers: string | null;
  /** Не раньше этого момента: `now` или `deliverAt`, что позже. */
  readonly notBefore: Date;
}
