import type { NewOutboxMessage } from '../types/new-outbox-message.type';

/** Входящие события одного ключа слияния, сведённые в памяти до первого запроса. */
export interface OutboxCoalescingGroup {
  readonly message: NewOutboxMessage;
  payload: unknown;
  /** Слитый payload, проверенный `outboxPayloadJson` (NUL, суррогаты, потолок). */
  payloadJson: string;
  notBefore: Date;
  readonly headers: string | null;
  /** Наибольший `maxAttempts` слитых (по умолчанию — из настройки). */
  maxAttempts: number;
  /** Сколько событий влито в первое. */
  mergedIn: number;
}
