/** Итог `OutboxInbox.once`: обработано сейчас (с результатом) или уже было. */
export type OutboxInboxOutcome<T> =
  | { readonly processed: true; readonly result: T }
  | { readonly processed: false };
