/** Result of `OutboxInbox.once`: processed now (with the result) or already processed before. */
export type OutboxInboxOutcome<T> =
  | { readonly processed: true; readonly result: T }
  | { readonly processed: false };
