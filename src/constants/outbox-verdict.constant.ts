import { deepFreeze } from '../deep-freeze';

/**
 * The verdict on a failed delivery (`OutboxClassifier`): what to do with the event.
 */
export const OUTBOX_VERDICT = {
  /** A transport or receiver failure: the attempt is spent, retry with backoff. */
  retry: 'retry',
  /**
   * The receiver is overloaded and asks to retry later: the attempt is NOT spent,
   * the event goes back for a pause, the event type is not claimed until it ends.
   */
  defer: 'defer',
  /**
   * The receiver refused for good. With the `rejected` option, status REJECTED
   * at once; without it, like `retry` (without the option there is no status to put it in).
   */
  reject: 'reject',
  /** The target state at the receiver is already reached ("already exists"): delivered. */
  satisfied: 'satisfied',
} as const;

deepFreeze(OUTBOX_VERDICT);
