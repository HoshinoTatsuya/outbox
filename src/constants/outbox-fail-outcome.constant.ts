import { deepFreeze } from '../deep-freeze';

/** How a failure mark ended (`OutboxStore.markFailed`). */
export const OUTBOX_FAIL_OUTCOME = {
  /** PENDING with backoff. */
  retry: 'retry',
  /** DEAD: both attempts and lifetime are exhausted. */
  dead: 'dead',
  /** The row is no longer in our claim: untouched. */
  stale: 'stale',
} as const;

deepFreeze(OUTBOX_FAIL_OUTCOME);
