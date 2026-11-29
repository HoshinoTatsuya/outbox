import { deepFreeze } from '../deep-freeze';

/**
 * Event state: the values of the `status` column (varchar(16)). The values live
 * in the table, so they do not change after a rollout.
 */
export const OUTBOX_STATUS = {
  /** Waiting for delivery (or back after a failure, a deferral, a coalescing window). */
  pending: 'pending',
  /** Claimed by a relay pass; `claimed_by` is the claim token. */
  dispatching: 'dispatching',
  /** Delivered. Removed by pruning after retention. */
  published: 'published',
  /** Attempts and lifetime exhausted: waits for manual triage, pruning does not touch it. */
  dead: 'dead',
  /**
   * The receiver refused for good (the `rejected` option): a retry would return the same
   * answer, there is nothing to triage by hand, so it is removed by pruning together with PUBLISHED.
   */
  rejected: 'rejected',
} as const;

deepFreeze(OUTBOX_STATUS);
