import { deepFreeze } from '../deep-freeze';

/**
 * A relay pass mark: the `operation` label of the counter of marks that did not find
 * the row in their claim (`OutboxMetrics.staleMarks`).
 */
export const OUTBOX_MARK_OPERATION = {
  published: 'published',
  failed: 'failed',
  deferred: 'deferred',
  rejected: 'rejected',
} as const;

deepFreeze(OUTBOX_MARK_OPERATION);
