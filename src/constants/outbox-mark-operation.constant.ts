import { deepFreeze } from '../deep-freeze';

/**
 * Отметка прохода релея — метка `operation` счётчика отметок, не нашедших
 * строку в своём захвате (`OutboxMetrics.staleMarks`).
 */
export const OUTBOX_MARK_OPERATION = {
  published: 'published',
  failed: 'failed',
  deferred: 'deferred',
  rejected: 'rejected',
} as const;

deepFreeze(OUTBOX_MARK_OPERATION);
