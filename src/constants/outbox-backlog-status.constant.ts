import { deepFreeze } from '../deep-freeze';

/** Status of an undelivered event: the `status` label of the backlog gauge. */
export const OUTBOX_BACKLOG_STATUS = {
  pending: 'pending',
  dead: 'dead',
  /**
   * Being delivered (claimed). A growing number means passes do not reach the marks
   * (a process crash, a pass longer than the reclaim window): without the series this is invisible.
   */
  dispatching: 'dispatching',
} as const;

/** The closed set of the `status` label of the backlog gauge. */
export const OUTBOX_BACKLOG_STATUSES = [
  OUTBOX_BACKLOG_STATUS.pending,
  OUTBOX_BACKLOG_STATUS.dead,
  OUTBOX_BACKLOG_STATUS.dispatching,
] as const;

deepFreeze(OUTBOX_BACKLOG_STATUS);

deepFreeze(OUTBOX_BACKLOG_STATUSES);
