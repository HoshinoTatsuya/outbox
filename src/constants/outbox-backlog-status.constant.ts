import { deepFreeze } from '../deep-freeze';

/** Статус недоставленного события — метка `status` gauge backlog'а. */
export const OUTBOX_BACKLOG_STATUS = {
  pending: 'pending',
  dead: 'dead',
  /**
   * В доставке (захвачено). Растущее число — проходы не доходят до отметок
   * (падение процесса, проход дольше окна перехвата): без ряда это не видно.
   */
  dispatching: 'dispatching',
} as const;

/** Закрытый набор метки `status` gauge backlog'а. */
export const OUTBOX_BACKLOG_STATUSES = [
  OUTBOX_BACKLOG_STATUS.pending,
  OUTBOX_BACKLOG_STATUS.dead,
  OUTBOX_BACKLOG_STATUS.dispatching,
] as const;

deepFreeze(OUTBOX_BACKLOG_STATUS);

deepFreeze(OUTBOX_BACKLOG_STATUSES);
