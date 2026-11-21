import { deepFreeze } from '../deep-freeze';

/** Чем кончилась отметка неудачи (`OutboxStore.markFailed`). */
export const OUTBOX_FAIL_OUTCOME = {
  /** PENDING с backoff. */
  retry: 'retry',
  /** DEAD: исчерпаны и попытки, и срок жизни. */
  dead: 'dead',
  /** Строка уже не в нашем захвате — не тронута. */
  stale: 'stale',
} as const;

deepFreeze(OUTBOX_FAIL_OUTCOME);
