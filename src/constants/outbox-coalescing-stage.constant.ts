import { deepFreeze } from '../deep-freeze';

/** Где слились события — метка `stage` счётчика слияний (`OutboxMetrics.coalesced`). */
export const OUTBOX_COALESCING_STAGE = {
  /** При записи: событие влилось в открытое окно своего ключа. */
  enqueue: 'enqueue',
  /** При доставке: события одного ключа в батче ушли одним запросом. */
  dispatch: 'dispatch',
} as const;

deepFreeze(OUTBOX_COALESCING_STAGE);
