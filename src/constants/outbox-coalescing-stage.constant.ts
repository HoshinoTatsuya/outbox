import { deepFreeze } from '../deep-freeze';

/** Where events were coalesced: the `stage` label of the coalescing counter (`OutboxMetrics.coalesced`). */
export const OUTBOX_COALESCING_STAGE = {
  /** On write: the event merged into the open window of its key. */
  enqueue: 'enqueue',
  /** On delivery: events of one key in a batch went out as one request. */
  dispatch: 'dispatch',
} as const;

deepFreeze(OUTBOX_COALESCING_STAGE);
