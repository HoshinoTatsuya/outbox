import { deepFreeze } from '../deep-freeze';

/** Delivery order (the `ordering` store option). Without the option there is no per-key order. */
export const OUTBOX_ORDERING = {
  /**
   * FIFO per aggregate (`aggregate_type` + `aggregate_id`): the claim takes only the
   * OLDEST undelivered event of an aggregate, and while it is being delivered or
   * retried, the following ones wait. Needs the `indexNames.aggregateOrder` index. DEAD and
   * REJECTED do not hold the aggregate queue: the next event goes after them.
   */
  aggregate: 'aggregate',
} as const;

deepFreeze(OUTBOX_ORDERING);
