import { deepFreeze } from '../deep-freeze';

/** Claim fairness (the `fairness` store option). Without the option, strictly by `created_at`. */
export const OUTBOX_FAIRNESS = {
  /**
   * Round robin between `aggregate_type` values (a tenant, an entity type,
   * whatever the consumer writes there): the batch is filled with the first events of each
   * value, then the second ones, and so on. One noisy source with a million events
   * does not delay the others. Needs the `indexNames.fairness` index; the claim
   * cost grows with the number of DIFFERENT values with ready events.
   */
  aggregateType: 'aggregate-type',
} as const;

deepFreeze(OUTBOX_FAIRNESS);
