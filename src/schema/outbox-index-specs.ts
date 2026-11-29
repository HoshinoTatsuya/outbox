import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { outboxIndexNames } from './outbox-index-names';
import type { OutboxIndexSpec } from './outbox-index-spec.type';
import type { OutboxTableOptions } from './outbox-table-options.type';

/**
 * Table indexes: ONE list for the drizzle schema, DDL and the database check
 * (`OutboxStore.checkIndexes`): three places that would otherwise drift apart one
 * by one. Optional indexes exist when their name is set: the coalescing window index
 * (the `coalescing` option), the order within an aggregate (`ordering`) and fairness
 * (`fairness`).
 */
export const outboxIndexSpecs = (
  options: Pick<OutboxTableOptions, 'name' | 'indexNames'>,
): OutboxIndexSpec[] => {
  const names = outboxIndexNames(options);
  // Rows the claim can still take: the partial claim indexes cover them.
  const CLAIMABLE = [OUTBOX_STATUS.pending, OUTBOX_STATUS.dispatching] as const;
  const specs: OutboxIndexSpec[] = [
    {
      key: 'statusNextAttempt',
      name: names.statusNextAttempt,
      columns: ['status', 'next_attempt_at'],
      statuses: null,
    },
    {
      key: 'statusPublishedAt',
      name: names.statusPublishedAt,
      columns: ['status', 'published_at'],
      statuses: null,
    },
    { key: 'claimOrder', name: names.claimOrder, columns: ['created_at', 'id'], statuses: CLAIMABLE },
  ];
  if (names.aggregateEvent !== null) {
    specs.push({
      key: 'aggregateEvent',
      name: names.aggregateEvent,
      columns: ['aggregate_id', 'event_type'],
      statuses: null,
    });
  }
  if (names.aggregateOrder !== null) {
    specs.push({
      key: 'aggregateOrder',
      name: names.aggregateOrder,
      columns: ['aggregate_type', 'aggregate_id', 'created_at', 'id'],
      statuses: CLAIMABLE,
    });
  }
  if (names.fairness !== null) {
    specs.push({
      key: 'fairness',
      name: names.fairness,
      columns: ['aggregate_type', 'created_at', 'id'],
      statuses: CLAIMABLE,
    });
  }
  return specs;
};
