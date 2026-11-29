import { outboxConstraintName } from './outbox-constraint-name';
import type { OutboxTableOptions } from './outbox-table-options.type';

/**
 * Index names: given ones or `<table>_<columns>_idx`; optional
 * indexes (coalescing window, aggregate order, fairness) do not exist without a name.
 *
 * A name longer than 63 bytes is refused: Postgres silently truncates an identifier, and
 * the check by name would never find the index, and two truncated names
 * of a long table would match: the second index would silently not be created.
 */
export const outboxIndexNames = (
  options: Pick<OutboxTableOptions, 'name' | 'indexNames'>,
): {
  statusNextAttempt: string;
  statusPublishedAt: string;
  claimOrder: string;
  aggregateEvent: string | null;
  aggregateOrder: string | null;
  fairness: string | null;
} => {
  const names = {
    statusNextAttempt: options.indexNames?.statusNextAttempt ?? `${options.name}_status_next_attempt_idx`,
    statusPublishedAt: options.indexNames?.statusPublishedAt ?? `${options.name}_status_published_at_idx`,
    claimOrder: options.indexNames?.claimOrder ?? `${options.name}_claim_order_idx`,
    aggregateEvent: options.indexNames?.aggregateEvent ?? null,
    aggregateOrder: options.indexNames?.aggregateOrder ?? null,
    fairness: options.indexNames?.fairness ?? null,
  };
  for (const [key, name] of Object.entries(names)) {
    if (name !== null) {
      outboxConstraintName(`indexNames.${key}`, name);
    }
  }
  return names;
};
