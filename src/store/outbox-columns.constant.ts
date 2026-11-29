import { sql } from 'drizzle-orm';

/**
 * Event columns in answers as an explicit list, not `*`: a foreign table column
 * does not change the answer. `claimed` is the same columns with the table alias, for
 * RETURNING next to FROM.
 */
export const OUTBOX_COLUMNS = {
  list: sql.raw(
    'id, aggregate_type, aggregate_id, event_type, payload, status, attempts, max_attempts, next_attempt_at, claimed_at, claimed_by, published_at, last_error, created_at',
  ),
  claimed: sql.raw(
    't.id, t.aggregate_type, t.aggregate_id, t.event_type, t.payload, t.status, t.attempts, t.max_attempts, t.next_attempt_at, t.claimed_at, t.claimed_by, t.published_at, t.last_error, t.created_at',
  ),
} as const;
