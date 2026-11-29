import { sql } from 'drizzle-orm';

/** SQL fragments and store texts shared by its queries. */
export const OUTBOX_STORE_SQL = {
  /**
   * From which moment a PENDING is deliverable (see `OutboxBacklogStats`). The sign of "never
   * sent" is zero attempts AND an empty reason: a backpressure deferral
   * does not spend an attempt, but writes a reason and moves the deadline.
   */
  waitingSince: sql.raw(
    'CASE WHEN attempts = 0 AND last_error IS NULL THEN next_attempt_at ELSE created_at END',
  ),
  /** The DEAD reason of an event whose deliveries again and again did not reach a mark. */
  retiredStuckReason:
    'delivery never reached a mark: attempts and lifetime were exhausted by reclaims ' +
    '(the process crashed on this event or a pass was longer than the reclaim window)',
} as const;
