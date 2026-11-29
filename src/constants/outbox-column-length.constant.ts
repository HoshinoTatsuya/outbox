import { deepFreeze } from '../deep-freeze';

/**
 * Lengths of the string columns of the outbox and inbox tables (`varchar(n)`): ONE list
 * for DDL, the drizzle schema and checks before the write: three places that otherwise
 * would drift apart one by one. A varchar length is in characters (code points), not
 * in bytes and not in UTF-16 units.
 */
export const OUTBOX_COLUMN_LENGTH = {
  aggregateType: 64,
  aggregateId: 128,
  eventType: 64,
  status: 16,
  claimedBy: 64,
  /** `consumer` and `message_id` of the inbox table. */
  inboxKey: 128,
} as const;

deepFreeze(OUTBOX_COLUMN_LENGTH);
