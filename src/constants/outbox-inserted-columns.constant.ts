/**
 * The columns `enqueue` writes, in VALUES order. `id` is the table DEFAULT;
 * `created_at` is written explicitly with the process clock: the lifetime and the
 * coalescing window ceiling count from it, while DEFAULT `now()` is the clock and zone of the SERVER (for a naive
 * column a different server zone would shift the axis by hours).
 */
export const OUTBOX_INSERTED_COLUMNS = [
  'aggregate_type',
  'aggregate_id',
  'event_type',
  'payload',
  'status',
  'attempts',
  'max_attempts',
  'next_attempt_at',
  'claimed_at',
  'claimed_by',
  'published_at',
  'last_error',
  'created_at',
] as const;
