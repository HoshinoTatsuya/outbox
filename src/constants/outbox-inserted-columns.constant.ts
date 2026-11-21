/**
 * Колонки, которые пишет `enqueue`, в порядке VALUES. `id` — DEFAULT таблицы;
 * `created_at` пишется явно часами процесса: от него считаются срок жизни и
 * потолок окна слияния, а DEFAULT `now()` — часы и зона СЕРВЕРА (у naive
 * колонки другая зона сервера сдвинула бы ось на часы).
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
