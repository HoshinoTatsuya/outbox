import { sql } from 'drizzle-orm';

/** Фрагменты SQL и тексты хранилища, общие для его запросов. */
export const OUTBOX_STORE_SQL = {
  /**
   * С какого момента PENDING доставляемо (см. `OutboxBacklogStats`). Признак «ни
   * разу не отправлялось» — ноль попыток И пустая причина: отсрочка backpressure
   * попытку не тратит, но причину пишет и срок сдвигает.
   */
  waitingSince: sql.raw(
    'CASE WHEN attempts = 0 AND last_error IS NULL THEN next_attempt_at ELSE created_at END',
  ),
  /** Причина DEAD у события, чьи доставки раз за разом не доходили до отметки. */
  retiredStuckReason:
    'доставка ни разу не дошла до отметки: попытки и срок жизни исчерпаны перехватами ' +
    '(процесс падал на этом событии или проход длиннее окна перехвата)',
} as const;
