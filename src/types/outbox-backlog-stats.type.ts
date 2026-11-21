/**
 * Снимок backlog'а. «Ждёт с» — момент, с которого событие доставляемо: у ни
 * разу не отправленного — `next_attempt_at` (окно слияния ждёт НАМЕРЕННО и
 * отставанием не считается), у отправлявшегося (попытка или отказ
 * backpressure) — `created_at` (иначе backoff и пауза сдвигали бы отсчёт вперёд,
 * и лежащий получатель выглядел бы свежей очередью).
 */
export interface OutboxBacklogStats {
  readonly pending: number;
  readonly dead: number;
  /** Захвачено и ещё не отмечено. */
  readonly dispatching: number;
  /** С какого момента ждёт старейшее PENDING; null — PENDING нет. */
  readonly oldestPendingAt: Date | null;
  /** То же по группам типов (`backlogStats(groups)`); у группы без PENDING — null. */
  readonly oldestPendingAtByGroup: Readonly<Record<string, Date | null>>;
  /**
   * Число PENDING по группам типов (`backlogStats(groups)` заполняет всегда).
   * Необязательно для снимков, собранных вручную: без него уведомление о
   * застое несёт `groupPending: null`.
   */
  readonly pendingByGroup?: Readonly<Record<string, number>>;
}
