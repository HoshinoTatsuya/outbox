/**
 * Горизонт очистки базы глазами outbox (`OutboxStore.horizon`). Длинная
 * транзакция ЛЮБОГО клиента базы (отчёт, `idle in transaction`, реплика с
 * `hot_standby_feedback`, долгий `pg_dump`) не даёт VACUUM убрать мёртвые
 * версии, а каждое событие оставляет их в голове индекса захвата: замер — 158
 * тыс. буферов на ПУСТОЙ захват против одного без держателя.
 */
export interface OutboxHorizon {
  /** Возраст горизонта в транзакциях (`age(backend_xmin)` старейшего держателя); `null` — держателей нет. */
  readonly xminAgeXids: number | null;
  /**
   * Сколько держатель держит горизонт, мс (от начала его транзакции); `null` —
   * держателей нет или время не видно (чужая роль без `pg_read_all_stats`,
   * слот репликации).
   */
  readonly xminAgeMs: number | null;
  /** Кто держит: сессия, слот репликации или подготовленная транзакция. */
  readonly holder: {
    readonly source: 'backend' | 'replication-slot' | 'prepared-transaction';
    readonly pid: number | null;
    /** Состояние сессии (`idle in transaction` и т. п.); `null` — не видно или не сессия. */
    readonly state: string | null;
    /** `application_name` сессии, имя слота или gid подготовленной транзакции. */
    readonly name: string | null;
  } | null;
  /**
   * Буферов на проход головы индекса захвата до первой живой строки (EXPLAIN
   * ANALYZE того же порядка, что у захвата). Растёт с мёртвыми версиями — это
   * и есть цена пустого захвата каждой реплики на каждом опросе.
   */
  readonly claimHeadBuffers: number;
}
