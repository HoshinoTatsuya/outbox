/**
 * The database cleanup horizon as outbox sees it (`OutboxStore.horizon`). A long
 * transaction of ANY client of the database (a report, `idle in transaction`, a replica with
 * `hot_standby_feedback`, a long `pg_dump`) does not let VACUUM remove dead
 * versions, and every event leaves them in the head of the claim index: measured, 158
 * thousand buffers per EMPTY claim versus one without a holder.
 */
export interface OutboxHorizon {
  /** Horizon age in transactions (`age(backend_xmin)` of the oldest holder); `null` means no holders. */
  readonly xminAgeXids: number | null;
  /**
   * How long the holder has held the horizon, ms (from the start of its transaction); `null`
   * means no holders or the time is not visible (another role without `pg_read_all_stats`,
   * a replication slot).
   */
  readonly xminAgeMs: number | null;
  /**
   * Who holds it: a session of this database or a physical walsender (no database,
   * `hot_standby_feedback`), a replication slot or a prepared transaction of this database. Other
   * processes without a database (a client backend still starting) and prepared transactions of
   * other databases do not hold the horizon of this database. A slot counts by its `xmin`, and by its
   * `catalog_xmin` too when the outbox table has `user_catalog_table = true` under logical decoding; an
   * invalidated slot holds nothing (read per version: `invalidation_reason` on 17+, `conflicting` of a logical
   * slot and `wal_status = 'lost'` of a physical one on 16, `wal_status = 'lost'` with no `restart_lsn` on 15).
   */
  readonly holder: {
    readonly source: 'backend' | 'replication-slot' | 'prepared-transaction';
    readonly pid: number | null;
    /** Session state (`idle in transaction` and so on); `null` means not visible or not a session. */
    readonly state: string | null;
    /** `application_name` of the session, the slot name or the gid of the prepared transaction. */
    readonly name: string | null;
  } | null;
  /**
   * Buffers per pass over the claim index head up to the first live row (EXPLAIN
   * ANALYZE of the same order as the claim). Grows with dead versions: this
   * is the cost of the empty claim of every replica on every poll.
   */
  readonly claimHeadBuffers: number;
}
