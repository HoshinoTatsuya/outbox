import { randomUUID } from 'node:crypto';
import { type SQL, sql } from 'drizzle-orm';
import { outboxBackoffMs } from '../config/outbox-backoff';
import { resolveOutboxConfig } from '../config/resolve-outbox-config';
import { OUTBOX_FAIL_OUTCOME } from '../constants/outbox-fail-outcome.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxValueText } from '../errors/outbox-value-text';
import { outboxIndexSpecs } from '../schema/outbox-index-specs';
import type { OutboxTableOptions } from '../schema/outbox-table-options.type';
import type { NewOutboxMessage } from '../types/new-outbox-message.type';
import type { OutboxBacklogStats } from '../types/outbox-backlog-stats.type';
import type { OutboxConfig } from '../types/outbox-config.type';
import type { OutboxDeadFilter } from '../types/outbox-dead-filter.type';
import type { OutboxEnqueueResult } from '../types/outbox-enqueue-result.type';
import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxFailOutcome } from '../types/outbox-fail-outcome.type';
import type { OutboxHorizon } from '../types/outbox-horizon.type';
import type { OutboxIndexProblem } from '../types/outbox-index-problem.type';
import type { OutboxMessage } from '../types/outbox-message.type';
import type { OutboxOptions } from '../types/outbox-options.type';
import type { OutboxRejection } from '../types/outbox-rejection.type';
import type { OutboxStoreDeps } from '../types/outbox-store-deps.type';
import type { OutboxTransaction } from '../types/outbox-transaction.type';
import { checkOutboxIndexes } from './check-outbox-indexes';
import { decodeOutboxRow, decodeTimestamp, fieldTypes } from './decode-outbox-row';
import { outboxAffectedRows } from './outbox-affected-rows';
import { outboxClaimQuery } from './outbox-claim-query';
import { OUTBOX_COLUMNS } from './outbox-columns.constant';
import { outboxDeadCondition } from './outbox-dead-condition';
import { OUTBOX_STORE_SQL } from './outbox-store-sql.constant';
import { OutboxWriter } from './outbox-writer';
import { readOutboxHorizon } from './read-outbox-horizon';
import { runOutboxQuery } from './run-outbox-query';

/**
 * The outbox store: writing in the caller's transaction, claim, marks, backlog
 * snapshot, pruning. All queries are raw SQL through `execute` (a database or a
 * drizzle transaction over node-postgres); the store does not need a drizzle schema.
 *
 * Time is the PROCESS clock, as a query parameter, and not a single server `now()`:
 * naive-form columns store the wall time of the process, and the server's `now()` in its
 * zone would shift the axis by the zone difference. A Date goes to the pg driver as a local string
 * with an offset: a naive column drops the offset (the wall time of the process),
 * `timestamptz` takes it into account. Both table forms work with one SQL.
 *
 * Marks (`markPublished`, `markFailed`, `markDeferred`, `markRejected`)
 * apply only to a row IN OUR CLAIM: DISPATCHING AND the claim token of the
 * event. A late replica whose batch was reclaimed would otherwise overwrite the result
 * of the new pass: PUBLISHED back to PENDING (one more delivery) or to DEAD
 * (a false alert) with the attempt counter of the previous claim.
 */
export class OutboxStore {
  public readonly config: OutboxConfig;

  private readonly _table: SQL;

  private readonly _random: () => number;

  private readonly _writer: OutboxWriter;

  /** Answer columns: with `headers` if the table carries them (the `headers` option). */
  private readonly _columns: { readonly list: SQL; readonly claimed: SQL };

  /** Driver time parser check: once, before the first claim (success is cached, failure is not). */
  private _timeParserChecked: Promise<void> | null = null;

  public constructor(
    private readonly _db: OutboxExecutor,
    options: OutboxOptions,
    deps: OutboxStoreDeps = {},
  ) {
    this.config = resolveOutboxConfig(options);
    this._table =
      this.config.schema === null
        ? sql`${sql.identifier(this.config.table)}`
        : sql`${sql.identifier(this.config.schema)}.${sql.identifier(this.config.table)}`;
    // Lazily: a reference taken at construction would not see replacements of Math.random.
    this._random = deps.random ?? ((): number => Math.random());
    this._writer = new OutboxWriter(this.config, this._table, deps);
    this._columns = this.config.headers
      ? { list: sql`${OUTBOX_COLUMNS.list}, headers`, claimed: sql`${OUTBOX_COLUMNS.claimed}, t.headers` }
      : OUTBOX_COLUMNS;
  }

  /**
   * Writes events into the CALLER'S TRANSACTION, and that is the whole point of the pattern:
   * a record without an event and an event without a record are impossible. Throws on failure
   * so that the transaction is rolled back entirely.
   *
   * The INSERT is cut by `insertBatchSize`: one INSERT for thousands of events
   * would hit the protocol limit (65,535 parameters) and roll back the transaction
   * of the caller together with its record. Events of types with a coalescing rule
   * are appended to the open window of their key (`_enqueueCoalescing`).
   *
   * `tx` is a transaction (`OutboxTransaction`): the root database is refused before the query.
   */
  public async enqueue(
    tx: OutboxTransaction,
    messages: readonly NewOutboxMessage[],
    now: Date = new Date(),
  ): Promise<OutboxEnqueueResult> {
    return await this._writer.enqueue(tx, messages, now);
  }

  /**
   * Takes up to `limit` ready events: PENDING whose time has come, and
   * DISPATCHING claimed earlier than the reclaim window (a replica died between
   * the claim and the mark). Types from `excludeEventTypes` (their receiver is paused by
   * backpressure) are not taken in any branch.
   *
   * One statement: candidates are chosen with `FOR UPDATE SKIP LOCKED` (a row
   * held by another replica is skipped, not waited for; a row changed
   * after the snapshot is rechecked by Postgres against the condition), marked DISPATCHING
   * with the token of THIS claim and returned. `MATERIALIZED`: the subquery with LIMIT
   * must run once; inlined into the plan, it could run
   * again and claim more than `limit`.
   *
   * The answer order is `created_at, id` (RETURNING does not promise an order).
   *
   * A reclaim of DISPATCHING spends an attempt: a delivery that did not reach a mark
   * (the process crashed on this event) is an attempt too. Otherwise an event that crashes
   * the process would be reclaimed forever without going to DEAD.
   */
  public async claimBatch(
    limit: number = this.config.batchSize,
    now: Date = new Date(),
    excludeEventTypes: readonly string[] = [],
  ): Promise<OutboxMessage[]> {
    const batch = OutboxStore._limit('claimBatch', limit);
    if (batch === 0) {
      return [];
    }
    // Before the claim: a replaced time parser would otherwise be discovered only AFTER
    // a committed claim, and the whole backlog would go through reclaims to DEAD.
    await this.checkTimeParser();
    const stuckBefore = new Date(now.getTime() - this.config.reclaimStuckAfterMs);

    // `<> ALL(empty array)` is true: an empty exclusion list means no condition,
    // as intended (unlike `NOT IN ()`, which cannot be expressed in SQL).
    const result = await runOutboxQuery(
      'claimBatch',
      this._db,
      outboxClaimQuery(this.config, {
        table: this._table,
        returning: this._columns.claimed,
        now,
        stuckBefore,
        token: randomUUID(),
        limit: batch,
        excludeEventTypes,
      }),
    );

    const types = fieldTypes(result);
    return (result.rows as Record<string, unknown>[])
      .map((row) => decodeOutboxRow(row, types))
      .sort(
        (a, b) => a.createdAt.getTime() - b.createdAt.getTime() || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0),
      );
  }

  /**
   * Stuck deliveries that exhausted attempts AND lifetime go to DEAD, before the claim.
   * Each reclaim spends an attempt (`claimBatch`), and without this step an event
   * that crashes the process would go round in a loop: reclaim → crash → reclaim.
   * The rule is the same as in `markFailed`: DEAD when both attempts and
   * `deadAfterMs` are exhausted. Returns the types of the retired events (one per event).
   */
  public async retireStuck(now: Date = new Date(), limit: number = this.config.batchSize): Promise<string[]> {
    const batch = OutboxStore._limit('retireStuck', limit);
    if (batch === 0) {
      return [];
    }
    const stuckBefore = new Date(now.getTime() - this.config.reclaimStuckAfterMs);
    const deadBefore = new Date(now.getTime() - this.config.deadAfterMs);
    const result = await runOutboxQuery(
      'retireStuck',
      this._db,
      sql`WITH stuck AS MATERIALIZED (
            SELECT id FROM ${this._table}
             WHERE status = ${OUTBOX_STATUS.dispatching}
               AND claimed_at <= ${stuckBefore}
               AND attempts + 1 >= max_attempts
               AND created_at <= ${deadBefore}
             ORDER BY created_at, id
             LIMIT ${batch}
             FOR UPDATE SKIP LOCKED
          )
          UPDATE ${this._table} AS t
             SET status = ${OUTBOX_STATUS.dead},
                 attempts = t.attempts + 1,
                 last_error = ${this._reason(OUTBOX_STORE_SQL.retiredStuckReason)}
            FROM stuck
           WHERE t.id = stuck.id
       RETURNING t.event_type`,
    );
    return (result.rows as Array<{ event_type: string }>).map((row) => row.event_type);
  }

  /**
   * PUBLISHED, `published_at`, the reason is cleared, only for rows in our
   * claim. Returns the number marked: fewer than given means some rows
   * were reclaimed or already marked.
   */
  public async markPublished(messages: readonly OutboxMessage[], now: Date = new Date()): Promise<number> {
    const own = messages.filter((message) => message.claimedBy !== null);
    if (own.length === 0) {
      return 0;
    }
    const result = await runOutboxQuery(
      'markPublished',
      this._db,
      sql`UPDATE ${this._table} AS t
             SET status = ${OUTBOX_STATUS.published}, published_at = ${now}, last_error = NULL
            FROM unnest(${sql.param(own.map((m) => m.id))}::uuid[], ${sql.param(own.map((m) => m.claimedBy))}::varchar[]) AS own(id, token)
           WHERE t.id = own.id AND t.claimed_by = own.token AND t.status = ${OUTBOX_STATUS.dispatching}`,
    );
    return outboxAffectedRows('markPublished', result);
  }

  /**
   * Failure: attempt +1 (the counter comes from the given event, not from the database),
   * backoff with jitter, PENDING; DEAD when BOTH attempts AND lifetime are exhausted
   * (`deadAfterMs`; 0 means by attempts alone).
   */
  public async markFailed(
    message: OutboxMessage,
    reason: string,
    now: Date = new Date(),
  ): Promise<OutboxFailOutcome> {
    const [outcome] = await this.markFailedMany([{ message, reason }], now);
    return outcome ?? OUTBOX_FAIL_OUTCOME.stale;
  }

  /**
   * `markFailed` for a batch in ONE statement: with a query per event, the marks
   * of a batch of 200 failures would take 200 round trips and eat the margin of the reclaim
   * window. The outcome is per event, in input order.
   */
  public async markFailedMany(
    items: ReadonlyArray<{ readonly message: OutboxMessage; readonly reason: string }>,
    now: Date = new Date(),
  ): Promise<OutboxFailOutcome[]> {
    const planned = items.map(({ message, reason }) => {
      const attempts = message.attempts + 1;
      // The age cannot be determined (created_at did not parse: -infinity, someone else's time
      // parser): attempts alone decide; otherwise DEAD is unreachable, and the event
      // would repeat forever.
      const age = now.getTime() - message.createdAt.getTime();
      const dead = attempts >= message.maxAttempts && (Number.isNaN(age) || age >= this.config.deadAfterMs);
      return {
        message,
        attempts,
        dead,
        reason: this._reason(reason),
        delayMs: outboxBackoffMs(attempts, this.config, this._random),
      };
    });
    const own = planned.filter(({ message }) => message.claimedBy !== null);
    const marked = await this._markRetries(
      'markFailed',
      own.map((item) => ({
        id: item.message.id,
        token: item.message.claimedBy as string,
        status: item.dead ? OUTBOX_STATUS.dead : OUTBOX_STATUS.pending,
        attempts: item.attempts,
        reason: item.reason,
        delayMs: item.delayMs,
      })),
      now,
    );
    return planned.map((item) =>
      !marked.has(item.message.id) || item.message.claimedBy === null
        ? OUTBOX_FAIL_OUTCOME.stale
        : item.dead
          ? OUTBOX_FAIL_OUTCOME.dead
          : OUTBOX_FAIL_OUTCOME.retry,
    );
  }

  /**
   * The receiver asked to retry later: PENDING for `delayMs` + jitter WITHOUT spending
   * an attempt: receiver overload is not a breakage, and counting it as an attempt would
   * send events to DEAD during an ordinary overload. `true` means marked.
   */
  public async markDeferred(
    message: OutboxMessage,
    reason: string,
    now: Date = new Date(),
    delayMs: number = this.config.backpressureDelayMs,
  ): Promise<boolean> {
    const [done] = await this.markDeferredMany([{ message, reason, delayMs }], now);
    return done ?? false;
  }

  /**
   * `markDeferred` for a batch in one statement; each has its own `delayMs` (0 means
   * no pause, only jitter). `jitter: false` means exactly `delayMs`: an event
   * interrupted by its own stop goes back to PENDING at once.
   */
  public async markDeferredMany(
    items: ReadonlyArray<{
      readonly message: OutboxMessage;
      readonly reason: string;
      readonly delayMs?: number;
      readonly jitter?: boolean;
    }>,
    now: Date = new Date(),
  ): Promise<boolean[]> {
    for (const { delayMs } of items) {
      // Infinity would give next_attempt_at = infinity: the event PENDING forever and
      // invisible to the claim; NaN and negative values fail from inside the UPDATE.
      if (delayMs !== undefined && !(Number.isFinite(delayMs) && delayMs >= 0)) {
        throw new RangeError(
          `outbox.markDeferred: delayMs — expected a finite number ≥ 0, got ${outboxValueText(delayMs)}`,
        );
      }
    }
    const own = items.filter(({ message }) => message.claimedBy !== null);
    const marked = await this._markRetries(
      'markDeferred',
      own.map(({ message, reason, delayMs, jitter }) => ({
        id: message.id,
        token: message.claimedBy as string,
        status: OUTBOX_STATUS.pending,
        attempts: message.attempts,
        reason: this._reason(reason),
        delayMs:
          (delayMs ?? this.config.backpressureDelayMs) +
          (jitter === false ? 0 : Math.floor(this._random() * this.config.backoffBaseMs)),
      })),
      now,
    );
    return items.map(({ message }) => message.claimedBy !== null && marked.has(message.id));
  }

  /**
   * A final refusal by the receiver (the `rejected` option): REJECTED at once, without
   * backoff; attempt +1, each event has its own reason, `published_at` so that
   * the event goes away with ordinary pruning. One statement for the whole batch: the status
   * exists for mass refusals, a loop would give up to `batchSize` queries.
   * An event repeated in the list gets the FIRST reason and one attempt.
   */
  public async markRejected(rejections: readonly OutboxRejection[], now: Date = new Date()): Promise<number> {
    if (!this.config.rejected) {
      throw new OutboxConfigError(
        'rejected',
        'markRejected without the rejected option: there is no REJECTED status',
      );
    }
    const own = rejections.filter((rejection) => rejection.message.claimedBy !== null);
    if (own.length === 0) {
      return 0;
    }
    const result = await runOutboxQuery(
      'markRejected',
      this._db,
      sql`UPDATE ${this._table} AS t
             SET status = ${OUTBOX_STATUS.rejected},
                 attempts = t.attempts + 1,
                 last_error = own.reason,
                 published_at = ${now}
            FROM (
              SELECT DISTINCT ON (id) id, token, reason
                FROM unnest(
                       ${sql.param(own.map((r) => r.message.id))}::uuid[],
                       ${sql.param(own.map((r) => r.message.claimedBy))}::varchar[],
                       ${sql.param(own.map((r) => this._reason(r.reason)))}::text[]
                     ) WITH ORDINALITY AS r(id, token, reason, n)
               ORDER BY id, n
            ) AS own
           WHERE t.id = own.id AND t.claimed_by = own.token AND t.status = ${OUTBOX_STATUS.dispatching}`,
    );
    return outboxAffectedRows('markRejected', result);
  }

  /**
   * Unusable table indexes: missing, INVALID (a failed `CREATE INDEX
   * CONCURRENTLY`) or with the same name but another definition. An empty list means
   * everything is in place. Without the claim order index outbox works, but every poll
   * sorts the whole ready backlog: a forgotten or unfinished migration is not
   * visible by anything except a slow claim. Call it on start and write to the log.
   * `indexNames` are the same as in `defineOutboxTable`; the indexes of store options
   * (`coalescing`, `ordering`, `fairness`) are always expected, by the given name
   * or `<table>_aggregate_event_idx` / `_aggregate_order_idx` / `_fairness_idx`.
   */
  public async checkIndexes(indexNames?: OutboxTableOptions['indexNames']): Promise<OutboxIndexProblem[]> {
    const { table, schema, coalescing, ordering, fairness } = this.config;
    const specs = outboxIndexSpecs({
      name: table,
      indexNames: {
        ...indexNames,
        ...(coalescing !== null && indexNames?.aggregateEvent === undefined
          ? { aggregateEvent: `${table}_aggregate_event_idx` }
          : {}),
        ...(ordering !== null && indexNames?.aggregateOrder === undefined
          ? { aggregateOrder: `${table}_aggregate_order_idx` }
          : {}),
        ...(fairness !== null && indexNames?.fairness === undefined
          ? { fairness: `${table}_fairness_idx` }
          : {}),
      },
    });
    const qualified = schema === null ? `"${table}"` : `"${schema}"."${table}"`;
    return await checkOutboxIndexes(this._db, qualified, specs);
  }

  /** Names of unusable indexes (`checkIndexes`): missing, INVALID and with a foreign definition. */
  public async missingIndexes(indexNames?: OutboxTableOptions['indexNames']): Promise<string[]> {
    return (await this.checkIndexes(indexNames)).map((problem) => problem.name);
  }

  /**
   * A backlog snapshot in one query. The WHERE on status is required, although FILTER
   * would give the same numbers without it: without it the query would read the WHOLE table,
   * including those delivered during the whole retention, and it is called once per poll on every
   * replica. `groups` are type groups that need their own "waiting since"
   * (stall notices); an empty group is refused.
   */
  public async backlogStats(
    groups: Readonly<Record<string, readonly string[]>> = {},
  ): Promise<OutboxBacklogStats> {
    const names = Object.keys(groups);
    const perGroup = names.map((name, i) => {
      const eventTypes = groups[name] ?? [];
      if (eventTypes.length === 0) {
        throw new OutboxConfigError(`groups[${name}]`, 'empty type list');
      }
      const inGroup = sql`status = ${OUTBOX_STATUS.pending} AND event_type = ANY(${sql.param([...eventTypes])}::varchar[])`;
      return sql`, min(${OUTBOX_STORE_SQL.waitingSince}) FILTER (WHERE ${inGroup}) AS ${sql.identifier(`g${i}`)},
                   count(*) FILTER (WHERE ${inGroup})::int AS ${sql.identifier(`n${i}`)}`;
    });

    // DEAD in a separate query by the status index: they pile up until triage, and
    // in the shared query with the claim statuses counting them read the heap entirely
    // (50 thousand DEAD: a Seq Scan and ~2000 buffers on every collection). Separately it is
    // index-only over `status_next_attempt_idx`, and the shared query sees only
    // claim rows.
    const result = await runOutboxQuery(
      'backlogStats',
      this._db,
      sql`SELECT count(*) FILTER (WHERE status = ${OUTBOX_STATUS.pending})::int AS pending,
                 count(*) FILTER (WHERE status = ${OUTBOX_STATUS.dispatching})::int AS dispatching,
                 min(${OUTBOX_STORE_SQL.waitingSince}) FILTER (WHERE status = ${OUTBOX_STATUS.pending}) AS oldest
                 ${sql.join(perGroup)}
            FROM ${this._table}
           WHERE status IN (${OUTBOX_STATUS.pending}, ${OUTBOX_STATUS.dispatching})`,
    );
    const deadResult = await runOutboxQuery(
      'backlogStats',
      this._db,
      sql`SELECT count(*)::int AS dead FROM ${this._table} WHERE status = ${OUTBOX_STATUS.dead}`,
    );
    const types = fieldTypes(result);
    const row = (result.rows[0] ?? {}) as Record<string, unknown>;
    const deadRow = (deadResult.rows[0] ?? {}) as Record<string, unknown>;
    return {
      pending: Number(row.pending ?? 0),
      dead: Number(deadRow.dead ?? 0),
      dispatching: Number(row.dispatching ?? 0),
      oldestPendingAt: decodeTimestamp(row.oldest, types.get('oldest')),
      oldestPendingAtByGroup: Object.fromEntries(
        names.map((name, i) => [name, decodeTimestamp(row[`g${i}`], types.get(`g${i}`))]),
      ),
      pendingByGroup: Object.fromEntries(names.map((name, i) => [name, Number(row[`n${i}`] ?? 0)])),
    };
  }

  /**
   * Deletes up to `limit` delivered events (PUBLISHED and REJECTED) with `published_at`
   * before `cutoff`, with a bounded DELETE, without a big lock. Does not touch
   * DEAD: they wait for triage. Returns the number deleted (fewer than `limit` means
   * there is nothing more to delete).
   *
   * Rows are taken `FOR UPDATE SKIP LOCKED`: pruning runs on every replica,
   * and without it the second would pick the same rows, wait for the COMMIT of the first on each
   * (and with a different walk order, hit a deadlock) and delete less. There is no order
   * on purpose: skipping locked rows creates no waits, while sorting by
   * `published_at` would read the whole tail of delivered events.
   */
  public async prune(cutoff: Date, limit: number = this.config.pruneBatchSize): Promise<number> {
    const batch = OutboxStore._limit('prune', limit);
    if (batch === 0) {
      return 0;
    }
    const result = await runOutboxQuery(
      'prune',
      this._db,
      sql`WITH doomed AS MATERIALIZED (
            SELECT id FROM ${this._table}
             WHERE status IN (${OUTBOX_STATUS.published}, ${OUTBOX_STATUS.rejected})
               AND published_at < ${cutoff}
             LIMIT ${batch}
             FOR UPDATE SKIP LOCKED
          )
          DELETE FROM ${this._table} AS t USING doomed WHERE t.id = doomed.id`,
    );
    return outboxAffectedRows('prune', result);
  }

  /**
   * `ANALYZE` of the table: after a backlog spike the statistics get stale, and
   * the planner chooses a walk of the order index through the whole not-ready head
   * (measured: 3.6 ms versus 0.69 with fresh statistics). Needs table owner
   * rights (or MAINTAIN in Postgres 17).
   */
  public async analyze(): Promise<void> {
    await runOutboxQuery('analyze', this._db, sql`ANALYZE ${this._table}`);
  }

  /** The database cleanup horizon and the cost of the claim index head (`OutboxHorizon`). */
  public async horizon(): Promise<OutboxHorizon> {
    const { schema, table } = this.config;
    const qualified = schema === null ? `"${table}"` : `"${schema}"."${table}"`;
    return await readOutboxHorizon(this._db, this._table, qualified);
  }

  /** DEAD by filter, oldest first, for triage. An empty filter is refused (`OutboxDeadFilter`). */
  public async deadLetters(
    filter: OutboxDeadFilter,
    limit: number = this.config.batchSize,
  ): Promise<OutboxMessage[]> {
    const condition = outboxDeadCondition(filter);
    const batch = OutboxStore._limit('deadLetters', limit);
    const result = await runOutboxQuery(
      'deadLetters',
      this._db,
      sql`SELECT ${this._columns.list} FROM ${this._table} AS c WHERE ${condition}
           ORDER BY c.created_at, c.id LIMIT ${batch}`,
    );
    const types = fieldTypes(result);
    return (result.rows as Record<string, unknown>[]).map((row) => decodeOutboxRow(row, types));
  }

  /**
   * DEAD by filter back to PENDING from scratch: attempts 0, no reason, the time is
   * `now`, no claim. Up to `limit` rows per call (fewer means there is nothing more).
   * Returns the number returned.
   */
  public async requeueDead(
    filter: OutboxDeadFilter,
    now: Date = new Date(),
    limit: number = this.config.pruneBatchSize,
  ): Promise<number> {
    const condition = outboxDeadCondition(filter);
    const batch = OutboxStore._limit('requeueDead', limit);
    const result = await runOutboxQuery(
      'requeueDead',
      this._db,
      sql`WITH chosen AS MATERIALIZED (
            SELECT c.id FROM ${this._table} AS c WHERE ${condition}
             ORDER BY c.created_at, c.id LIMIT ${batch} FOR UPDATE SKIP LOCKED
          )
          UPDATE ${this._table} AS t
             SET status = ${OUTBOX_STATUS.pending}, attempts = 0, last_error = NULL, next_attempt_at = ${now},
                 claimed_at = NULL, claimed_by = NULL, published_at = NULL
            FROM chosen WHERE t.id = chosen.id`,
    );
    return outboxAffectedRows('requeueDead', result);
  }

  /** DEAD by filter: delete, up to `limit` rows per call. Returns the number deleted. */
  public async deleteDead(
    filter: OutboxDeadFilter,
    limit: number = this.config.pruneBatchSize,
  ): Promise<number> {
    const condition = outboxDeadCondition(filter);
    const batch = OutboxStore._limit('deleteDead', limit);
    const result = await runOutboxQuery(
      'deleteDead',
      this._db,
      sql`WITH chosen AS MATERIALIZED (
            SELECT c.id FROM ${this._table} AS c WHERE ${condition}
             ORDER BY c.created_at, c.id LIMIT ${batch} FOR UPDATE SKIP LOCKED
          )
          DELETE FROM ${this._table} AS t USING chosen WHERE t.id = chosen.id`,
    );
    return outboxAffectedRows('deleteDead', result);
  }

  /**
   * The pg driver time parser returns a Date: time from the database is parsed and
   * compared (the deadline, the reclaim, DEAD). A consumer that overrode it
   * (`setTypeParser(1114, s => s)`) gets a refusal with a reason BEFORE the first
   * claim. Success is remembered on the store, failure is not (the parser may be
   * restored). `claimBatch` calls it itself; on start, to fail at once.
   */
  public async checkTimeParser(): Promise<void> {
    if (this._timeParserChecked === null) {
      this._timeParserChecked = (async () => {
        const result = await runOutboxQuery(
          'checkTimeParser',
          this._db,
          sql`SELECT now()::timestamp AS naive, now() AS zoned`,
        );
        const types = fieldTypes(result);
        const row = (result.rows[0] ?? {}) as Record<string, unknown>;
        for (const column of ['naive', 'zoned']) {
          const value = decodeTimestamp(row[column], types.get(column));
          if (value === null || Number.isNaN(value.getTime())) {
            throw new Error(
              `outbox: time ${column} from the database did not parse into a Date (${String(row[column])})`,
            );
          }
        }
      })().catch((error: unknown) => {
        this._timeParserChecked = null;
        throw error;
      });
    }
    await this._timeParserChecked;
  }

  /**
   * Whether there are more delivered events older than `cutoff`, after a pruning run
   * that hit the ceiling: "deleted exactly the ceiling" and "deleted everything" cannot be told apart
   * otherwise.
   */
  public async hasPrunable(cutoff: Date): Promise<boolean> {
    const result = await runOutboxQuery(
      'prune',
      this._db,
      sql`SELECT 1 FROM ${this._table}
           WHERE status IN (${OUTBOX_STATUS.published}, ${OUTBOX_STATUS.rejected}) AND published_at < ${cutoff}
           LIMIT 1`,
    );
    return result.rows.length > 0;
  }

  /**
   * Marking the retries of a batch in one statement, only rows in OUR claim
   * (DISPATCHING and the token). The time is `now + delayMs`: `COALESCE(now, column)`
   * derives the parameter type from the column, and a naive table gets the wall time of the
   * process, while `timestamptz` gets the moment, as with a single mark. Returns the ids
   * marked.
   */
  private async _markRetries(
    operation: string,
    rows: ReadonlyArray<{
      id: string;
      token: string;
      status: string;
      attempts: number;
      reason: string;
      delayMs: number;
    }>,
    now: Date,
  ): Promise<Set<string>> {
    if (rows.length === 0) {
      return new Set();
    }
    const result = await runOutboxQuery(
      operation,
      this._db,
      sql`UPDATE ${this._table} AS t
             SET status = v.status, attempts = v.attempts, last_error = v.reason,
                 next_attempt_at = COALESCE(${now}, t.next_attempt_at) + v.delay_ms * interval '1 millisecond'
            FROM unnest(
                   ${sql.param(rows.map((row) => row.id))}::uuid[],
                   ${sql.param(rows.map((row) => row.token))}::varchar[],
                   ${sql.param(rows.map((row) => row.status))}::varchar[],
                   ${sql.param(rows.map((row) => row.attempts))}::int4[],
                   ${sql.param(rows.map((row) => row.reason))}::text[],
                   ${sql.param(rows.map((row) => row.delayMs))}::float8[]
                 ) AS v(id, token, status, attempts, reason, delay_ms)
           WHERE t.id = v.id AND t.claimed_by = v.token AND t.status = ${OUTBOX_STATUS.dispatching}
       RETURNING t.id`,
    );
    return new Set((result.rows as Array<{ id: string }>).map((row) => String(row.id)));
  }

  private _reason(reason: string): string {
    // Postgres does not accept NUL in text: a mark with it failed, the event
    // was reclaimed and failed on the same reason: a loop without DEAD.
    return reason.replaceAll('\u0000', '').slice(0, this.config.lastErrorMaxLength);
  }

  /**
   * The selection limit is an integer ≥ 0 for ANY value that came at runtime:
   * NaN, negative, a fraction, a string, null are refused, not "no limit" and not
   * rounded (a selection without a limit would claim or delete the whole table).
   */
  private static _limit(method: string, limit: unknown): number {
    if (
      typeof limit !== 'number' ||
      !Number.isInteger(limit) ||
      limit < 0 ||
      limit > POSTGRES_LIMIT.int4Max
    ) {
      throw new RangeError(
        `outbox.${method}: limit — expected an integer from 0 to ${POSTGRES_LIMIT.int4Max}, got ${outboxValueText(limit)}`,
      );
    }
    return limit;
  }
}
