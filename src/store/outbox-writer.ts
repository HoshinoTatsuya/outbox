import { type SQL, sql } from 'drizzle-orm';

import { OUTBOX_COALESCING_DEFAULTS } from '../constants/outbox-coalescing-defaults.constant';
import { OUTBOX_COALESCING_STAGE } from '../constants/outbox-coalescing-stage.constant';
import { OUTBOX_INSERTED_COLUMNS } from '../constants/outbox-inserted-columns.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import type { NewOutboxMessage } from '../types/new-outbox-message.type';
import type { OutboxCoalescingRule } from '../types/outbox-coalescing-rule.type';
import type { OutboxConfig } from '../types/outbox-config.type';
import type { OutboxEnqueueResult } from '../types/outbox-enqueue-result.type';
import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxMessage } from '../types/outbox-message.type';
import type { OutboxStoreDeps } from '../types/outbox-store-deps.type';
import type { OutboxTransaction } from '../types/outbox-transaction.type';
import { coalescingKey } from './coalescing-key';
import { coalescingLockId } from './coalescing-lock-id';
import { coalescingMemoryKey } from './coalescing-memory-key';
import { decodeOutboxRow, fieldTypes } from './decode-outbox-row';
import { outboxAffectedRows } from './outbox-affected-rows';
import type { OutboxCoalescingGroup as CoalescingGroup } from './outbox-coalescing-group.type';
import { OUTBOX_COLUMNS } from './outbox-columns.constant';
import { outboxPayloadJson } from './outbox-payload-json';
import type { OutboxPrepared } from './outbox-prepared.type';
import { prepareOutboxMessage } from './prepare-outbox-message';
import { runOutboxQuery } from './run-outbox-query';

/**
 * The write path of the outbox store: checking new events, cutting the INSERT by
 * `insertBatchSize` and coalescing by key into an open window (an advisory lock on the
 * key). Writes into the CALLER'S transaction; `OutboxStore.enqueue` is the entry.
 */
export class OutboxWriter {
  public constructor(
    private readonly config: OutboxConfig,
    private readonly _table: SQL,
    private readonly _deps: OutboxStoreDeps,
  ) {}

  public async enqueue(
    tx: OutboxTransaction,
    messages: readonly NewOutboxMessage[],
    now: Date = new Date(),
  ): Promise<OutboxEnqueueResult> {
    // The type already forbids this; the runtime check is for JS, `as any` and an executor
    // assembled by hand. Refused before any query, even on an empty list:
    // it is a call mistake, not a data one.
    if (typeof (tx as { rollback?: unknown } | null)?.rollback !== 'function') {
      throw new TypeError(
        "outbox.enqueue: the caller's TRANSACTION is required (db.transaction(tx => …)), but got a database without rollback(): " +
          'without a transaction the event is not atomic with the record, and the coalescing lock is released at once',
      );
    }
    if (messages.length === 0) {
      return { inserted: 0, merged: 0, duplicates: 0 };
    }
    // All checks come before the first query: an unusable event in the last batch
    // would otherwise fail after the first ones were written. Coalescing events WITHIN a call
    // (merge and the ceiling of the merged payload) is a check too: it happens in memory.
    const ambient = this.config.headers ? this._deps.headers?.() : undefined;
    const prepared = messages.map((message) => prepareOutboxMessage(this.config, message, now, ambient));

    const plain = prepared.filter((item) => this._ruleOf(item.message.eventType) === undefined);
    const anonymous = plain.filter((item) => item.message.id === undefined);
    // A repeated id within a call is like one between calls (ON CONFLICT DO NOTHING):
    // the FIRST event is written.
    const byId = new Map<string, OutboxPrepared>();
    for (const item of plain) {
      const id = item.message.id;
      if (id !== undefined && !byId.has(id)) {
        byId.set(id, item);
      }
    }
    const identified = [...byId.values()];
    const groups = this._groupCoalescing(
      prepared.filter((item) => this._ruleOf(item.message.eventType) !== undefined),
    );

    let written = 0;
    const coalesced = await this._enqueueCoalescing(tx, groups, now, async () => {
      await this._insert(tx, anonymous, now, false);
      written = await this._insert(tx, identified, now, true);
    });
    if (coalesced.merged > 0) {
      this._deps.metrics?.coalesced?.(OUTBOX_COALESCING_STAGE.enqueue, coalesced.merged);
    }
    const inserted = anonymous.length + written + coalesced.inserted;
    if (this.config.notifyChannel !== null && inserted + coalesced.merged > 0) {
      // Goes out on the caller's COMMIT; on rollback there is no notification. Postgres merges
      // identical notifications of one transaction into one.
      await runOutboxQuery('enqueue', tx, sql`SELECT pg_notify(${this.config.notifyChannel}, '')`);
    }
    return {
      inserted,
      merged: coalesced.merged,
      duplicates: plain.length - anonymous.length - written,
    };
  }

  /**
   * Merges incoming events of one key with each other, in memory, before the first
   * query: payload through `merge`, the time is the latest, `maxAttempts` is the
   * largest (a merged event has no fewer attempts than promised to any of the
   * merged ones), headers are the first one's. The key in memory is through NUL (the fields have none:
   * refused before the write), not through the configurable separator: with the separator
   * inside fields different keys would glue together, and an event would be lost.
   */
  private _groupCoalescing(items: readonly OutboxPrepared[]): CoalescingGroup[] {
    const incoming = new Map<string, CoalescingGroup>();
    for (const item of items) {
      const key = coalescingMemoryKey(item.message.eventType, item.message.aggregateId);
      const previous = incoming.get(key);
      if (previous === undefined) {
        incoming.set(key, {
          message: item.message,
          payload: item.message.payload,
          payloadJson: item.payload,
          notBefore: item.notBefore,
          headers: item.headers,
          maxAttempts: item.message.maxAttempts ?? this.config.maxAttempts,
          mergedIn: 0,
        });
      } else {
        previous.payload = this._rule(item.message.eventType).merge(previous.payload, item.message.payload);
        previous.payloadJson = outboxPayloadJson(previous.payload, this.config.maxPayloadBytes);
        previous.notBefore = new Date(Math.max(previous.notBefore.getTime(), item.notBefore.getTime()));
        previous.maxAttempts = Math.max(
          previous.maxAttempts,
          item.message.maxAttempts ?? this.config.maxAttempts,
        );
        previous.mergedIn += 1;
      }
    }
    return [...incoming.values()];
  }

  /**
   * Appends events to the open window of their key, and if there is no window,
   * opens it with a row sent after `quietMs`.
   *
   * An open window is a PENDING of the same key, never sent (zero
   * attempts, no reason) and not yet ripe (`next_attempt_at > now`).
   * A ripe one is not touched: the relay may take it at any moment, and a row under
   * our transaction would make it wait for our COMMIT. One that was already sent is
   * not touched either: its payload already went out.
   *
   * The advisory lock on the key until the end of the transaction is the only thing that makes
   * coalescing correct under parallel writes: without it two transactions of one
   * key do not see each other's uncommitted rows and both open a window.
   * Locks are taken in ONE query in lock id order (ascending
   * number: the order of key strings and the order of hashes do not match, and opposing
   * transactions with shared keys could otherwise deadlock), windows are looked up in batches
   * of `insertBatchSize` keys, merges are written with one UPDATE: N keys are not
   * 2N round trips inside someone else's transaction, but a constant. Writing events is best
   * as the last step of the transaction: the lock is held until COMMIT.
   */
  private async _enqueueCoalescing(
    tx: OutboxExecutor,
    groups: readonly CoalescingGroup[],
    now: Date,
    beforeWrites: () => Promise<void>,
  ): Promise<{ inserted: number; merged: number }> {
    const coalescing = this.config.coalescing;
    if (groups.length === 0 || coalescing === null) {
      await beforeWrites();
      return { inserted: 0, merged: 0 };
    }
    // The separator is only for the lock id (a lock collision is harmless:
    // two keys wait for each other); keys in memory go through NUL.
    const separator = coalescing.keySeparator ?? OUTBOX_COALESCING_DEFAULTS.keySeparator;
    let merged = groups.reduce((sum, group) => sum + group.mergedIn, 0);
    const memoryKey = coalescingMemoryKey;

    const lockIds = [
      ...new Set(
        groups.map((group) =>
          coalescingLockId(coalescingKey(group.message.eventType, group.message.aggregateId, separator)),
        ),
      ),
    ].sort((a, b) => a - b);
    await runOutboxQuery(
      'enqueue',
      tx,
      sql`SELECT count(pg_advisory_xact_lock(${coalescing.lockNamespace}::int4, l.id))
            FROM unnest(${sql.param(lockIds)}::int4[]) WITH ORDINALITY AS l(id, n)`,
    );

    // The oldest open window of the key. Several windows happen only from writes without
    // coalescing: new events merge into the first one, the rest get delivered on their own.
    const windows = new Map<string, OutboxMessage>();
    for (let i = 0; i < groups.length; i += this.config.insertBatchSize) {
      const chunk = groups.slice(i, i + this.config.insertBatchSize);
      const open = await runOutboxQuery(
        'enqueue',
        tx,
        sql`SELECT ${OUTBOX_COLUMNS.list} FROM ${this._table}
             WHERE (event_type, aggregate_id) IN (
                     SELECT * FROM unnest(${sql.param(chunk.map((group) => group.message.eventType))}::varchar[],
                                          ${sql.param(chunk.map((group) => group.message.aggregateId))}::varchar[]))
               AND status = ${OUTBOX_STATUS.pending}
               AND attempts = 0
               AND last_error IS NULL
               AND next_attempt_at > ${now}
             ORDER BY created_at, id`,
      );
      const types = fieldTypes(open);
      for (const row of open.rows as Record<string, unknown>[]) {
        const window = decodeOutboxRow(row, types);
        const key = memoryKey(window.eventType, window.aggregateId);
        if (!windows.has(key)) {
          windows.set(key, window);
        }
      }
    }
    const windowOf = (group: { message: NewOutboxMessage }): OutboxMessage | undefined =>
      windows.get(memoryKey(group.message.eventType, group.message.aggregateId));

    const merges: Array<{ id: string; payload: string; delayMs: number; maxAttempts: number }> = [];
    for (const group of groups) {
      const window = windowOf(group);
      if (window === undefined) {
        continue;
      }
      const rule = this._rule(group.message.eventType);
      // The time moves by quietMs from the last merge, but no further than
      // the ceiling from the window creation and never backwards (replica clocks diverge);
      // `deliverAt` is the lower bound.
      const deadline = window.createdAt.getTime() + rule.maxDelayMs;
      const nextAttemptAt = Math.max(
        window.nextAttemptAt.getTime(),
        Math.min(deadline, now.getTime() + rule.quietMs),
        group.notBefore.getTime(),
      );
      merges.push({
        id: window.id,
        payload: outboxPayloadJson(rule.merge(window.payload, group.payload), this.config.maxPayloadBytes),
        delayMs: nextAttemptAt - now.getTime(),
        maxAttempts: group.maxAttempts,
      });
    }
    // Merging with windows is computed (merge and the payload ceiling are checked) before
    // any write of the call: a failure here leaves no ordinary events written.
    await beforeWrites();

    // A guard in case the window was taken away between SELECT and UPDATE (it ripened and
    // was claimed): then there is nothing to merge into, so we open a new one. RETURNING decides.
    const mergedIds = new Set<string>();
    if (merges.length > 0) {
      const updated = await runOutboxQuery(
        'enqueue',
        tx,
        sql`UPDATE ${this._table} AS t
               SET payload = v.payload::jsonb,
                   next_attempt_at = COALESCE(${now}, t.next_attempt_at) + v.delay_ms * interval '1 millisecond',
                   max_attempts = GREATEST(t.max_attempts, v.max_attempts)
              FROM unnest(${sql.param(merges.map((merge) => merge.id))}::uuid[],
                          ${sql.param(merges.map((merge) => merge.payload))}::text[],
                          ${sql.param(merges.map((merge) => merge.delayMs))}::float8[],
                          ${sql.param(merges.map((merge) => merge.maxAttempts))}::int4[])
                   AS v(id, payload, delay_ms, max_attempts)
             WHERE t.id = v.id AND t.status = ${OUTBOX_STATUS.pending}
               AND t.attempts = 0 AND t.last_error IS NULL
         RETURNING t.id`,
      );
      for (const row of updated.rows as Array<{ id: string }>) {
        mergedIds.add(String(row.id));
      }
    }

    const toInsert: OutboxPrepared[] = [];
    for (const group of groups) {
      const window = windowOf(group);
      if (window !== undefined && mergedIds.has(window.id)) {
        merged += 1;
        continue;
      }
      const rule = this._rule(group.message.eventType);
      toInsert.push({
        message: { ...group.message, maxAttempts: group.maxAttempts },
        payload: group.payloadJson,
        headers: group.headers,
        notBefore: new Date(Math.max(now.getTime() + rule.quietMs, group.notBefore.getTime())),
      });
    }

    await this._insert(tx, toInsert, now, false);
    return { inserted: toInsert.length, merged };
  }

  /**
   * INSERT in batches of `insertBatchSize`. `identified` are events with their own id:
   * `ON CONFLICT (id) DO NOTHING`, the result is how many were written (the rest are repeats).
   */
  private async _insert(
    tx: OutboxExecutor,
    rows: readonly OutboxPrepared[],
    now: Date,
    identified: boolean,
  ): Promise<number> {
    const columns = [
      ...OUTBOX_INSERTED_COLUMNS,
      ...(this.config.headers ? ['headers'] : []),
      ...(identified ? ['id'] : []),
    ];
    let written = 0;
    for (let i = 0; i < rows.length; i += this.config.insertBatchSize) {
      const values = rows.slice(i, i + this.config.insertBatchSize).map(
        ({ message, payload, headers, notBefore }) =>
          sql`(${message.aggregateType}, ${message.aggregateId}, ${message.eventType},
               ${payload}::jsonb, ${OUTBOX_STATUS.pending}, 0,
               ${message.maxAttempts ?? this.config.maxAttempts}, ${notBefore},
               NULL, NULL, NULL, NULL, ${now}${this.config.headers ? sql`, ${headers}::jsonb` : sql``}${
                 identified ? sql`, ${message.id}::uuid` : sql``
})`,
      );
      const result = await runOutboxQuery(
        'enqueue',
        tx,
        sql`INSERT INTO ${this._table} (${sql.raw(columns.join(', '))})
            VALUES ${sql.join(values, sql`, `)}${identified ? sql` ON CONFLICT (id) DO NOTHING` : sql``}`,
      );
      written += identified ? outboxAffectedRows('enqueue', result) : values.length;
    }
    return written;
  }

  private _ruleOf(eventType: string): OutboxCoalescingRule | undefined {
    return this.config.coalescing?.rules[eventType];
  }

  private _rule(eventType: string): OutboxCoalescingRule {
    const rule = this._ruleOf(eventType);
    if (rule === undefined) {
      throw new Error(`outbox: no coalescing rule for ${eventType}`);
    }
    return rule;
  }
}
