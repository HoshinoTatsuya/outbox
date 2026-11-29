import { type SQL, sql } from 'drizzle-orm';

import { identifier } from '../config/config-identifier';
import { OUTBOX_COLUMN_LENGTH } from '../constants/outbox-column-length.constant';
import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { outboxValueText } from '../errors/outbox-value-text';
import { outboxAffectedRows } from '../store/outbox-affected-rows';
import { outboxTextField } from '../store/outbox-text-field';
import { runOutboxQuery } from '../store/run-outbox-query';
import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxTransaction } from '../types/outbox-transaction.type';
import type { OutboxInboxOptions } from './outbox-inbox-options.type';
import type { OutboxInboxOutcome } from './outbox-inbox-outcome.type';

/**
 * Inbox is the companion table of an idempotent receiver. Outbox delivery is at least
 * once: a repeat comes when a mark failed, a pass was longer than the reclaim
 * window, or the relay was stopped in the middle of a pass. Without inbox every receiver
 * writes deduplication itself.
 *
 * `once` writes the row `(consumer, message_id)` and runs the processing IN THE SAME
 * receiver transaction: if processing failed, the row is rolled back too, and a repeat
 * processes again; if it succeeded, a repeat finds the row and skips processing. Two
 * simultaneous repeats of one message: the second INSERT waits for the COMMIT of the first on
 * the unique key and gets "already processed": exactly one processing.
 *
 * This is not exactly-once delivery, but exactly-once EFFECT in the receiver's database:
 * side effects outside it (an email, HTTP) stay at least once.
 */
export class OutboxInbox {
  private readonly _table: SQL;

  public constructor(
    private readonly _db: OutboxExecutor,
    options: OutboxInboxOptions,
  ) {
    const table = identifier('table', options.table);
    this._table =
      options.schema === undefined
        ? sql`${sql.identifier(table)}`
        : sql`${sql.identifier(identifier('schema', options.schema))}.${sql.identifier(table)}`;
  }

  /**
   * Process a message once for consumer `consumer`. `tx` is the receiver
   * transaction (the root database is refused: without a transaction the inbox row and the
   * processing effect are not atomic). `messageId` is the outbox event id (`message.id`) or
   * any stable message key.
   */
  public async once<T>(
    tx: OutboxTransaction,
    consumer: string,
    messageId: string,
    handle: () => Promise<T>,
    now: Date = new Date(),
  ): Promise<OutboxInboxOutcome<T>> {
    if (typeof (tx as { rollback?: unknown } | null)?.rollback !== 'function') {
      throw new TypeError(
        'outbox.inbox: a receiver TRANSACTION is required, but got a database without rollback()',
      );
    }
    OutboxInbox._keys('outbox.inbox.once', consumer, messageId);
    const inserted = await runOutboxQuery(
      'inbox',
      tx,
      sql`INSERT INTO ${this._table} (consumer, message_id, processed_at)
          VALUES (${consumer}, ${messageId}, ${now})
          ON CONFLICT (consumer, message_id) DO NOTHING`,
    );
    // The row count strictly: "do not know" (an executor without rowCount) would read
    // as "already processed", and processing would be skipped silently.
    if (outboxAffectedRows('inbox', inserted) === 0) {
      return { processed: false };
    }
    return { processed: true, result: await handle() };
  }

  /** Whether the message was processed by the consumer (outside the processing transaction, for triage only). Keys as in `once`. */
  public async seen(consumer: string, messageId: string): Promise<boolean> {
    OutboxInbox._keys('outbox.inbox.seen', consumer, messageId);
    const result = await runOutboxQuery(
      'inbox',
      this._db,
      sql`SELECT 1 FROM ${this._table} WHERE consumer = ${consumer} AND message_id = ${messageId}`,
    );
    return result.rows.length > 0;
  }

  /**
   * Delete marks older than `before`, up to `limit` rows. The retention must
   * be longer than the worst redelivery delay (for outbox, `deadAfterMs` plus
   * a manual DEAD replay): a mark deleted before a repeat lets it through.
   * Rows are taken `FOR UPDATE SKIP LOCKED`: pruning on several replicas does not wait for
   * each other's rows and does not lock into a deadlock.
   */
  public async prune(before: Date, limit = 5_000): Promise<number> {
    if (!Number.isInteger(limit) || limit < 1 || limit > POSTGRES_LIMIT.int4Max) {
      throw new RangeError(
        `outbox.inbox.prune: limit — expected an integer ≥ 1, got ${outboxValueText(limit)}`,
      );
    }
    const result = await runOutboxQuery(
      'inbox',
      this._db,
      sql`WITH doomed AS MATERIALIZED (
            SELECT consumer, message_id FROM ${this._table} WHERE processed_at < ${before} LIMIT ${limit}
               FOR UPDATE SKIP LOCKED
          )
          DELETE FROM ${this._table} AS t USING doomed
           WHERE t.consumer = doomed.consumer AND t.message_id = doomed.message_id`,
    );
    return outboxAffectedRows('inbox', result);
  }

  /** Inbox keys are non-empty strings up to the column length, without NUL; refused before the query. */
  private static _keys(method: string, consumer: unknown, messageId: unknown): void {
    outboxTextField(method, 'consumer', consumer, OUTBOX_COLUMN_LENGTH.inboxKey, 1);
    outboxTextField(method, 'messageId', messageId, OUTBOX_COLUMN_LENGTH.inboxKey, 1);
  }
}
