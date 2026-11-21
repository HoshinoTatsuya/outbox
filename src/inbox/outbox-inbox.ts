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
 * Inbox — парная таблица идемпотентного получателя. Доставка outbox — at least
 * once: повтор приходит, когда отметка не прошла, проход длиннее окна
 * перехвата или релей остановлен посреди прохода. Без inbox дедупликацию
 * пишет каждый получатель сам.
 *
 * `once` пишет строку `(consumer, message_id)` и запускает обработку В ТОЙ ЖЕ
 * транзакции получателя: обработка упала — откатилась и строка, повтор
 * обработает заново; прошла — повтор найдёт строку и обработку пропустит. Два
 * одновременных повтора одного сообщения: второй INSERT ждёт COMMIT первого на
 * уникальном ключе и получает «уже было» — обработка ровно одна.
 *
 * Это не exactly-once доставки, а exactly-once ЭФФЕКТА в базе получателя:
 * побочные действия вне её (письмо, HTTP) остаются at least once.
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
   * Обработать сообщение один раз для получателя `consumer`. `tx` — транзакция
   * получателя (корневая база — отказ: без транзакции строка inbox и эффект
   * обработки не атомарны). `messageId` — id события outbox (`message.id`) или
   * любой стабильный ключ сообщения.
   */
  public async once<T>(
    tx: OutboxTransaction,
    consumer: string,
    messageId: string,
    handle: () => Promise<T>,
    now: Date = new Date(),
  ): Promise<OutboxInboxOutcome<T>> {
    if (typeof (tx as { rollback?: unknown } | null)?.rollback !== 'function') {
      throw new TypeError('outbox.inbox: нужна ТРАНЗАКЦИЯ получателя, а получена база без rollback()');
    }
    OutboxInbox._keys('outbox.inbox.once', consumer, messageId);
    const inserted = await runOutboxQuery(
      'inbox',
      tx,
      sql`INSERT INTO ${this._table} (consumer, message_id, processed_at)
          VALUES (${consumer}, ${messageId}, ${now})
          ON CONFLICT (consumer, message_id) DO NOTHING`,
    );
    // Число строк — строго: «не знаю» (исполнитель без rowCount) прочиталось
    // бы как «уже было», и обработка пропускалась бы молча.
    if (outboxAffectedRows('inbox', inserted) === 0) {
      return { processed: false };
    }
    return { processed: true, result: await handle() };
  }

  /** Обработано ли сообщение получателем (вне транзакции обработки — только для разбора). Ключи — как у `once`. */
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
   * Удалить отметки старше `before` — до `limit` строк. Срок хранения обязан
   * быть больше худшего срока повторной доставки (у outbox — `deadAfterMs` плюс
   * ручная переигровка DEAD): отметка, удалённая раньше повтора, пропустит его.
   * Строки — `FOR UPDATE SKIP LOCKED`: прунинг нескольких реплик не ждёт строк
   * друг друга и не сцепляется в deadlock.
   */
  public async prune(before: Date, limit = 5_000): Promise<number> {
    if (!Number.isInteger(limit) || limit < 1 || limit > POSTGRES_LIMIT.int4Max) {
      throw new RangeError(`outbox.inbox.prune: limit — целое ≥ 1, получено ${outboxValueText(limit)}`);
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

  /** Ключи inbox — непустые строки до длины колонки, без NUL; отказ до запроса. */
  private static _keys(method: string, consumer: unknown, messageId: unknown): void {
    outboxTextField(method, 'consumer', consumer, OUTBOX_COLUMN_LENGTH.inboxKey, 1);
    outboxTextField(method, 'messageId', messageId, OUTBOX_COLUMN_LENGTH.inboxKey, 1);
  }
}
