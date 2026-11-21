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
 * Путь записи хранилища outbox: проверка новых событий, нарезка INSERT по
 * `insertBatchSize` и слияние по ключу в открытое окно (advisory-блокировка
 * ключа). Пишет в транзакцию ВЫЗЫВАЮЩЕГО; `OutboxStore.enqueue` — вход.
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
    // Тип это уже запрещает; рантайм — для JS, `as any` и исполнителя,
    // собранного руками. Отказ до любого запроса, даже на пустом списке:
    // ошибка вызова, а не данных.
    if (typeof (tx as { rollback?: unknown } | null)?.rollback !== 'function') {
      throw new TypeError(
        'outbox.enqueue: нужна ТРАНЗАКЦИЯ вызывающего (db.transaction(tx => …)), а получена база без rollback(): ' +
          'без транзакции событие не атомарно с записью, а блокировка слияния снимается сразу',
      );
    }
    if (messages.length === 0) {
      return { inserted: 0, merged: 0, duplicates: 0 };
    }
    // Все проверки — до первого запроса: негодное событие в последней пачке
    // иначе отказало бы после записанных первых. Слияние событий ВНУТРИ вызова
    // (merge и потолок слитого payload) — тоже проверка: оно идёт в памяти.
    const ambient = this.config.headers ? this._deps.headers?.() : undefined;
    const prepared = messages.map((message) => prepareOutboxMessage(this.config, message, now, ambient));

    const plain = prepared.filter((item) => this._ruleOf(item.message.eventType) === undefined);
    const anonymous = plain.filter((item) => item.message.id === undefined);
    // Повтор id внутри вызова — как между вызовами (ON CONFLICT DO NOTHING):
    // пишется ПЕРВОЕ событие.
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
      // Уйдёт при COMMIT вызывающего; откат — уведомления нет. Одинаковые
      // уведомления одной транзакции Postgres сливает в одно.
      await runOutboxQuery('enqueue', tx, sql`SELECT pg_notify(${this.config.notifyChannel}, '')`);
    }
    return {
      inserted,
      merged: coalesced.merged,
      duplicates: plain.length - anonymous.length - written,
    };
  }

  /**
   * Сводит входящие события одного ключа между собой — в памяти, до первого
   * запроса: payload — через `merge`, срок — наибольший, `maxAttempts` —
   * наибольший (у слитого события попыток не меньше, чем обещано любому из
   * слитых), заголовки — первого. Ключ в памяти — через NUL (в полях его нет:
   * отказ до записи), а не через настраиваемый разделитель: с разделителем
   * внутри полей разные ключи склеивались бы, и событие терялось.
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
   * Дописывает события в открытое окно своего ключа, а если окна нет —
   * открывает его строкой с отправкой через `quietMs`.
   *
   * Открытое окно — PENDING того же ключа, ни разу не отправленное (ноль
   * попыток, причины нет) и ещё не созревшее (`next_attempt_at > now`).
   * Созревшее не трогаем: его в любой момент может забрать релей, а строка под
   * нашей транзакцией заставила бы его ждать нашего COMMIT. Отправлявшееся —
   * тоже: его payload уже уходил.
   *
   * Advisory-блокировка ключа до конца транзакции — единственное, что делает
   * слияние верным при параллельных записях: без неё две транзакции одного
   * ключа не видят незакоммиченных строк друг друга и обе открывают окно.
   * Блокировки берутся ОДНИМ запросом в порядке id блокировки (по возрастанию
   * числа: порядок строк ключей и порядок хэшей не совпадают, и встречные
   * транзакции с общими ключами иначе могли бы сцепиться), окна ищутся пачками
   * по `insertBatchSize` ключей, слияния пишутся одним UPDATE: N ключей — не
   * 2N раундтрипов внутри чужой транзакции, а константа. Писать события стоит
   * последним шагом транзакции: блокировка держится до COMMIT.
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
    // Разделитель — только для id блокировки (совпадение замков безвредно:
    // два ключа подождут друг друга); ключи в памяти — через NUL.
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

    // Старейшее открытое окно ключа. Несколько окон бывает только от записи без
    // слияния — новые события вливаются в первое, остальные доедут сами.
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
      // Срок сдвигается на quietMs от последнего слияния, но не дальше
      // потолка от создания окна и никогда не назад (часы реплик расходятся);
      // `deliverAt` — нижняя граница.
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
    // Слияние с окнами посчитано (merge и потолок payload проверены) — до
    // любой записи вызова: отказ здесь не оставляет записанных обычных событий.
    await beforeWrites();

    // Guard на случай, если окно увели между SELECT и UPDATE (созрело и
    // захвачено): тогда сливать некуда — открываем новое. Решает RETURNING.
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
   * INSERT пачками по `insertBatchSize`. `identified` — события со своим id:
   * `ON CONFLICT (id) DO NOTHING`, итог — сколько записано (остальные — повторы).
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
      throw new Error(`outbox: нет правила слияния для ${eventType}`);
    }
    return rule;
  }
}
