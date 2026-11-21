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
 * Хранилище outbox: запись в транзакцию вызывающего, захват, отметки, снимок
 * backlog'а, прунинг. Все запросы — сырой SQL через `execute` (база или
 * транзакция drizzle над node-postgres); схема drizzle хранилищу не нужна.
 *
 * Время — часы ПРОЦЕССА, параметром запроса, и ни одного `now()` сервера:
 * колонки naive-формы хранят стенное время процесса, и `now()` сервера в его
 * зоне сдвинул бы ось на разницу зон. Date уходит драйверу pg местной строкой
 * со смещением: naive-колонка смещение отбрасывает (стенное время процесса),
 * `timestamptz` — учитывает. Обе формы таблицы работают одним SQL.
 *
 * Отметки (`markPublished`, `markFailed`, `markDeferred`, `markRejected`)
 * применяются только к строке В НАШЕМ ЗАХВАТЕ: DISPATCHING И токен захвата
 * события. Опоздавшая реплика, чей батч перехватили, иначе переписала бы итог
 * нового прохода: PUBLISHED обратно в PENDING (ещё одна доставка) или в DEAD
 * (ложный алерт) со счётчиком попыток прошлого захвата.
 */
export class OutboxStore {
  public readonly config: OutboxConfig;

  private readonly _table: SQL;

  private readonly _random: () => number;

  private readonly _writer: OutboxWriter;

  /** Колонки ответа: с `headers`, если таблица их несёт (опция `headers`). */
  private readonly _columns: { readonly list: SQL; readonly claimed: SQL };

  /** Проверка парсера времени драйвера — один раз, до первого захвата (успех кэшируется, отказ — нет). */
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
    // Лениво: ссылка, снятая при создании, не видела бы подмен Math.random.
    this._random = deps.random ?? ((): number => Math.random());
    this._writer = new OutboxWriter(this.config, this._table, deps);
    this._columns = this.config.headers
      ? { list: sql`${OUTBOX_COLUMNS.list}, headers`, claimed: sql`${OUTBOX_COLUMNS.claimed}, t.headers` }
      : OUTBOX_COLUMNS;
  }

  /**
   * Пишет события в ТРАНЗАКЦИЮ ВЫЗЫВАЮЩЕГО — в этом весь смысл паттерна:
   * запись без события и событие без записи невозможны. Бросает при отказе,
   * чтобы транзакция откатилась целиком.
   *
   * INSERT нарезается по `insertBatchSize`: один INSERT на тысячи событий
   * упёрся бы в предел протокола (65 535 параметров) и откатил бы транзакцию
   * вызывающего вместе с его записью. События типов с правилом слияния
   * дописываются в открытое окно своего ключа (`_enqueueCoalescing`).
   *
   * `tx` — транзакция (`OutboxTransaction`): корневая база — отказ до запроса.
   */
  public async enqueue(
    tx: OutboxTransaction,
    messages: readonly NewOutboxMessage[],
    now: Date = new Date(),
  ): Promise<OutboxEnqueueResult> {
    return await this._writer.enqueue(tx, messages, now);
  }

  /**
   * Забирает до `limit` готовых событий: PENDING, чей срок настал, и
   * DISPATCHING, захваченные раньше окна перехвата (реплика умерла между
   * захватом и отметкой). Типы из `excludeEventTypes` (их получатель на паузе
   * backpressure) не забираются ни в одной ветке.
   *
   * Одна инструкция: кандидаты выбираются с `FOR UPDATE SKIP LOCKED` (строку,
   * которую держит другая реплика, пропускаем, а не ждём; строку, изменённую
   * после снимка, Postgres перепроверяет по условию), помечаются DISPATCHING
   * с токеном ЭТОГО захвата и возвращаются. `MATERIALIZED`: подзапрос с LIMIT
   * обязан выполниться один раз — встроенный в план, он мог бы выполниться
   * повторно и захватить больше `limit`.
   *
   * Порядок ответа — `created_at, id` (RETURNING порядка не обещает).
   *
   * Перехват DISPATCHING тратит попытку: доставка, не дошедшая до отметки
   * (процесс упал на этом событии), — тоже попытка. Иначе событие, роняющее
   * процесс, перехватывалось бы бесконечно, не уходя в DEAD.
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
    // До захвата: подменённый парсер времени обнаружился бы только ПОСЛЕ
    // зафиксированного захвата, и весь backlog ушёл бы через перехваты в DEAD.
    await this.checkTimeParser();
    const stuckBefore = new Date(now.getTime() - this.config.reclaimStuckAfterMs);

    // `<> ALL(пустой массив)` истинно: пустой список исключений — без условия,
    // как и задумано (в отличие от `NOT IN ()`, который в SQL невыразим).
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
   * Зависшие доставки, исчерпавшие попытки И срок жизни, — в DEAD, до захвата.
   * Каждый перехват тратит попытку (`claimBatch`), и без этого шага событие,
   * роняющее процесс, крутилось бы по кругу: перехват → падение → перехват.
   * Правило то же, что у `markFailed`: DEAD — когда исчерпаны и попытки, и
   * `deadAfterMs`. Возвращает типы снятых событий (по одному на событие).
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
   * PUBLISHED, `published_at`, причина обнуляется — только у строк в нашем
   * захвате. Возвращает число отмеченных: меньше переданных — часть строк
   * перехватили или уже отметили.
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
   * Неудача: попытка +1 (счётчик — из переданного события, а не из базы),
   * backoff с jitter, PENDING; DEAD — когда исчерпаны И попытки, И срок жизни
   * (`deadAfterMs`; 0 — по одним попыткам).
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
   * `markFailed` для пачки — ОДНОЙ инструкцией: по запросу на событие отметки
   * пачки из 200 отказов шли бы 200 раундтрипами и съедали запас окна
   * перехвата. Исход — по событию, в порядке входа.
   */
  public async markFailedMany(
    items: ReadonlyArray<{ readonly message: OutboxMessage; readonly reason: string }>,
    now: Date = new Date(),
  ): Promise<OutboxFailOutcome[]> {
    const planned = items.map(({ message, reason }) => {
      const attempts = message.attempts + 1;
      // Возраст не определить (created_at не разобрался: -infinity, чужой парсер
      // времени) — попытки решают одни: иначе DEAD недостижим, и событие
      // повторялось бы вечно.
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
   * Получатель попросил повторить позже: PENDING на `delayMs` + jitter БЕЗ траты
   * попытки — перегрузка получателя не поломка, и считать её попыткой значило
   * бы уводить события в DEAD за время обычной перегрузки. `true` — отмечено.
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
   * `markDeferred` для пачки — одной инструкцией; `delayMs` у каждого свой (0 —
   * без паузы, только jitter). `jitter: false` — ровно `delayMs`: событие,
   * прерванное своей остановкой, возвращается в PENDING сразу.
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
      // Infinity дал бы next_attempt_at = infinity — событие навсегда PENDING и
      // невидимо захвату; NaN и отрицательное — отказ изнутри UPDATE.
      if (delayMs !== undefined && !(Number.isFinite(delayMs) && delayMs >= 0)) {
        throw new RangeError(
          `outbox.markDeferred: delayMs — конечное число ≥ 0, получено ${outboxValueText(delayMs)}`,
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
   * Окончательный отказ получателя (опция `rejected`): REJECTED сразу, без
   * backoff; попытка +1, причина своя у каждого события, `published_at` — чтобы
   * событие ушло обычным прунингом. Одна инструкция на весь батч: статус
   * заведён под массовые отказы, цикл дал бы до `batchSize` запросов.
   * Повторившееся в списке событие получает ПЕРВУЮ причину и одну попытку.
   */
  public async markRejected(rejections: readonly OutboxRejection[], now: Date = new Date()): Promise<number> {
    if (!this.config.rejected) {
      throw new OutboxConfigError('rejected', 'markRejected без опции rejected: статуса REJECTED нет');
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
   * Негодные индексы таблицы: нет, INVALID (упавший `CREATE INDEX
   * CONCURRENTLY`) или с тем же именем, но другим определением. Пустой список —
   * всё на месте. Без индекса порядка захвата outbox работает, но каждый опрос
   * сортирует весь готовый backlog, — забытая или недостроенная миграция не
   * видна ничем, кроме медленного захвата. Звать на старте и писать в журнал.
   * `indexNames` — те же, что у `defineOutboxTable`; индексы опций хранилища
   * (`coalescing`, `ordering`, `fairness`) ожидаются всегда, по заданному имени
   * или `<таблица>_aggregate_event_idx` / `_aggregate_order_idx` / `_fairness_idx`.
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

  /** Имена негодных индексов (`checkIndexes`): отсутствующие, INVALID и с чужим определением. */
  public async missingIndexes(indexNames?: OutboxTableOptions['indexNames']): Promise<string[]> {
    return (await this.checkIndexes(indexNames)).map((problem) => problem.name);
  }

  /**
   * Снимок backlog'а одним запросом. WHERE по статусу обязателен, хотя FILTER
   * и без него дал бы те же числа: без него запрос читал бы ВСЮ таблицу,
   * включая доставленные за весь ретеншн, а зовут его раз в опрос на каждой
   * реплике. `groups` — группы типов, у которых нужен свой «ждёт с»
   * (уведомления о застое); пустая группа — отказ.
   */
  public async backlogStats(
    groups: Readonly<Record<string, readonly string[]>> = {},
  ): Promise<OutboxBacklogStats> {
    const names = Object.keys(groups);
    const perGroup = names.map((name, i) => {
      const eventTypes = groups[name] ?? [];
      if (eventTypes.length === 0) {
        throw new OutboxConfigError(`groups[${name}]`, 'пустой список типов');
      }
      const inGroup = sql`status = ${OUTBOX_STATUS.pending} AND event_type = ANY(${sql.param([...eventTypes])}::varchar[])`;
      return sql`, min(${OUTBOX_STORE_SQL.waitingSince}) FILTER (WHERE ${inGroup}) AS ${sql.identifier(`g${i}`)},
                   count(*) FILTER (WHERE ${inGroup})::int AS ${sql.identifier(`n${i}`)}`;
    });

    // DEAD — отдельным запросом по индексу статуса: они копятся до разбора, и
    // в общем запросе со статусами захвата их подсчёт читал кучу целиком
    // (50 тыс. DEAD — Seq Scan и ~2000 буферов на каждом сборе). Отдельно —
    // index-only по `status_next_attempt_idx`, а общий запрос видит только
    // строки захвата.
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
   * Удаляет до `limit` доставленных (PUBLISHED и REJECTED) с `published_at`
   * раньше `cutoff` — ограниченным DELETE, без большой блокировки. DEAD не
   * трогает: они ждут разбора. Возвращает число удалённых (меньше `limit` —
   * удалять больше нечего).
   *
   * Строки выбираются `FOR UPDATE SKIP LOCKED`: прунинг идёт на каждой реплике,
   * и без этого вторая выбирала бы те же строки, ждала COMMIT первой на каждой
   * (а при разном порядке обхода — ловила бы deadlock) и удаляла меньше. Порядка
   * нет намеренно: пропуск занятых строк ожиданий не создаёт, а сортировка по
   * `published_at` читала бы весь хвост доставленных.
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
   * `ANALYZE` таблицы: после всплеска backlog'а статистика устаревает, и
   * планировщик выбирает обход индекса порядка через всю неготовую голову
   * (замер: 3.6 мс против 0.69 со свежей статистикой). Нужны права владельца
   * таблицы (или MAINTAIN в Postgres 17).
   */
  public async analyze(): Promise<void> {
    await runOutboxQuery('analyze', this._db, sql`ANALYZE ${this._table}`);
  }

  /** Горизонт очистки базы и цена головы индекса захвата (`OutboxHorizon`). */
  public async horizon(): Promise<OutboxHorizon> {
    return await readOutboxHorizon(this._db, this._table);
  }

  /** DEAD по фильтру, старейшие первыми, — для разбора. Пустой фильтр — отказ (`OutboxDeadFilter`). */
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
   * DEAD по фильтру — обратно в PENDING с нуля: попытки 0, причины нет, срок —
   * `now`, захвата нет. До `limit` строк за вызов (меньше — больше нечего).
   * Возвращает число возвращённых.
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

  /** DEAD по фильтру — удалить, до `limit` строк за вызов. Возвращает число удалённых. */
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
   * Парсер времени драйвера pg отдаёт Date: время из базы разбирается и
   * сравнивается (срок, перехват, DEAD). Потребитель, переопределивший его
   * (`setTypeParser(1114, s => s)`), получает отказ с причиной ДО первого
   * захвата. Успех запоминается на хранилище, отказ — нет (парсер могут
   * вернуть). Зовёт сам `claimBatch`; на старте — чтобы упасть сразу.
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
            throw new Error(`outbox: время ${column} из базы не разобралось в Date (${String(row[column])})`);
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
   * Есть ли ещё доставленные старше `cutoff` — после запуска прунинга,
   * упёршегося в потолок: «удалено ровно потолок» и «удалено всё» иначе не
   * различить.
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
   * Отметка повторов пачки одной инструкцией — только строки в НАШЕМ захвате
   * (DISPATCHING и токен). Срок — `now + delayMs`: `COALESCE(now, колонка)`
   * выводит тип параметра из колонки, и naive-таблица получает стенное время
   * процесса, а `timestamptz` — момент, как у одиночной отметки. Возвращает id
   * отмеченных.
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
    // NUL Postgres в text не принимает: отметка с ним падала, событие
    // перехватывалось и падало на той же причине — петля без DEAD.
    return reason.replaceAll('\u0000', '').slice(0, this.config.lastErrorMaxLength);
  }

  /**
   * Предел выборки — целое ≥ 0 для ЛЮБОГО значения, пришедшего в рантайме:
   * NaN, отрицательное, дробь, строка, null — отказ, а не «без предела» и не
   * округление (выборка без предела захватила бы или удалила всю таблицу).
   */
  private static _limit(method: string, limit: unknown): number {
    if (
      typeof limit !== 'number' ||
      !Number.isInteger(limit) ||
      limit < 0 ||
      limit > POSTGRES_LIMIT.int4Max
    ) {
      throw new RangeError(
        `outbox.${method}: limit — целое от 0 до ${POSTGRES_LIMIT.int4Max}, получено ${outboxValueText(limit)}`,
      );
    }
    return limit;
  }
}
