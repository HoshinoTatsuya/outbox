# @hoshinotatsuya/outbox

[![npm](https://img.shields.io/npm/v/@hoshinotatsuya/outbox.svg)](https://www.npmjs.com/package/@hoshinotatsuya/outbox)
[![CI](https://github.com/HoshinoTatsuya/outbox/actions/workflows/ci.yml/badge.svg)](https://github.com/HoshinoTatsuya/outbox/actions/workflows/ci.yml)

[English version](README.md) · [Changelog](CHANGELOG.md)

[Транзакционный outbox](https://microservices.io/patterns/data/transactional-outbox.html) на Postgres без
привязки к фреймворку — с [drizzle-orm](https://orm.drizzle.team) или с голым
[node-postgres](https://node-postgres.com).

Задача: «обновить базу, потом опубликовать событие» теряет событие, если процесс умер между шагами, а
«опубликовать, потом обновить» публикует события изменений, которые откатились. Outbox пишет событие в таблицу
**в той же транзакции**, что и ваше изменение, а релей потом доставляет его **at least once** через функцию
доставки вызывающего (HTTP, очередь, что угодно).

Что сверх базового паттерна:

| Что | Как |
|---|---|
| запись | `store.enqueue(tx, events)` — только в транзакцию (тип и проверка в рантайме); payload проверяется до первого запроса (JSON, NUL, размер); большой INSERT нарезается по `insertBatchSize` |
| захват | одна инструкция: кандидаты `FOR UPDATE SKIP LOCKED` → `DISPATCHING` с токеном захвата → `RETURNING`; реплик релея сколько угодно |
| досуха | тик — серия проходов подряд, пока пачка полная, в пределах `drainBudgetMs` |
| отметки | `PUBLISHED`/повтор/отсрочка/отказ пишутся только строкам, которые всё ещё в НАШЕМ захвате (статус **и** токен) |
| потолок доставки | `deliveryTimeoutMs` на доставку: сигнал прерывается, проход доставку больше не ждёт |
| перехват | доставка, не дошедшая до отметки (упала реплика), перехватывается через окно, ВЫВЕДЕННОЕ из потолка, и тратит попытку |
| повтор | экспонента с крышкой и jitter; DEAD — когда исчерпаны И `maxAttempts`, И `deadAfterMs` |
| отсрочка | `OutboxDeliveryDeferredError`: попытка не тратится, тип события на паузе |
| опции | FIFO по агрегату, справедливость между типами агрегатов, отложенная и идемпотентная запись, слияние, статус REJECTED, заголовки трассировки, пробуждение по `LISTEN/NOTIFY` |
| эксплуатация | порт метрик, наблюдение застоя с уведомлениями, прунинг, ANALYZE после всплеска, наблюдение горизонта очистки, инструменты DEAD и CLI |
| получатель | `OutboxInbox.once`: эффект в базе получателя ровно один на (получатель, сообщение) |

## Установка

```sh
pnpm add @hoshinotatsuya/outbox drizzle-orm pg
pnpm add -D @types/pg
```

Peer-зависимости: `drizzle-orm >=0.45.2 <0.46 || >=1.0.0-rc.6 <2` (см. [совместимость](#совместимость)),
`pg ^8.18.0`, необязательно `@types/pg >=8.15.0`. `drizzle-orm`
нужен и без базы drizzle: пакет собирает SQL его построителем. Входы: `@hoshinotatsuya/outbox`, `/bullmq`,
`/webhook`, `/pg`; CLI `outbox-dead`. CommonJS с раздельными декларациями для `import` и `require` (работает из
CommonJS и ESM).

## Быстрый старт

<!-- код ниже — examples/quick-start.ts: проходит typecheck и исполняется на Postgres в наборе тестов -->
<!-- example: examples/quick-start.ts -->
```ts
import {
  defineOutboxTable,
  OUTBOX_TIMESTAMP,
  OutboxHandlers,
  OutboxMaintenance,
  OutboxRelay,
  OutboxStore,
  outboxTableSql,
} from '@hoshinotatsuya/outbox';
import { drizzle } from 'drizzle-orm/node-postgres';
import { integer, pgTable, text } from 'drizzle-orm/pg-core';
import type { Pool } from 'pg';

// 1. The table. With drizzle-kit, export it from your schema and let drizzle-kit write the migration;
//    without it, run outboxTableSql(OUTBOX_TABLE) once (it returns the CREATE TABLE/INDEX statements).
export const OUTBOX_TABLE = { name: 'app_outbox_events', timestamps: OUTBOX_TIMESTAMP.zoned } as const;
export const outboxEvents = defineOutboxTable(OUTBOX_TABLE);
export const createOutboxTableSql = outboxTableSql(OUTBOX_TABLE);

export const orders = pgTable('orders', {
  id: text('id').primaryKey(),
  total: integer('total').notNull(),
});

export function createOutbox(pool: Pool, send: (payload: unknown, signal: AbortSignal) => Promise<void>) {
  const db = drizzle({ client: pool });
  const store = new OutboxStore(db, { table: OUTBOX_TABLE.name });

  // 2. Delivery: one handler per event type. Throwing means "retry later" (with backoff, then DEAD).
  const handlers = new OutboxHandlers().register('order.created', async (payload, _delivery, { signal }) => {
    await send(payload, signal); // must be idempotent: delivery is at least once
  });
  const relay = new OutboxRelay({ store, deliver: handlers.deliver });
  const maintenance = new OutboxMaintenance({ store });
  return { db, store, relay, maintenance };
}

type Outbox = ReturnType<typeof createOutbox>;

// 3. Write the event in the SAME transaction as the business row: both are committed or neither is.
export async function placeOrder({ db, store }: Outbox, id: string, total: number): Promise<void> {
  await db.transaction(async (tx) => {
    await tx.insert(orders).values({ id, total });
    await store.enqueue(tx, [
      { aggregateType: 'order', aggregateId: id, eventType: 'order.created', payload: { id, total } },
    ]);
  });
}

// 4. Run the relay and housekeeping; stop them on shutdown.
export async function start({ store, relay, maintenance }: Outbox): Promise<void> {
  for (const problem of await store.checkIndexes()) {
    console.warn(`outbox index ${problem.name}: ${problem.problem} (${problem.detail})`);
  }
  relay.start(2_000); // every tick drains: while batches come back full, the next claim follows at once
  maintenance.start({ backlogIntervalMs: 15_000, pruneIntervalMs: 6 * 60 * 60_000 });
}

export async function stop({ relay, maintenance }: Outbox): Promise<void> {
  await relay.stop({ deadlineMs: 20_000 }); // in-flight deliveries are aborted at the deadline
  await maintenance.stop();
}
```

Это весь цикл: строка события фиксируется или откатывается вместе с заказом, релей её захватывает, зовёт ваш
обработчик и помечает `published`. Реплик релея — сколько угодно: `SKIP LOCKED` не даёт им взять одни строки.
Доставка **обязана быть идемпотентной**: событие может прийти повторно (отметка не дошла до базы, проход дольше
окна перехвата, остановка посреди прохода). Получателю на Postgres —
[`OutboxInbox`](#inbox--идемпотентный-получатель).

`db.transaction` выше — собственная у drizzle. У неё есть пробелы в обработке отказов на оборвавшемся соединении;
`transactionKeepingFailure` из [`@hoshinotatsuya/pg-runtime`](https://github.com/HoshinoTatsuya/pg-runtime) —
замена без переделок (её `tx` `enqueue` принимает).

## API

### `new OutboxStore(db, options, deps?)`

`db` — всё, у чего есть `execute(sql)` с ответом формы `QueryResult` pg: база drizzle над node-postgres или
`pgExecutor(pool)` из `/pg`. drizzle-orm 1.0 типизирует этот ответ как один результат или список результатов (по
одному на оператор); хранилище шлёт один оператор на запрос и отвергает список с `OutboxDatabaseError`. Опции (`OutboxOptions`; умолчания — `OUTBOX_DEFAULTS`):

| Опция | По умолчанию | Что делает |
|---|---|---|
| `table` | обязательна | имя таблицы, `[a-z_][a-z0-9_]*`, ≤ 63 знаков |
| `schema` | `search_path` | схема Postgres таблицы |
| `batchSize` | 200 | событий на захват |
| `drainBudgetMs` | 10 000 | бюджет серии проходов за тик; `0` — один проход |
| `dispatchConcurrency` | 25 | доставок одновременно в проходе |
| `deliveryTimeoutMs` | 20 000 | потолок доставки; исход — повтор |
| `maxAttempts` | 10 | попыток до DEAD (и у события — `maxAttempts` в сообщении) |
| `deadAfterMs` | 86 400 000 (сутки) | минимальный возраст для DEAD; `0` — только по попыткам |
| `backoffBaseMs`, `backoffMultiplier`, `backoffMaxMs` | 5 000, 2, 600 000 | пауза повтора `base × multiplier^n` с крышкой и jitter |
| `backpressureDelayMs` | 30 000 | пауза типа события после отсрочки |
| `reclaimStuckAfterMs` | выводится | возраст, после которого `DISPATCHING` перехватывается: ⌈batchSize / dispatchConcurrency⌉ × deliveryTimeoutMs + большее из волны и `reclaimMarginMs`. Заданное вручную — не меньше прохода с запасом и не больше двух |
| `reclaimMarginMs` | 10 000 | запас окна перехвата |
| `publishedRetentionMs` | 259 200 000 (3 дня) | возраст, после которого PUBLISHED/REJECTED удаляются прунингом |
| `pruneBatchSize`, `pruneMaxBatchesPerRun` | 5 000, 20 | пачка прунинга и потолок запуска |
| `insertBatchSize` | 500 | строк на инструкцию INSERT |
| `lastErrorMaxLength` | 1 000 | длина сохраняемой причины отказа |
| `maxPayloadBytes` | 1 048 576 | потолок размера payload, проверяется до записи |
| `notifyChannel` | — | канал `pg_notify`, уходящий при COMMIT ([пробуждение](#пробуждение-по-listen)) |
| `ordering` | нет | `OUTBOX_ORDERING.aggregate`: FIFO по (`aggregate_type`, `aggregate_id`) |
| `fairness` | нет | `OUTBOX_FAIRNESS.aggregateType`: захват по кругу между значениями `aggregate_type` |
| `headers` | `false` | колонка `headers` (контекст трассировки); таблице нужна та же опция |
| `rejected` | `false` | вердикт `reject` сразу ставит статус REJECTED (без опции — обычный повтор) |
| `coalescing` | — | слияние событий одного ключа ([слияние](#слияние)) |

`deps`: `metrics` (`coalesced`), `random` (источник jitter), `headers()` (заголовки контекста для каждого события,
обычно — внедрение контекста трассировки).

Каждая опция проверяется `resolveOutboxConfig` при создании хранилища: неверное значение — `OutboxConfigError`
(`field`), а не молчаливое умолчание.

Методы: `enqueue(tx, messages)` → `{ inserted, merged, duplicates }` (`OutboxEnqueueResult`);
`checkIndexes(indexNames?)` → `OutboxIndexProblem[]` (`missing`, `invalid` — например, упавший
`CREATE INDEX CONCURRENTLY`, `definition` — не те колонки или предикат); `missingIndexes()`; `backlogStats(groups?)`;
`horizon()`; `prune(cutoff)`; `analyze()`; `deadLetters(filter)`, `requeueDead(filter)`, `deleteDead(filter)`.
Методы захвата и отметок (`claimBatch`, `markPublished`, `markFailedMany`, `markDeferredMany`, `markRejected`,
`retireStuck`) — то, чем пользуется релей.

Сообщение (`NewOutboxMessage`): `aggregateType` (≤ 64 знаков), `aggregateId` (≤ 128), `eventType` (≤ 64; по нему
выбирается обработчик), `payload` (любое JSON-значение), необязательные `maxAttempts`, `id`, `deliverAt`,
`headers`. Негодное поле — `RangeError` до первого запроса.

### `new OutboxRelay(deps)`

`deps`: `store`, `deliver` (`(delivery, { signal }) => Promise<void>` — вернулась: доставлено, бросила: решает
классификатор), необязательные `classify`, `metrics`, `logger` (по умолчанию `console`), `clock`, `wakeup`,
`around`. Методы: `start(pollIntervalMs)`, `stop({ deadlineMs?, marksTimeoutMs = 5000 })` (по дедлайну идущие
доставки прерываются, их события возвращаются в PENDING без траты попытки), `drain()` → `OutboxDrainReport`,
`runOnce()` → `OutboxPassReport`.

`OutboxHandlers` — реестр по типу события, его `deliver` — порт доставки. Повторная регистрация типа — исключение;
тип без обработчика — провал доставки (повтор, затем DEAD), а не потеря.

**Вердикты.** `defaultOutboxClassifier`: `OutboxDeliveryDeferredError` → `defer`, `OutboxDeliveryRejectedError` →
`reject`, прочее → `retry`. Свой `classify(error)` возвращает `OUTBOX_VERDICT`: `retry`, `defer`, `reject` или
`satisfied` (цель уже достигнута, например HTTP 409). Бросок классификатора — `retry`: «не смогли определить» не
может означать «доставлено».

<!-- example: examples/classifier-and-options.ts -->
```ts
import {
  OUTBOX_FAIRNESS,
  OUTBOX_ORDERING,
  OUTBOX_VERDICT,
  OutboxDeliveryDeferredError,
  OutboxDeliveryRejectedError,
  OutboxRelay,
  OutboxStore,
} from '@hoshinotatsuya/outbox';
import type { NodePgDatabase } from 'drizzle-orm/node-postgres';

/** An HTTP-ish failure from your client library. */
class HttpError extends Error {
  public constructor(public readonly status: number) {
    super(`HTTP ${status}`);
  }
}

export function createRelay(
  db: NodePgDatabase,
  send: (payload: unknown, signal: AbortSignal) => Promise<void>,
) {
  const store = new OutboxStore(db, {
    table: 'app_outbox_events',
    deliveryTimeoutMs: 10_000, // per delivery; the relay stops waiting at this ceiling
    maxAttempts: 8,
    deadAfterMs: 6 * 60 * 60_000, // DEAD only when BOTH attempts and age are exhausted
    ordering: OUTBOX_ORDERING.aggregate, // FIFO per aggregate (needs indexNames.aggregateOrder index)
    fairness: OUTBOX_FAIRNESS.aggregateType, // round-robin between aggregate_type values (needs its index)
    rejected: true, // the `reject` verdict moves events to REJECTED at once
  });
  return new OutboxRelay({
    store,
    deliver: async (delivery, { signal }) => {
      try {
        await send(delivery.payload, signal);
      } catch (error) {
        if (error instanceof HttpError && error.status === 429) {
          // Receiver is overloaded: no attempt is spent, the event type pauses for backpressureDelayMs.
          throw new OutboxDeliveryDeferredError('receiver asked to slow down');
        }
        if (error instanceof HttpError && error.status === 422) {
          throw new OutboxDeliveryRejectedError('receiver will never accept this payload');
        }
        throw error; // anything else: retry with backoff
      }
    },
    // Optional: your own verdicts. A throwing classifier means `retry`, never "delivered".
    classify: (error) =>
      error instanceof HttpError && error.status === 409 ? OUTBOX_VERDICT.satisfied : OUTBOX_VERDICT.retry,
  });
}
```

### Отложенная и идемпотентная запись

- `deliverAt` — не доставлять раньше момента (напоминания, таймауты шагов); прошлое — сразу.
- `id` — свой uuid события: событие с уже записанным id второй раз не пишется (`duplicates` в итоге).
  Детерминированный id (uuid v5 от ключа шага) делает безопасным повтор шага после сбоя. Для типов со слиянием —
  отказ.

<!-- example: examples/delayed-and-idempotent.ts -->
```ts
import type { OutboxStore, OutboxTransaction } from '@hoshinotatsuya/outbox';

export async function scheduleReminder(
  store: OutboxStore,
  tx: OutboxTransaction,
  orderId: string,
  stepEventId: string,
): Promise<number> {
  const result = await store.enqueue(tx, [
    {
      aggregateType: 'order',
      aggregateId: orderId,
      eventType: 'order.reminder',
      payload: { orderId },
      deliverAt: new Date(Date.now() + 60 * 60_000), // not before one hour from now
    },
    {
      aggregateType: 'order',
      aggregateId: orderId,
      eventType: 'order.step-done',
      payload: { orderId },
      id: stepEventId, // your own uuid: the same id is never written twice (e.g. a uuid v5 of the step key)
    },
  ]);
  return result.duplicates; // events skipped because their id was already stored
}
```

### Слияние

События одного ключа (тип + `aggregateId`) сливаются при записи в открытое окно (advisory-блокировка ключа держится
до COMMIT — поэтому `enqueue` должен быть последним шагом транзакции) и ещё раз при доставке — в один запрос.
Открытое окно — PENDING того же ключа, ни разу не отправленное и не созревшее. `merge` зовётся на обеих стадиях:
обязан быть ассоциативным и не мутировать аргументы. Таблице нужен индекс `(aggregate_id, event_type)`
(`indexNames.aggregateEvent`).

<!-- example: examples/coalescing.ts -->
```ts
import { OutboxStore } from '@hoshinotatsuya/outbox';
import type { NodePgDatabase } from 'drizzle-orm/node-postgres';

interface InvoiceChange {
  readonly fields: Readonly<Record<string, unknown>>;
}

/** Associative and non-mutating: called both at write time and at delivery time. */
const mergeChanges = (target: unknown, source: unknown): InvoiceChange => ({
  fields: { ...(target as InvoiceChange).fields, ...(source as InvoiceChange).fields },
});

export function createCoalescingStore(db: NodePgDatabase): OutboxStore {
  return new OutboxStore(db, {
    table: 'app_outbox_events',
    coalescing: {
      lockNamespace: 0x0b0c_0001, // first int4 of the advisory lock key; unique per table
      rules: {
        // invoice.updated events of one invoice merge into one delivery: at most once per 10 minutes,
        // never later than one hour after the first change. Needs the indexNames.aggregateEvent index.
        'invoice.updated': { quietMs: 10 * 60_000, maxDelayMs: 60 * 60_000, merge: mergeChanges },
      },
    },
  });
}
```

### Пробуждение по LISTEN

С `notifyChannel` `enqueue` шлёт `pg_notify` в вашей транзакции (уходит при COMMIT, откат его не отправляет), и
`OutboxWakeup` запускает проход сразу — миллисекунды вместо интервала опроса. У слушателя своё выделенное
соединение (из пула нельзя: подписка ушла бы с соединением к чужим запросам); разрыв — переподключение через
`reconnectDelayMs` и один проход после него; `connect` и `LISTEN` ограничены `connectTimeoutMs` (10 с). Через
PgBouncer в transaction mode `LISTEN` не работает: `connect` должен идти к Postgres напрямую.

### Застой, метрики и обслуживание

`OutboxMaintenance({ store, metrics?, stallWatch?, logger?, analyzeOnSurge? })` с `start({ backlogIntervalMs,
pruneIntervalMs })` и `stop({ deadlineMs? })` собирает статистику backlog'а, удаляет PUBLISHED/REJECTED старше
`publishedRetentionMs` (предупреждает об упоре запуска в потолок), делает `ANALYZE` после всплеска backlog'а
(PENDING ≥ 10 000 и ×10 с прошлого; нужны права владельца таблицы или MAINTAIN) и снимает горизонт очистки, если
его кто-то ждёт.

`OutboxStallWatch({ groups, repeatMs, sendTimeoutMs, notify, horizon? })` шлёт одно уведомление на эпизод
(`OUTBOX_STALL_NOTICE`: `stalled`, `recovered`, `dead-letters`, `horizon-held`/`horizon-released`,
`claim-head-bloated`/`claim-head-recovered`). Эпизод отмечается только после ответа `notify` за `sendTimeoutMs`;
отказавшая или промолчавшая отправка повторяется на следующем наблюдении: медленный канал может получить дубль, но
не пропуск.

Порт метрик (`OutboxMetrics`) реализуете вы (prom-client или что угодно): `delivered`, `backlog`,
`oldestPendingAge`, `collected`, необязательные `coalesced`, `staleMarks` (отметки, не нашедшие свой захват, —
признак слишком короткого окна перехвата), `pruned`, `horizon`. Бросающий адаптер метрик или журнал судьбу события
не меняют.

<!-- example: examples/wakeup-and-stall-watch.ts -->
```ts
import {
  type OutboxDeliveryPort,
  OutboxMaintenance,
  OutboxRelay,
  OutboxStallWatch,
  OutboxStore,
  OutboxWakeup,
} from '@hoshinotatsuya/outbox';
import type { NodePgDatabase } from 'drizzle-orm/node-postgres';
import { Client } from 'pg';

export function createLowLatencyOutbox(
  db: NodePgDatabase,
  directUrl: string, // LISTEN needs a direct connection to Postgres, not PgBouncer in transaction mode
  deliver: OutboxDeliveryPort,
  page: (text: string) => Promise<void>,
) {
  const store = new OutboxStore(db, { table: 'app_outbox_events', notifyChannel: 'app_outbox_wake' });
  const wakeup = new OutboxWakeup({
    channel: 'app_outbox_wake',
    connect: async () => {
      const client = new Client({ connectionString: directUrl });
      await client.connect();
      return client;
    },
  });
  const relay = new OutboxRelay({ store, deliver, wakeup });

  const stallWatch = new OutboxStallWatch({
    groups: {
      payments: { eventTypes: ['payment.failed'], lagMs: 30 * 60_000 },
      reports: { eventTypes: ['report.requested'], lagMs: 15 * 60_000 },
    },
    repeatMs: 60 * 60_000,
    sendTimeoutMs: 10_000,
    notify: (notice) => page(`outbox: ${notice.kind}`),
  });
  const maintenance = new OutboxMaintenance({ store, stallWatch });

  relay.start(30_000); // polling is only a safety net now: notifications do not survive a disconnect
  maintenance.start({ backlogIntervalMs: 15_000, pruneIntervalMs: 6 * 60 * 60_000 });
  return { relay, maintenance, wakeup };
}
```

### Inbox — идемпотентный получатель

`OutboxInbox.once(tx, consumer, messageId, handle)` вставляет `(consumer, messageId)` с `ON CONFLICT DO NOTHING` в
транзакции получателя и вызывает `handle`, только если строка новая: `{ processed: true, result }` или
`{ processed: false }`. Обработка упала — откатилась и отметка; два одновременных повтора упорядочиваются на ключе.
Побочные действия вне базы получателя (письмо, HTTP) остаются at least once. `seen(consumer, messageId)` — для
разбора; `prune(before, limit = 5000)` — хранить отметки дольше худшего срока повторной доставки (`deadAfterMs`
плюс ручная переигровка DEAD). Ключи — непустые строки до 128 знаков без NUL, иначе `RangeError`.

<!-- example: examples/inbox.ts -->
```ts
import { defineInboxTable, OUTBOX_TIMESTAMP, OutboxInbox } from '@hoshinotatsuya/outbox';
import type { NodePgDatabase } from 'drizzle-orm/node-postgres';
import { integer, pgTable, text } from 'drizzle-orm/pg-core';

// Receiver side: export the inbox table from your drizzle schema (or use inboxTableSql for raw DDL).
export const inboxTable = defineInboxTable({ name: 'app_inbox', timestamps: OUTBOX_TIMESTAMP.zoned });
export const invoices = pgTable('invoices', {
  orderId: text('order_id').primaryKey(),
  total: integer('total'),
});

export function createReceiver(db: NodePgDatabase) {
  const inbox = new OutboxInbox(db, { table: 'app_inbox' });
  return async (messageId: string, order: { readonly id: string; readonly total: number }) =>
    // The inbox row and the effect commit together: a redelivered message is skipped, a failed one retried.
    db.transaction((tx) =>
      inbox.once(tx, 'billing', messageId, async () => {
        await tx.insert(invoices).values({ orderId: order.id, total: order.total });
      }),
    );
}
```

### Порты доставки: BullMQ и вебхук

Пакет не зависит ни от bullmq, ни от HTTP-клиента: очередь (`add(name, data, opts)`) и `fetch` — ваши.

- **BullMQ** (`/bullmq`): `jobId` = id события (слитый запрос — хэш id его событий), повторная доставка не создаёт
  вторую задачу. Обратная сторона той же дедупликации: проваленная задача, оставленная `removeOnFail`, вернётся
  вместо новой — повторы после передачи в очередь — забота очереди (`attempts`/`backoff`).
- **Вебхук** (`/webhook`): POST JSON с `Idempotency-Key` (тот же ключ) и `traceparent`/`tracestate`; свои
  `headers` заменяют эти умолчания без учёта регистра. 2xx — доставлено; 409 — доставлено с
  `conflictIsDelivered`; 429 и 503 — отсрочка; 408, 425, прочие 5xx и сетевой отказ — повтор; прочие 4xx —
  окончательный отказ. Тело ответа читается до 4 КиБ — для причины отказа.

<!-- example: examples/ports.ts -->
```ts
import { OutboxRelay, type OutboxStore } from '@hoshinotatsuya/outbox';
import { type OutboxBullmqQueue, outboxBullmqPort } from '@hoshinotatsuya/outbox/bullmq';
import { outboxWebhookPort } from '@hoshinotatsuya/outbox/webhook';

// BullMQ: any object with add(name, data, opts) — e.g. `new Queue('events', { connection })` from bullmq.
// jobId = event id, so a redelivery does not create a second job.
export const toQueue = (store: OutboxStore, queue: OutboxBullmqQueue) =>
  new OutboxRelay({ store, deliver: outboxBullmqPort({ queue, jobOptions: () => ({ attempts: 5 }) }) });

// Webhook: POST JSON with Idempotency-Key. 2xx delivered; 429/503 deferred; 408, 425, other 5xx and network
// errors retried; other 4xx rejected. Pass your own fetch (agent, SSRF protection) — global fetch works too.
export const toWebhook = (store: OutboxStore) =>
  new OutboxRelay({
    store,
    deliver: outboxWebhookPort({
      fetch,
      url: 'https://partner.example/hooks/orders',
      conflictIsDelivered: true,
    }),
  });
```

### Без drizzle (`/pg`)

`pgExecutor(pool)` выполняет запросы хранилища через `pool.query`; `withPgTransaction(pool, work)` даёт `work`
транзакцию, которую принимает `enqueue`. `tx.rollback()` — откат и `OutboxPgRollbackError`. Соединение, на котором
не прошёл BEGIN, COMMIT или ROLLBACK, в пул не возвращается; обрыв сервером посреди работы — отказ вызова с ошибкой
сервера, а не падение процесса.

<!-- example: examples/pg-without-drizzle.ts -->
```ts
import { type NewOutboxMessage, OutboxStore } from '@hoshinotatsuya/outbox';
import { pgExecutor, withPgTransaction } from '@hoshinotatsuya/outbox/pg';
import { sql } from 'drizzle-orm';
import type { Pool } from 'pg';

// No drizzle database or schema: the store runs on pool.query. Your own statements in the same
// transaction are a plain string or drizzle's `sql` template (for parameters).
export function createPgOutbox(pool: Pool) {
  const store = new OutboxStore(pgExecutor(pool), { table: 'app_outbox_events' });
  const markShipped = (orderId: string, event: NewOutboxMessage) =>
    withPgTransaction(pool, async (tx) => {
      await tx.execute(sql`UPDATE orders SET shipped = true WHERE id = ${orderId}`);
      await store.enqueue(tx, [event]);
    });
  return { store, markShipped };
}
```

### Разбор DEAD

`deadLetters(filter)`, `requeueDead(filter)` (в PENDING с нулём попыток), `deleteDead(filter)`. Поля фильтра
складываются через И: `eventTypes`, `ids`, `createdFrom`/`createdBefore`, `errorContains`. Пустой фильтр и пустые
списки — отказ: «вернуть одно событие» не должно превращаться в «вернуть всё» из-за пропущенного аргумента; все DEAD —
только `all: true`. Изменения — до `limit` строк за вызов, `SKIP LOCKED`.

<!-- example: examples/dead-letters.ts -->
```ts
import type { OutboxStore } from '@hoshinotatsuya/outbox';

export async function replayTimedOutInvoices(store: OutboxStore, since: Date): Promise<number> {
  // Filters combine with AND; an empty filter is refused (use { all: true } explicitly).
  const dead = await store.deadLetters({ eventTypes: ['invoice.sent'], errorContains: 'timeout' });
  console.log(`DEAD invoice.sent with timeout: ${dead.length}`);
  // Back to PENDING from scratch: attempts 0, no last error. Returns the number of requeued events.
  return await store.requeueDead({
    eventTypes: ['invoice.sent'],
    errorContains: 'timeout',
    createdFrom: since,
  });
}
```

То же из терминала:

```sh
OUTBOX_DATABASE_URL=postgres://… npx outbox-dead list    --table app_outbox_events --type invoice.sent
OUTBOX_DATABASE_URL=postgres://… npx outbox-dead requeue --table app_outbox_events --error timeout        # покажет, что затронет
OUTBOX_DATABASE_URL=postgres://… npx outbox-dead requeue --table app_outbox_events --error timeout --yes  # изменит
```

Адрес — из `OUTBOX_DATABASE_URL` (или `DATABASE_URL`), не аргументом (аргументы видны в списке процессов).
`requeue` и `delete` без `--yes` ничего не меняют. Код выхода: 0 — сделано, 1 — отказ базы, 2 — неверный вызов; всё,
что проверяется без базы (имена, `--limit`, время ISO 8601, фильтр, uuid), проверяется до подключения.

### Таблица

```sql
-- outboxTableSql({ name: 'app_outbox_events', timestamps: OUTBOX_TIMESTAMP.zoned }) возвращает:
CREATE TABLE "app_outbox_events" (
  "id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
  "aggregate_type" varchar(64) NOT NULL,
  "aggregate_id" varchar(128) NOT NULL,
  "event_type" varchar(64) NOT NULL,
  "payload" jsonb NOT NULL,
  "status" varchar(16) DEFAULT 'pending' NOT NULL,
  "attempts" integer DEFAULT 0 NOT NULL,
  "max_attempts" integer DEFAULT 10 NOT NULL,
  "next_attempt_at" timestamp with time zone NOT NULL,
  "claimed_at" timestamp with time zone,
  "claimed_by" varchar(64),
  "published_at" timestamp with time zone,
  "last_error" text,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE INDEX "app_outbox_events_status_next_attempt_idx" ON "app_outbox_events" USING btree ("status","next_attempt_at");
--> statement-breakpoint
CREATE INDEX "app_outbox_events_status_published_at_idx" ON "app_outbox_events" USING btree ("status","published_at");
--> statement-breakpoint
CREATE INDEX "app_outbox_events_claim_order_idx" ON "app_outbox_events" USING btree ("created_at","id") WHERE "status" IN ('pending', 'dispatching');
```

- `defineOutboxTable(options)` — таблица drizzle для вашей схемы (миграцию пишет drizzle-kit);
  `outboxTableSql(options)` — тот же DDL для ручной миграции. `defineInboxTable` / `inboxTableSql` — то же для inbox.
- `timestamps`: `OUTBOX_TIMESTAMP.zoned` (`timestamptz`, рекомендуется) или `.naiveLocal` (`timestamp` без зоны со
  стенным временем процесса — только для существующих таблиц: все процессы обязаны жить в одной `TZ` без летнего
  времени, иначе перехват и сроки сдвигаются на разницу зон).
- Существующая таблица описывается опциями так, чтобы `drizzle-kit generate` не увидел изменений:
  `primaryKeyName`, `idDefault` (`OUTBOX_ID_DEFAULT.genRandomUuid` / `.uuidGenerateV4`), `indexNames`, `schema`,
  `headers`.
- Необязательным частям нужны свои индексы: `ordering` → `indexNames.aggregateOrder`, `fairness` →
  `indexNames.fairness`, `coalescing` → `indexNames.aggregateEvent`. На живой таблице — `CREATE INDEX CONCURRENTLY`
  (вне транзакции).
- Время берётся с часов **процесса** и передаётся параметром (ни одного `now()` сервера).
- На старте — `store.checkIndexes()`: забытая или упавшая миграция индекса иначе видна только по медленному захвату.

### Константы, ошибки и типы

Константы (заморожены глубоко): `OUTBOX_DEFAULTS`, `OUTBOX_STATUS`, `OUTBOX_VERDICT`, `OUTBOX_ORDERING`,
`OUTBOX_FAIRNESS`, `OUTBOX_TIMESTAMP`, `OUTBOX_ID_DEFAULT`, `OUTBOX_DELIVERY_RESULT(S)`, `OUTBOX_BACKLOG_STATUS(ES)`,
`OUTBOX_STALL_NOTICE`, `OUTBOX_INDEX_PROBLEM`, `OUTBOX_MARK_OPERATION`, `OUTBOX_COALESCING_STAGE`,
`OUTBOX_COALESCING_DEFAULTS`. Помощники: `resolveOutboxConfig`, `outboxBackoffMs`, `outboxErrorText` (не бросает),
`naiveLocalTimestamp`/`zonedTimestamp` (построители колонок), `outboxDeliveryKey` (`/bullmq`, `/webhook`).

Ошибки (тексты на английском; сверяйте класс и поля, а не текст):

| Класс | Когда |
|---|---|
| `OutboxConfigError` (`field`) | неверная опция или фильтр DEAD — при создании или до запроса |
| `OutboxDatabaseError` (`operation`, `code`) | запрос упал или вернул не ту форму (например, без `rowCount`) |
| `OutboxDeliveryDeferredError` | бросить из доставки: отсрочка без траты попытки |
| `OutboxDeliveryRejectedError` | бросить из доставки: окончательный отказ (`reject`) |
| `OutboxDeliveryTimeoutError` (`eventType`, `timeoutMs`) | доставка превысила `deliveryTimeoutMs` (пишется причиной отказа) |
| `OutboxPgRollbackError` | `tx.rollback()` внутри `withPgTransaction` |
| `RangeError` / `TypeError` | негодные поля сообщения, ключи, даты или корневая база там, где нужна транзакция |

Типы: `OutboxOptions`, `OutboxConfig`, `NewOutboxMessage`, `OutboxMessage`, `OutboxDelivery`,
`OutboxDeliveryContext`, `OutboxDeliveryPort`, `OutboxClassifier`, `OutboxVerdict`, `OutboxMetrics`,
`OutboxLogger`, `OutboxExecutor`, `OutboxTransaction`, `OutboxTable`, `OutboxTableWithHeaders`,
`OutboxTableOptions`, `InboxTableOptions`, `OutboxInboxOptions`, `OutboxInboxOutcome`, `OutboxStallWatchOptions`,
`OutboxStallGroup`, `OutboxStallNotice`, `OutboxWakeupOptions`, `OutboxListenClient`, `OutboxRelayDeps`,
`OutboxMaintenanceDeps`, `OutboxMaintenanceIntervals`, `OutboxDrainReport`, `OutboxPassReport`,
`OutboxBacklogStats`, `OutboxHorizon`, `OutboxIndexProblem`, `OutboxDeadFilter`, `OutboxCoalescingOptions`,
`OutboxCoalescingRule`, `OutboxAroundDelivery` и остальные из `src/index.ts`.

## Гарантии и пределы

Гарантируется:

- событие записано тогда и только тогда, когда зафиксирована ваша транзакция;
- каждое записанное событие доставляется хотя бы раз или оказывается в DEAD (с опцией — в REJECTED) с причиной в
  `last_error` — молча не пропадает, включая события типа без обработчика;
- реплика отмечает только строки своего захвата: опоздавшая реплика не перепишет чужой итог;
- отказ адаптера метрик, журнала, классификатора или канала уведомлений не меняет судьбу события.

Чего нет:

- **exactly-once доставки нет** — получатель обязан быть идемпотентным (`OutboxInbox` для получателя на Postgres);
- порядка по ключу нет без `ordering` (событие на повторе обгоняют поздние); с `ordering` агрегат получает одно
  событие на проход;
- DEAD сами не удаляются; транзакцию для `enqueue` пакет не открывает; партиционирования нет.

Замеренные пределы (Postgres 17 в docker на ноутбуке, пустая доставка, batch 200; `bench/*.cjs`):

- пропускная способность через `OutboxRelay`: ≈25 тыс. событий/с одним релеем, 58–60 тыс./с четырьмя; восемь
  медленнее четырёх (конкуренция за одни страницы) — дальше шардируйте таблицу, а не релеи;
- захват при миллионе готовых событий: p50 4,7 мс с индексом порядка захвата, 286 мс без него;
- **длинная транзакция любого клиента базы хуже любой нагрузки**: она держит горизонт очистки, и голова индекса
  захвата забивается мёртвыми версиями строк (пустой захват — с 1 буфера до 158 000, ×1200, при одной открытой
  REPEATABLE READ транзакции). Задайте `idle_in_transaction_session_timeout` всем ролям, настройте автовакуум таблицы
  outbox по темпу событий и следите за `store.horizon()`:

```sql
ALTER TABLE app_outbox_events SET (
  autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 5000,
  autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 5000,
  autovacuum_vacuum_cost_delay = 0
);
ALTER ROLE app SET idle_in_transaction_session_timeout = '60s';
```

Настоящий предел обычно задаёт получатель: `deliveryTimeoutMs` × число доставок одновременно.

## Совместимость

- Node.js ≥ 24.
- Postgres 15, 16, 17, 18, 19 (полный набор идёт на каждой; и через PgBouncer 1.26.1 в transaction mode — кроме
  `LISTEN`, которому нужно прямое соединение).
- drizzle-orm 0.45 и 1.0 (таблица ниже), pg `^8.18.0`, TypeScript 5.9 – 7 (матрица потребителей: `commonjs`,
  `node16`, `nodenext`, `bundler` + ESM, `nodenext` + ESM, последние drizzle-orm/pg, TypeScript 7; с ts-jest 29).

| drizzle-orm | Диапазон | Проверено | Что отличается |
|---|---|---|---|
| 0.45 | `>=0.45.2 <0.46` | полный набор на 0.45.2, публикуемые декларации, матрица потребителей | — |
| 1.0 | `>=1.0.0-rc.6 <2` | полный набор на 1.0.0-rc.6, публикуемые декларации | см. ниже |

Поведение пакета на обеих линиях одинаковое. Отличается сам drizzle-orm:

- 1.0 — только ESM. Проект на CommonJS загружает его через `require(esm)`: Node 24 умеет это сам, Jest 30 — только
  с `--experimental-vm-modules` (`NODE_OPTIONS`).
- Типы 1.0 больше не принимают `drizzle(pool)`: пишите `drizzle({ client: pool })`, это принимает и 0.45.
- 1.0 типизирует `db.execute(sql)` как один результат или список; `OutboxExecutor` описывает оба, а `pgExecutor` /
  `withPgTransaction` по-прежнему дают один `QueryResult` (`OutboxPgExecutor`, `OutboxPgTransaction`).
- Типы таблиц (`defineOutboxTable`, `defineInboxTable`, столбцы времени) вычисляются из drizzle-orm самого
  потребителя, поэтому одни декларации годятся для обеих линий; имена столбцов в базе в типе — `string`.
- Миграции — дело drizzle-kit: 1.0 пишет по папке на миграцию (`<timestamp>_<name>/migration.sql`) и учитывает
  применённые миграции по имени. `outboxTableSql` / `inboxTableSql` от линии не зависят.

## Поведение при отказе

Закрыт по умолчанию: «не смогли определить» никогда не означает «доставлено» или «разрешено».

- Негодные опции, поля сообщения, ключи, заголовки и фильтры DEAD отвергаются до запроса; пустой фильтр DEAD —
  отказ, а не «все».
- Бросок классификатора — повтор; обёртка `around`, проглотившая отказ или не вызвавшая доставку, — отказ.
- Исполнитель без `rowCount` — ошибка, а не «ноль строк».
- Подменённый парсер времени pg обнаруживается до первого захвата, а не после.
- Соединение в неизвестном состоянии (не прошёл BEGIN/COMMIT/ROLLBACK, разрыв сервером) уничтожается, а не
  используется снова.

## Тесты и разработка

```sh
pnpm install
pnpm test               # starts postgres:17 and PgBouncer 1.26.1 in docker, runs the suite in groups,
                        # against drizzle-orm 0.45 and then 1.0
pnpm run test:consumers # packs the package and compiles it in throwaway consumer projects
pnpm typecheck          # sources and examples/ against drizzle-orm 0.45 and 1.0, published declarations
pnpm lint
pnpm build
```

`pnpm test` нужен Docker. Jest идёт через `jest-groups`: группы не больше 300 тестов, не больше двух воркеров,
строго одна за другой; пропущенные тесты — отказ. Второй прогон (`jest.drizzle-1.config.js`) берёт `drizzle-orm` из
пакета рабочего пространства `test-deps/drizzle-1`, а `src/drizzle-line.spec.ts` доказывает, что каждый прогон
загружает названную им линию. Каждый набор работает в своей базе под **ролью приложения без
суперправ** (иначе проверки прав были бы зелёными по неправильной причине), зона процесса — `Europe/Moscow`, сервера —
UTC (так naive-время действительно проверяется). Заданы `PG_TEST_URL` (суперпользователь) и `PG_POOLER_URL`
(PgBouncer в transaction mode, одно серверное соединение на базу) — docker не нужен; `PG_TEST_IMAGE` — другой образ
Postgres. `test:consumers` нужен доступ к реестру npm.

## Безопасность

Об уязвимостях сообщайте закрыто, как описано в [SECURITY.md](./SECURITY.md); пожалуйста, не открывайте для этого публичный issue.

## Лицензия

[MIT](LICENSE) © 2026 Hoshino Tatsuya
