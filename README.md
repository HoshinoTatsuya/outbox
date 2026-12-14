# @hoshinotatsuya/outbox

[![npm](https://img.shields.io/npm/v/@hoshinotatsuya/outbox.svg)](https://www.npmjs.com/package/@hoshinotatsuya/outbox)
[![CI](https://github.com/HoshinoTatsuya/outbox/actions/workflows/ci.yml/badge.svg)](https://github.com/HoshinoTatsuya/outbox/actions/workflows/ci.yml)

[Russian version](README.ru.md) · [Changelog](CHANGELOG.md)

A framework-agnostic [transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html) for
Postgres with [drizzle-orm](https://orm.drizzle.team) or plain [node-postgres](https://node-postgres.com).

The problem: "update the database, then publish an event" loses the event when the process dies between the two
steps, and "publish, then update" publishes events for changes that were rolled back. The outbox writes the event
into a table **in the same transaction** as your change, and a relay delivers it afterwards, **at least once**,
through a delivery function you provide (HTTP call, queue, anything).

What you get beyond the basic pattern:

| Area | Behaviour |
|---|---|
| write | `store.enqueue(tx, events)` accepts only a transaction (type and runtime check); payload validated (JSON, NUL, size) before the first query; large inserts split by `insertBatchSize` |
| claim | one statement: candidates `FOR UPDATE SKIP LOCKED` → `DISPATCHING` with a claim token → `RETURNING`; any number of relay replicas |
| drain | each tick runs passes back to back while batches come back full, within `drainBudgetMs` |
| marks | `PUBLISHED`/retry/defer/reject are written only for rows still in **our** claim (status **and** token) |
| delivery ceiling | `deliveryTimeoutMs` per delivery: the signal is aborted and the pass stops waiting |
| reclaim | a delivery that never reached its mark (crashed replica) is reclaimed after a window **derived** from the ceiling, and spends an attempt |
| retries | exponential backoff with cap and jitter; DEAD when both `maxAttempts` and `deadAfterMs` are exhausted |
| backpressure | `OutboxDeliveryDeferredError`: no attempt spent, the event type pauses |
| options | per-aggregate FIFO, fairness between aggregate types, delayed and idempotent writes, coalescing, REJECTED status, trace headers, `LISTEN/NOTIFY` wake-up |
| operations | metrics port, stall watch with paging, pruning, ANALYZE after surges, cleanup-horizon watch, DEAD tools and CLI |
| receiver | `OutboxInbox.once`: the receiver's database effect happens once per (consumer, message) |

## Install

```sh
pnpm add @hoshinotatsuya/outbox drizzle-orm pg
pnpm add -D @types/pg
```

Peer dependencies: `drizzle-orm >=0.45.2 <0.46 || >=1.0.0-rc.6 <2` (see [compatibility](#compatibility)),
`pg ^8.18.0`, optionally `@types/pg >=8.15.0`. `drizzle-orm` is
needed even without a drizzle database: the package builds its SQL with drizzle's query builder. Entry points:
`@hoshinotatsuya/outbox`, `/bullmq`, `/webhook`, `/pg`; CLI `outbox-dead`. CommonJS with separate declarations
for `import` and `require` (works from CommonJS and ESM projects).

## Quick start

<!-- the code below is examples/quick-start.ts, type-checked and run against Postgres in the test suite -->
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

That is the whole loop: the event row is committed or rolled back together with the order, the relay claims it,
calls your handler, and marks it `published`. Run as many relay replicas as you like — `SKIP LOCKED` keeps them
from taking the same rows. Your delivery **must be idempotent**: an event can be delivered again (a mark that did
not reach the database, a pass longer than the reclaim window, a stop in the middle of a pass). For a receiver on
Postgres use [`OutboxInbox`](#inbox--idempotent-receiver).

`db.transaction` above is drizzle's own. Its failure handling has gaps on broken connections;
[`@hoshinotatsuya/pg-runtime`](https://github.com/HoshinoTatsuya/pg-runtime)'s `transactionKeepingFailure` is a
drop-in alternative (its `tx` is accepted by `enqueue`).

## API

### `new OutboxStore(db, options, deps?)`

`db` is anything with `execute(sql)` returning pg's `QueryResult` shape: a drizzle database over node-postgres, or
`pgExecutor(pool)` from `/pg`. drizzle-orm 1.0 types that answer as one result or a list of results (one per
statement); the store sends one statement per query and refuses a list with `OutboxDatabaseError`. Options (`OutboxOptions`; defaults in `OUTBOX_DEFAULTS`):

| Option | Default | Meaning |
|---|---|---|
| `table` | required | table name, `[a-z_][a-z0-9_]*`, ≤ 63 characters |
| `schema` | `search_path` | Postgres schema of the table |
| `batchSize` | 200 | events per claim |
| `drainBudgetMs` | 10 000 | time budget of back-to-back passes per tick; `0` — one pass |
| `dispatchConcurrency` | 25 | deliveries in flight per pass |
| `deliveryTimeoutMs` | 20 000 | ceiling per delivery; the outcome is a retry |
| `maxAttempts` | 10 | attempts before DEAD (also per event: `maxAttempts` in the message) |
| `deadAfterMs` | 86 400 000 (1 day) | minimum age before DEAD; `0` — attempts only |
| `backoffBaseMs`, `backoffMultiplier`, `backoffMaxMs` | 5 000, 2, 600 000 | retry delay `base × multiplier^n`, capped, with jitter |
| `backpressureDelayMs` | 30 000 | pause of an event type after a deferral |
| `reclaimStuckAfterMs` | derived | age after which a `DISPATCHING` row is reclaimed: ⌈batchSize / dispatchConcurrency⌉ × deliveryTimeoutMs + the larger of one wave and `reclaimMarginMs`. An explicit value must be at least one pass plus margin and at most two |
| `reclaimMarginMs` | 10 000 | margin of the reclaim window |
| `publishedRetentionMs` | 259 200 000 (3 days) | age after which PUBLISHED/REJECTED rows are pruned |
| `pruneBatchSize`, `pruneMaxBatchesPerRun` | 5 000, 20 | pruning chunk and cap per run |
| `insertBatchSize` | 500 | rows per INSERT statement |
| `lastErrorMaxLength` | 1 000 | stored failure reason length |
| `maxPayloadBytes` | 1 048 576 | payload size limit, checked before writing |
| `notifyChannel` | — | `pg_notify` channel sent on commit (see [wake-up](#wake-up-on-listen)) |
| `ordering` | none | `OUTBOX_ORDERING.aggregate`: FIFO per (`aggregate_type`, `aggregate_id`) |
| `fairness` | none | `OUTBOX_FAIRNESS.aggregateType`: round-robin claim between `aggregate_type` values |
| `headers` | `false` | `headers` column (trace context); the table needs the same option |
| `rejected` | `false` | the `reject` verdict sets status REJECTED at once (otherwise it is a normal retry) |
| `coalescing` | — | merge events of one key (see [coalescing](#coalescing)) |

`deps`: `metrics` (`coalesced`), `random` (jitter source), `headers()` (context headers for every event, usually
trace propagation).

Every option is validated by `resolveOutboxConfig` when the store is created: an invalid value is an
`OutboxConfigError` (`field`), not a silent default.

Methods: `enqueue(tx, messages)` → `{ inserted, merged, duplicates }` (`OutboxEnqueueResult`); `checkIndexes(indexNames?)`
→ `OutboxIndexProblem[]` (`missing`, `invalid` — e.g. a failed `CREATE INDEX CONCURRENTLY`, `definition` — wrong
columns or predicate); `missingIndexes()`; `backlogStats(groups?)`; `horizon()`; `prune(cutoff)`; `analyze()`;
`deadLetters(filter)`, `requeueDead(filter)`, `deleteDead(filter)`. The claim/mark methods (`claimBatch`,
`markPublished`, `markFailedMany`, `markDeferredMany`, `markRejected`, `retireStuck`) are what the relay uses.

A message (`NewOutboxMessage`): `aggregateType` (≤ 64 chars), `aggregateId` (≤ 128), `eventType` (≤ 64; selects
the handler), `payload` (any JSON value), optional `maxAttempts`, `id`, `deliverAt`, `headers`. Invalid fields are
a `RangeError` before the first query.

### `new OutboxRelay(deps)`

`deps`: `store`, `deliver` (`(delivery, { signal }) => Promise<void>` — returning means delivered, throwing goes to
the classifier), optional `classify`, `metrics`, `logger` (default `console`), `clock`, `wakeup`, `around`.
Methods: `start(pollIntervalMs)`, `stop({ deadlineMs?, marksTimeoutMs = 5000 })` (at the deadline in-flight
deliveries are aborted and their events return to PENDING without spending an attempt), `drain()` →
`OutboxDrainReport`, `runOnce()` → `OutboxPassReport`.

`OutboxHandlers` is a registry by event type whose `deliver` is a delivery port. Registering a type twice throws;
an event type without a handler is a delivery failure (retried, then DEAD) — not a loss.

**Verdicts.** `defaultOutboxClassifier`: `OutboxDeliveryDeferredError` → `defer`, `OutboxDeliveryRejectedError` →
`reject`, anything else → `retry`. Your own `classify(error)` returns an `OUTBOX_VERDICT`: `retry`, `defer`,
`reject` or `satisfied` (the goal is already reached, e.g. HTTP 409). A throwing classifier means `retry`:
"could not decide" never means "delivered".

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

### Delayed and idempotent writes

- `deliverAt` — not before this moment (reminders, step timeouts); a past date means now.
- `id` — your own uuid: an event with an id already stored is not written again (`duplicates` in the result).
  A deterministic id (uuid v5 of a step key) makes re-running a step after a crash safe. Not allowed for event
  types with coalescing.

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

### Coalescing

Events of one key (event type + `aggregateId`) are merged into an open window at write time (an advisory lock of
the key, held until COMMIT — so `enqueue` should be the last step of the transaction) and again at delivery time,
into one request. The open window is a PENDING event of the same key that was never sent and is not yet due.
`merge` is called at both stages: it must be associative and must not mutate its arguments. The table needs the
`(aggregate_id, event_type)` index (`indexNames.aggregateEvent`).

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

### Wake-up on LISTEN

With `notifyChannel`, `enqueue` sends `pg_notify` inside your transaction (sent on COMMIT, not on rollback), and
`OutboxWakeup` makes the relay run a pass immediately — milliseconds instead of the poll interval. The listener
uses its own dedicated connection (a pooled one would leave the subscription to other queries), reconnects after
`reconnectDelayMs` and runs one pass after reconnecting; `connect` and `LISTEN` are bounded by `connectTimeoutMs`
(10 s). `LISTEN` does not work through PgBouncer in transaction mode: `connect` must go to Postgres directly.

### Stall watch, metrics and maintenance

`OutboxMaintenance({ store, metrics?, stallWatch?, logger?, analyzeOnSurge? })` with `start({ backlogIntervalMs,
pruneIntervalMs })` and `stop({ deadlineMs? })` collects backlog statistics, prunes PUBLISHED/REJECTED rows older
than `publishedRetentionMs` (warns when a run hits its cap), runs `ANALYZE` after a backlog surge (PENDING ≥ 10 000
and ×10 since the last one; needs table owner or MAINTAIN), and snapshots the cleanup horizon when asked.

`OutboxStallWatch({ groups, repeatMs, sendTimeoutMs, notify, horizon? })` sends one notice per episode
(`OUTBOX_STALL_NOTICE`: `stalled`, `recovered`, `dead-letters`, `horizon-held`/`horizon-released`,
`claim-head-bloated`/`claim-head-recovered`). An episode is marked only after `notify` answered within
`sendTimeoutMs`; a failed or silent send is retried on the next observation, so a slow channel may get a duplicate
but never misses a notice.

The metrics port (`OutboxMetrics`) is yours to implement (prom-client or anything): `delivered`, `backlog`,
`oldestPendingAge`, `collected`, optional `coalesced`, `staleMarks` (marks that did not find their claim — a sign
the reclaim window is too short), `pruned`, `horizon`. A throwing metrics adapter or logger never changes an
event's fate.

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

### Inbox — idempotent receiver

`OutboxInbox.once(tx, consumer, messageId, handle)` inserts `(consumer, messageId)` with `ON CONFLICT DO NOTHING`
in the receiver's transaction and runs `handle` only if the row is new: `{ processed: true, result }` or
`{ processed: false }`. Failed processing rolls back the mark too; two concurrent redeliveries serialise on the key.
Effects outside the receiver's database (mail, HTTP) stay at least once. `seen(consumer, messageId)` is for
diagnostics; `prune(before, limit = 5000)` must keep marks longer than the worst redelivery delay (`deadAfterMs`
plus manual DEAD replays). Keys: non-empty strings ≤ 128 characters without NUL; otherwise `RangeError`.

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

### Delivery ports: BullMQ and webhook

The package depends on neither bullmq nor an HTTP client: you pass the queue (`add(name, data, opts)`) and `fetch`.

- **BullMQ** (`/bullmq`): `jobId` = event id (a merged request — a hash of its event ids), so a redelivery does not
  create a second job. The flip side of the same deduplication: a failed job kept by `removeOnFail` is returned
  instead of a new one — retries after hand-over belong to the queue (`attempts`/`backoff`).
- **Webhook** (`/webhook`): POST JSON with `Idempotency-Key` (same key) and `traceparent`/`tracestate`; your own
  `headers` replace these defaults case-insensitively. 2xx → delivered; 409 → delivered with
  `conflictIsDelivered`; 429 and 503 → deferred; 408, 425, other 5xx and network errors → retry; other 4xx →
  rejected. The response body is read up to 4 KiB for the failure reason.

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

### Without drizzle (`/pg`)

`pgExecutor(pool)` runs the store on `pool.query`; `withPgTransaction(pool, work)` gives `work` a transaction that
`enqueue` accepts. `tx.rollback()` rolls back and throws `OutboxPgRollbackError`. A connection whose BEGIN, COMMIT
or ROLLBACK failed is not returned to the pool; a server-side break during the work fails the call with the server
error instead of crashing the process.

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

### DEAD letters

`deadLetters(filter)`, `requeueDead(filter)` (back to PENDING with zero attempts), `deleteDead(filter)`. Filter
fields combine with AND: `eventTypes`, `ids`, `createdFrom`/`createdBefore`, `errorContains`. An empty filter or an
empty list is refused — "requeue one event" must never become "requeue everything" because an argument was
missing; all DEAD rows only with `all: true`. Changes are capped at `limit` rows per call, `SKIP LOCKED`.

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

The CLI does the same from a terminal:

```sh
OUTBOX_DATABASE_URL=postgres://… npx outbox-dead list    --table app_outbox_events --type invoice.sent
OUTBOX_DATABASE_URL=postgres://… npx outbox-dead requeue --table app_outbox_events --error timeout        # dry run
OUTBOX_DATABASE_URL=postgres://… npx outbox-dead requeue --table app_outbox_events --error timeout --yes  # changes
```

The URL comes from `OUTBOX_DATABASE_URL` (or `DATABASE_URL`), never an argument (arguments are visible in the
process list). `requeue` and `delete` change nothing without `--yes`. Exit codes: 0 done, 1 database failure,
2 invalid call; everything that can be checked without a database (names, `--limit`, ISO 8601 times, filter,
uuids) is checked before connecting.

### The table

```sql
-- outboxTableSql({ name: 'app_outbox_events', timestamps: OUTBOX_TIMESTAMP.zoned }) returns:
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

- `defineOutboxTable(options)` returns a drizzle table for your schema (drizzle-kit writes the migration);
  `outboxTableSql(options)` returns the same DDL for hand-written migrations. `defineInboxTable` /
  `inboxTableSql` do the same for the inbox.
- `timestamps`: `OUTBOX_TIMESTAMP.zoned` (`timestamptz`, recommended) or `.naiveLocal` (`timestamp` without time
  zone holding the process wall clock — for existing tables only: every process must share one `TZ` without
  daylight saving time, otherwise reclaim and delays shift by the zone difference).
- Existing tables are described by options so that `drizzle-kit generate` sees no change: `primaryKeyName`,
  `idDefault` (`OUTBOX_ID_DEFAULT.genRandomUuid` / `.uuidGenerateV4`), `indexNames`, `schema`, `headers`.
- Optional parts need their own index: `ordering` → `indexNames.aggregateOrder`, `fairness` →
  `indexNames.fairness`, `coalescing` → `indexNames.aggregateEvent`. On a live table add indexes with
  `CREATE INDEX CONCURRENTLY` (outside a transaction).
- Time comes from the **process** clock and is passed as a parameter (no server `now()`).
- Call `store.checkIndexes()` at startup: a forgotten or failed index migration is otherwise visible only as slow
  claims.

### Constants, errors and types

Constants (deep-frozen): `OUTBOX_DEFAULTS`, `OUTBOX_STATUS`, `OUTBOX_VERDICT`, `OUTBOX_ORDERING`, `OUTBOX_FAIRNESS`,
`OUTBOX_TIMESTAMP`, `OUTBOX_ID_DEFAULT`, `OUTBOX_DELIVERY_RESULT(S)`, `OUTBOX_BACKLOG_STATUS(ES)`,
`OUTBOX_STALL_NOTICE`, `OUTBOX_INDEX_PROBLEM`, `OUTBOX_MARK_OPERATION`, `OUTBOX_COALESCING_STAGE`,
`OUTBOX_COALESCING_DEFAULTS`. Helpers: `resolveOutboxConfig`, `outboxBackoffMs`, `outboxErrorText` (never throws),
`naiveLocalTimestamp`/`zonedTimestamp` (column builders), `outboxDeliveryKey` (`/bullmq`, `/webhook`).

Errors (messages are in English; match on classes and fields, not on the text):

| Class | When |
|---|---|
| `OutboxConfigError` (`field`) | invalid option or DEAD filter, at construction or before the query |
| `OutboxDatabaseError` (`operation`, `code`) | a query failed or returned an unexpected shape (e.g. no `rowCount`) |
| `OutboxDeliveryDeferredError` | throw from delivery: defer without spending an attempt |
| `OutboxDeliveryRejectedError` | throw from delivery: final refusal (`reject`) |
| `OutboxDeliveryTimeoutError` (`eventType`, `timeoutMs`) | a delivery exceeded `deliveryTimeoutMs` (stored as the failure reason) |
| `OutboxPgRollbackError` | `tx.rollback()` inside `withPgTransaction` |
| `RangeError` / `TypeError` | invalid message fields, keys, dates, or a root database where a transaction is required |

Types: `OutboxOptions`, `OutboxConfig`, `NewOutboxMessage`, `OutboxMessage`, `OutboxDelivery`,
`OutboxDeliveryContext`, `OutboxDeliveryPort`, `OutboxClassifier`, `OutboxVerdict`, `OutboxMetrics`,
`OutboxLogger`, `OutboxExecutor`, `OutboxTransaction`, `OutboxTable`, `OutboxTableWithHeaders`,
`OutboxTableOptions`, `InboxTableOptions`, `OutboxInboxOptions`, `OutboxInboxOutcome`, `OutboxStallWatchOptions`,
`OutboxStallGroup`, `OutboxStallNotice`, `OutboxWakeupOptions`, `OutboxListenClient`, `OutboxRelayDeps`,
`OutboxMaintenanceDeps`, `OutboxMaintenanceIntervals`, `OutboxDrainReport`, `OutboxPassReport`,
`OutboxBacklogStats`, `OutboxHorizon`, `OutboxIndexProblem`, `OutboxDeadFilter`, `OutboxCoalescingOptions`,
`OutboxCoalescingRule`, `OutboxAroundDelivery`, and the rest listed in `src/index.ts`.

## Guarantees & limits

Guaranteed:

- an event is stored if and only if your transaction commits;
- every stored event is delivered at least once, or ends in DEAD (or REJECTED with the option) with the reason in
  `last_error` — never silently dropped, including events whose type has no handler;
- a replica marks only rows of its own claim, so a late replica cannot overwrite another one's outcome;
- a failing metrics adapter, logger, classifier or notification channel does not change an event's fate.

Not provided:

- **no exactly-once delivery** — receivers must be idempotent (`OutboxInbox` for Postgres receivers);
- no order per key unless `ordering` is set (events on retry are overtaken by later ones); with `ordering`, one
  aggregate gets one event per pass;
- DEAD rows are never deleted automatically; the package never opens transactions for `enqueue`; no partitioning.

Measured limits (Postgres 17 in docker on a laptop, empty delivery, batch 200; `bench/*.cjs`):

- throughput through `OutboxRelay`: ≈25 k events/s with one relay, 58–60 k/s with four; eight are slower than four
  (contention on the same pages) — beyond that, shard the table, not the relays;
- claim with a backlog of one million ready events: 4.7 ms p50 with the claim-order index, 286 ms without it;
- **a long transaction of any database client is worse than any load**: it holds the cleanup horizon, and the head
  of the claim index fills with dead row versions (an empty claim went from 1 buffer to 158 000 — ×1200 — with one
  open REPEATABLE READ transaction). Set `idle_in_transaction_session_timeout` for every role, tune autovacuum of
  the outbox table by event rate, and watch `store.horizon()`:

```sql
ALTER TABLE app_outbox_events SET (
  autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 5000,
  autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 5000,
  autovacuum_vacuum_cost_delay = 0
);
ALTER ROLE app SET idle_in_transaction_session_timeout = '60s';
```

The real limit is usually the receiver: `deliveryTimeoutMs` × the number of deliveries in flight.

## Compatibility

- Node.js ≥ 24.
- Postgres 15, 16, 17, 18, 19 (the full suite runs on each; also through PgBouncer 1.26.1 in transaction mode, except
  `LISTEN`, which needs a direct connection).
- drizzle-orm 0.45 and 1.0 (table below), pg `^8.18.0`, TypeScript 5.9 – 7 (the consumer matrix covers
  `commonjs`, `node16`, `nodenext`, `bundler` + ESM, `nodenext` + ESM, latest drizzle-orm/pg, TypeScript 7; ts-jest
  29 included).

| drizzle-orm | Range | Checked | What differs |
|---|---|---|---|
| 0.45 | `>=0.45.2 <0.46` | full suite on 0.45.2, published declarations, consumer matrix | — |
| 1.0 | `>=1.0.0-rc.6 <2` | full suite on 1.0.0-rc.6, published declarations | see below |

The behaviour of the package is the same on both lines. What differs is drizzle-orm itself:

- 1.0 is ESM-only. A CommonJS project loads it with `require(esm)`, which Node 24 does natively; Jest 30 does it
  only with `--experimental-vm-modules` (`NODE_OPTIONS`).
- The 1.0 types no longer accept `drizzle(pool)`: write `drizzle({ client: pool })`, which 0.45 accepts too.
- 1.0 types `db.execute(sql)` as one result or a list; `OutboxExecutor` describes both, and `pgExecutor` /
  `withPgTransaction` still give one `QueryResult` (`OutboxPgExecutor`, `OutboxPgTransaction`).
- Table types (`defineOutboxTable`, `defineInboxTable`, the time columns) are computed from the consumer's own
  drizzle-orm, so one set of declarations serves both lines; the database column names are `string` in the type.
- Migrations are drizzle-kit's: 1.0 writes one folder per migration (`<timestamp>_<name>/migration.sql`) and records
  applied migrations by name. `outboxTableSql` / `inboxTableSql` do not depend on the line.

## Failure behavior

Fails closed: "could not determine" never means "delivered" or "allowed".

- Invalid options, message fields, keys, headers and DEAD filters are refused before any query; an empty DEAD
  filter is refused instead of meaning "all".
- A throwing classifier is a retry; an `around` wrapper that swallowed a failure or never called delivery counts
  as a failure.
- An executor without `rowCount` is an error, not "zero rows".
- A replaced pg time parser is detected before the first claim, instead of claiming rows and then misreading
  their times.
- A connection in an unknown state (failed BEGIN/COMMIT/ROLLBACK, server break) is destroyed, not reused.

## Testing & development

```sh
pnpm install
pnpm test               # starts postgres:17 and PgBouncer 1.26.1 in docker, runs the suite in groups,
                        # against drizzle-orm 0.45 and then 1.0
pnpm run test:consumers # packs the package and compiles it in throwaway consumer projects
pnpm typecheck          # sources and examples/ against drizzle-orm 0.45 and 1.0, published declarations
pnpm lint
pnpm build
```

`pnpm test` needs Docker. Jest runs through `jest-groups`: groups of at most 300 tests, at most two workers,
strictly one group after another; skipped tests fail the run. The second run (`jest.drizzle-1.config.js`) resolves
`drizzle-orm` from the workspace package `test-deps/drizzle-1`, and `src/drizzle-line.spec.ts` proves each run loads
the line it names. Every suite runs in its own database under an
**application role without superuser rights** (permission checks would otherwise pass for the wrong reason), with
the process time zone set to `Europe/Moscow` and the server in UTC (so naive-time handling is actually exercised).
With `PG_TEST_URL` (superuser URL) and `PG_POOLER_URL` (PgBouncer in transaction mode, one server connection per
database) set, no Docker is started; `PG_TEST_IMAGE` selects another Postgres image. `test:consumers` needs
network access to the npm registry.

## Security

Report vulnerabilities privately, as described in [SECURITY.md](./SECURITY.md); please do not open a public issue for one.

## License

[MIT](LICENSE) © 2026 Hoshino Tatsuya
