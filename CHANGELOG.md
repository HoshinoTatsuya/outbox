# Changelog

All notable changes to `@hoshinotatsuya/outbox` are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the package uses
[Semantic Versioning](https://semver.org/) with the pre-1.0 convention: a **minor** bump may break the API,
a **patch** bump never does. Every breaking release has a "Migration" subsection.

## [0.9.3] - 2026-12-14

### Documentation

- `SECURITY.md`: how to report a vulnerability privately (a GitHub private security advisory), what to
  expect and which versions get fixes; both READMEs link it.

## [0.9.2] - 2026-12-08

### Fixed

- `OutboxStore.horizon()` no longer reports a client backend that is still starting as the horizon holder. Such a
  backend is in `pg_stat_activity` with state `starting`, no database yet (`datname IS NULL`) and, at moments, a
  `backend_xmin`; the query counted every process without a database, so ANY connection being opened to ANY
  database of the server became a holder of this one. What a user saw before the fix, when no real holder existed:
  `xminAgeXids` ≈ 0 instead of `null`, `xminAgeMs` `null`, and `holder` = `{ source: 'backend', pid: <a process
  connecting somewhere else>, state: 'starting', name: '' }` instead of `null`, in `OutboxMetrics.horizon` on every
  backlog collection that happened to catch a connection start. A real holder (age above zero) still won, and
  `OutboxStallWatch` `horizon-held` notices were not affected unless `maxXminAgeXids` was a few transactions.
  Measured on PostgreSQL 19.0 under 16 connect/disconnect loops against two other databases: 1127 of 5807
  snapshots of the old condition found such a holder (all `client backend`/`starting`, age 0), the new condition
  none; the same load on 17.11 and 15.20 never showed a starting backend with a `backend_xmin`.
  A process without a database now counts only as a physical walsender, the one process whose `backend_xmin`
  PostgreSQL applies to the data horizon of every database (`PROC_AFFECTS_ALL_HORIZONS`, set by a walsender
  connected without a database for `hot_standby_feedback`; `ComputeXidHorizons` in
  src/backend/storage/ipc/procarray.c counts any other process only for its own database). When another role's
  process type is hidden (no `pg_read_all_stats`), a process without a database counts only if its pid is in
  `pg_stat_replication`. Sessions of this database and of neighbouring databases are counted as before.
- `OutboxStore.horizon()` no longer reports a prepared transaction of ANOTHER database of the server as the holder.
  The query counted every row of `pg_prepared_xacts`, while a prepared transaction holds the data horizon of its own
  database only: its dummy `PGPROC` carries the id of the database it was prepared in and no status flags
  (`MarkAsPreparingGuts`, src/backend/access/transam/twophase.c), and `ComputeXidHorizons`
  (src/backend/storage/ipc/procarray.c) counts another database's process only for the shared horizon. What a user
  saw before the fix: a transaction left prepared in a neighbouring database was reported as `holder` =
  `{ source: 'prepared-transaction', name: <its gid> }` with its age in `xminAgeXids` and `xminAgeMs`, and
  `OutboxStallWatch` could raise `horizon-held` for a horizon this database did not have. Only servers with
  `max_prepared_transactions` above zero (the default is zero) were affected. Prepared transactions are now counted
  with `database = current_database()`. Replication slots stay counted from every database: the slots' data `xmin`
  is aggregated over all slots regardless of database and applied to the data horizon of every database, and
  `catalog_xmin` (what a logical slot holds) only to the catalog and shared horizons, which a user table uses only
  as a user catalog table (see the next entry).
- `OutboxStore.horizon()` no longer reports an INVALIDATED replication slot as the holder. `pg_replication_slots`
  keeps showing the `xmin` and `catalog_xmin` of an invalidated slot (`pg_get_replication_slots`,
  src/backend/replication/slotfuncs.c, prints them with no invalidation check), while
  `ReplicationSlotsComputeRequiredXmin` (src/backend/replication/slot.c) skips it: "invalidated slots need not
  apply". What a user saw before the fix: a physical slot invalidated by removed WAL (`max_slot_wal_keep_size`)
  stayed `holder` = `{ source: 'replication-slot', name: <slot> }` with an age that only grew, and
  `OutboxStallWatch` kept `horizon-held` raised for a horizon nothing held. Measured on 15.20, 17.11 and 19.0: a
  logical slot invalidated by removed WAL still shows its `catalog_xmin`, and `VACUUM (VERBOSE)` of a user
  catalog table reports a removable cutoff at the current xid. The column that marks invalidation differs by
  version, so the query reads the row through `to_jsonb` (a column a version lacks cannot be named in SQL that
  runs on 15): 17-19 use `invalidation_reason IS NULL` alone; on 16 a logical slot (`database` set) uses
  `conflicting IS NOT TRUE` alone (`conflicting` is true for any invalidated logical slot, while one invalidated by
  `rows_removed` or `wal_level_insufficient` keeps its `restart_lsn` and reads 'unreserved' while a process holds
  it) and a physical slot `wal_status <> 'lost'` (removed WAL, its only cause, clears `restart_lsn`); 15 uses
  `wal_status <> 'lost' OR restart_lsn IS NOT NULL`, which is exactly slot.c's own test (`invalidated_at` set and
  `restart_lsn` not). A slot whose WAL is gone but which the checkpointer has not invalidated yet reads 'lost' and
  is still counted on 15, on 16 for a logical slot, and on 17-19, as slot.c still applies it. The per-version
  source lines are cited in src/store/read-outbox-horizon.ts. Limits, on 16 and for physical slots only: a
  physical slot invalidated by removed WAL that a standby streams from again reads like a valid slot while
  connected and is counted, and once disconnected it reads 'lost' with a `restart_lsn` exactly like a physical
  slot not invalidated yet, so the latter is excluded for that short window.
- `OutboxStore.horizon()` counts a slot's `catalog_xmin` when the outbox table has `user_catalog_table = true`
  and logical decoding information is written. Such a table uses the CATALOG horizon (`GlobalVisHorizonKindForRel`,
  src/backend/storage/ipc/procarray.c, through `RelationIsAccessibleInLogicalDecoding`), so a logical slot holds
  its dead versions; before, the query ignored `catalog_xmin` and reported no holder. "Written" is
  `wal_level = logical` on 15-18 and `effective_wal_level = logical` on 19, which also turns on with
  `wal_level = replica` and a logical slot. Measured on 15.20, 17.11 and 19.0 (and 19.0 with
  `wal_level = replica`): with a valid logical slot the removable cutoff of a user catalog table stays at the
  slot's `catalog_xmin`, that of a plain table does not. A plain table is unchanged.
- The horizon query names the system views with `pg_catalog.` (`pg_stat_activity`, `pg_stat_replication`,
  `pg_replication_slots`, `pg_prepared_xacts`): a temporary relation of the same name in the session would
  otherwise have shadowed them.

## [0.9.1] - 2026-12-08

### Changed

- PostgreSQL 19 is supported: the full suite (both drizzle-orm lines, through PgBouncer 1.26.1 in transaction mode)
  passes on 19.0, and CI runs the `test` job on 15, 16, 17, 18 and 19. No code changes.

## [0.9.0] - 2026-11-29

### Added

- **drizzle-orm 1.0 support** next to 0.45: the peer range is `>=0.45.2 <0.46 || >=1.0.0-rc.6 <2`. Behaviour is the
  same on both lines. `pnpm test` runs the whole suite twice, against 0.45 (the root devDependency) and against
  1.0.0-rc.6 (the workspace package `test-deps/drizzle-1`, `jest.drizzle-1.config.js`), each through `jest-groups`
  and each checked for skipped tests; `src/drizzle-line.spec.ts` proves each run loads the line it names.
  `pnpm typecheck` also checks the sources and `examples/` against the 1.0 types and compiles a consumer against
  the emitted declarations with each line (`scripts/check-public-types.sh`, without `skipLibCheck` for the
  package's own declarations).
- `OutboxPgExecutor` and `OutboxPgTransaction` (from `/pg`): the types `pgExecutor` and `withPgTransaction` give,
  whose `execute` answers one `QueryResult`.

### Changed

- The published table types no longer name drizzle 0.45 internals (`PgVarcharBuilderInitial` and the like, which
  do not exist in 1.0 and silently became `any` there): `defineOutboxTable`, `OutboxTable`,
  `OutboxTableWithHeaders`, `defineInboxTable`, `naiveLocalTimestamp` and `zonedTimestamp` are typed through the
  consumer's own drizzle functions (`ReturnType<typeof pgTable<string, …>>`). Select and insert models are
  unchanged; the database column names in the column types are `string` instead of literals.
- `OutboxExecutor.execute` is typed as answering one result or a list of results (how drizzle-orm 1.0 types the
  raw answer of node-postgres). The store refuses a list (a multi-statement text) with `OutboxDatabaseError`
  instead of reading it as a result without rows; 0.45 returned such a list at runtime too.
- README and examples create the database with `drizzle({ client: pool })` (accepted by both lines; the 1.0 types
  no longer accept `drizzle(pool)`). The command block of README.ru.md "Testing & development" is now identical to
  README.md.

### Changed

- **Breaking for anyone matching message text:** all messages, log lines, error texts, comments and test names
  are now English (previously Russian). Error classes, codes, fields and `OUTBOX_*` values are unchanged.
- Failure reasons the library writes into `last_error` are English too: the webhook port reason
  (`webhook answered <status>: …`), the delivery timeout reason, the missing-handler reason and the reason of
  events retired to DEAD after reclaims (`delivery never reached a mark: …`). Rows written by earlier versions
  keep their Russian text.
- `outbox-dead` CLI messages are English; its commands and flags are unchanged.

### Migration

- Code that calls `execute` on a value typed `OutboxExecutor` and reads `rows` must handle the list case (or use
  `OutboxPgExecutor` for a `pgExecutor`). Passing a drizzle database or transaction to the store needs no change.
- Code that relied on literal column names in the table type (`typeof outbox.aggregateType._.name`) gets `string`.
- Match on error classes and fields instead of message text. Alerts, log queries or `deadLetters({ errorContains })`
  / `outbox-dead --error` filters that match the Russian texts must use the English ones.

## [0.8.1] - 2026-11-21

### Changed

- First public release as `@hoshinotatsuya/outbox`, MIT; documentation in English (`README.md`) and Russian
  (`README.ru.md`), this changelog; no functional changes.
- The `Symbol.for` keys that mark deferred and rejected delivery errors carry the new package name
  (`@hoshinotatsuya/outbox:delivery-deferred`, `…:delivery-rejected`). Copies of this package in one process
  still recognise each other's errors; an error thrown by a copy published under the package's previous name is
  classified as a plain retry.
- README code samples live in `examples/*.ts`: they are type-checked against the real API by `pnpm typecheck`,
  the README is checked to quote them verbatim, and the quick start and the inbox example run against a real
  Postgres in the test suite.
- Dev dependencies: `@hoshinotatsuya/arch-gates` 0.12.2, `@hoshinotatsuya/jest-groups` 0.7.2.
- CI moved to GitHub Actions (`ci.yml`: typecheck, lint, tests on Postgres 15–18 with PgBouncer, consumer
  matrix, build; `release.yml`: npm trusted publishing on a `vX.Y.Z` tag).

## [0.8.0] - 2026-11-21

### Fixed

- `withPgTransaction` keeps its own `'error'` listener on the checked-out connection: a server-side break during
  the work (`pg_terminate_backend`, `idle_in_transaction_session_timeout`) fails the call with the server error
  (57P01, 25P03) and destroys the connection instead of crashing the process.
- `OutboxStallWatch` marks an episode only after the channel **answered**; a failed or silent send is retried on
  the next observation (possible duplicate, never a lost notice), and DEAD growth is carried over.
- `outboxErrorText` never throws; `safeOutboxMetrics` no longer throws on a non-`Error` throw from metrics.
- `defaultOutboxClassifier` recognises deferral and rejection by a `Symbol.for` mark, so errors from another copy
  of the package work.
- Validation before writing: lone UTF-16 surrogates in payloads, key fields and inbox keys; NUL or lone surrogates
  in explicit headers (`RangeError`; context headers are dropped instead); `traceparent` version `ff`;
  non-finite or negative `delayMs`; invalid uuids in DEAD filters (`OutboxConfigError`).
- Coalescing: events of one call are merged in memory before the first query; the in-memory key no longer
  collides through `keySeparator`; a window keeps the largest `maxAttempts`; a repeated `id` within one call keeps
  the first event.
- Relay and maintenance: a wake-up during `runOnce` is not lost; `around` calling delivery twice cannot change the
  outcome; events interrupted by `stop({ deadlineMs })` return to PENDING without jitter; DEAD counted by an index
  query; `OutboxMaintenance.stop({ deadlineMs })`; an undeterminable oldest-pending age is `+Inf`; ANALYZE-on-surge
  hysteresis; `checkIndexes` compares partial-index predicates by meaning; `OutboxWakeup` bounds `connect` and
  `LISTEN` with `connectTimeoutMs` (10 s).
- `schema` option for outbox and inbox tables; webhook headers replace defaults case-insensitively and the
  response body is read up to 4 KiB; the `outbox-dead` CLI validates everything before connecting (ISO 8601 times
  only).

### Migration

- A custom pool wrapper passed to `withPgTransaction` should forward `on('error')`/`removeListener('error')`.
- Values that used to fail inside the query now fail before it (`RangeError`/`OutboxConfigError`); normalise
  strings cut in the middle of a surrogate pair with `toWellFormed()`.
- A repeated `id` within one `enqueue` call writes the first event; a coalesced window gets the largest
  `maxAttempts`.
- `OutboxStallWatch` repeats a notice until the channel answers; `oldestPendingAge` may be `+Inf`.
- `outbox-dead --from/--before` accept ISO 8601 only; a webhook header in another case now replaces the default.

## [0.7.0] - 2026-11-17

### Fixed

- `fairness` under concurrency: `LIMIT` comes after `SKIP LOCKED`, and missing rows are topped up in normal claim
  order, so a second replica gets a full batch instead of an empty one.
- `store.prune` and `inbox.prune` take rows `FOR UPDATE SKIP LOCKED` (replicas no longer wait on each other).
- An `around` wrapper calling delivery twice no longer sends it twice.
- Row counts are strict: an executor without `rowCount` is `OutboxDatabaseError` (it used to read as "0 rows",
  so `inbox.once` silently skipped processing).
- `enqueue` validates `aggregateType`/`aggregateId`/`eventType` (strings within the column length in
  characters, no NUL); inbox keys are measured in characters; table, primary key and index names are validated
  (63 characters/bytes); invalid `Date`s in time columns are a `RangeError`.
- `defineOutboxTable({ headers: true })` has the `headers` column in its **type** (`OutboxTableWithHeaders`).
- `backlogStats(groups)` returns `pendingByGroup`; stall notices carry `groupPending`.
- `withPgTransaction` does not return a connection whose BEGIN failed; `OutboxWakeup.close()` fixes; the
  `outbox-dead` exit code is no longer replaced by a disconnect failure.
- The suite runs through a real PgBouncer 1.26.1 in transaction mode and on Postgres 15–18.

### Migration

Pass strings (`String(id)`) as key fields; custom executors must return `rowCount`; code building
`OutboxStallNotice` by hand adds `groupPending`; `inbox.seen` with invalid keys throws; a variable typed
`OutboxTable` holding a table with headers becomes `OutboxTableWithHeaders`.

## [0.6.1] - 2026-11-15

### Changed

- Internal constant moved to its own module; no API change.

## [0.6.0] - 2026-11-15

### Added

- Delayed delivery (`deliverAt`), idempotent writes (`id`), `LISTEN/NOTIFY` wake-up (`notifyChannel` +
  `OutboxWakeup`), per-aggregate ordering (`ordering`), fairness between `aggregate_type` values (`fairness`),
  headers and tracing (`headers`, `deps.headers`, `around`), inbox (`OutboxInbox`, `defineInboxTable`,
  `inboxTableSql`), DEAD tools (`deadLetters`, `requeueDead`, `deleteDead`, CLI `outbox-dead`), ports
  `@hoshinotatsuya/outbox/bullmq` and `/webhook`, the drizzle-free adapter `@hoshinotatsuya/outbox/pg`.

### Changed

- The relay drains: while a batch comes back full, the next claim follows immediately within `drainBudgetMs`
  (10 s); one claim per tick used to cap throughput at `batchSize / pollIntervalMs`.
- Failures and deferrals are marked with one statement per outcome kind (`markFailedMany`, `markDeferredMany`).
- Reclaim margin is the larger of one wave and `reclaimMarginMs`; a hard `stop` waits for marks at most
  `marksTimeoutMs` (5 s); pruning reports hitting its cap; `enqueue` accepts only a transaction
  (`OutboxTransaction`); `checkIndexes` sees INVALID and foreign definitions; the time parser is checked before the
  first claim; `store.horizon()` and horizon notices; ANALYZE after a backlog surge; coalescing uses a constant
  number of round trips; payloads with NUL or over `maxPayloadBytes` (1 MiB) are refused before writing.

### Migration

- `store.enqueue(db, …)` with the root database no longer compiles and fails at runtime: call it inside
  `db.transaction((tx) => store.enqueue(tx, …))`.
- `OutboxEnqueueResult.duplicates`, `OutboxMessage.headers`, `OutboxDelivery.headers`/`traceparent` are new;
  hand-made store doubles for the relay need `markFailedMany`/`markDeferredMany`.
- A derived reclaim window with `deliveryTimeoutMs` < 10 s grew to `worstPassMs + 10 s`; an explicit
  `reclaimStuckAfterMs` must be ≥ `worstPassMs + reclaimMarginMs`.

## [0.5.1] - 2026-11-15

### Changed

- Internal refactoring (write path moved to its own module); no behaviour or API change.

## [0.5.0] - 2026-11-15

### Fixed

- Declarations for ESM consumers (`.d.mts` under `import`): the drizzle types of the table match the consumer's
  under any module resolution. Consumer matrix, `exports` map gate, deep-frozen exported dictionaries.

## [0.4.0] - 2026-11-15

### Added

- The claim-order index (`<name>_claim_order_idx`) in `defineOutboxTable`/`outboxTableSql`: 4.7 ms instead of
  286 ms per claim on a million ready events. **Existing tables need a `CREATE INDEX CONCURRENTLY` migration.**
- `store.missingIndexes()`.

## [0.3.0] - 2026-11-15

### Added

- `relay.stop({ deadlineMs })`: in-flight deliveries are aborted at the deadline and returned to PENDING without
  spending an attempt.

### Fixed

- NUL in failure reasons is stripped; events with an undeterminable age reach DEAD by attempts; a replaced driver
  time parser is reported instead of producing Invalid Dates.

## [0.2.0] - 2026-11-14

### Changed

- Metrics and logger ports are isolated: a throwing adapter no longer changes an event's fate.
- Reclaiming a stuck delivery spends an attempt; `store.retireStuck` moves exhausted stuck events to DEAD.
- `backlogStats()` reports `dispatching`; backlog collection is single-flight.

### Migration

Add `dispatching` to your backlog metric domain; hand-made store doubles need `retireStuck`.

## [0.1.1] - 2026-11-14

### Added

- `coalescing.keySeparator`; non-`Error` delivery failures are stored as JSON; jitter reads `Math.random` lazily.

## [0.1.0] - 2026-11-14

### Added

- Transactional outbox: `OutboxStore` (write in the caller's transaction, `FOR UPDATE SKIP LOCKED` claim, marks
  only within one's own claim), `OutboxRelay`, `OutboxHandlers`, `OutboxMaintenance`, coalescing and REJECTED
  options, `defineOutboxTable`/`outboxTableSql`.
