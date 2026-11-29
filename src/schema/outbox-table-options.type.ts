import type { OutboxIdDefault } from '../types/outbox-id-default.type';
import type { OutboxTimestampMode } from '../types/outbox-timestamp-mode.type';

/**
 * Table shape. For a table that already exists, the values must repeat its
 * drizzle-kit snapshot (PK and index names, id DEFAULT, time type); then
 * `drizzle-kit generate` sees no changes.
 */
export interface OutboxTableOptions {
  readonly name: string;
  /**
   * Postgres schema of the table (`"schema"."name"` in DDL, `pgSchema` in the drizzle schema);
   * not set means no schema, by `search_path`. The store uses the same `schema` option.
   */
  readonly schema?: string;
  readonly timestamps: OutboxTimestampMode;
  /** A named PK constraint; not set means a column PRIMARY KEY (`<name>_pkey`). */
  readonly primaryKeyName?: string;
  /** `gen_random_uuid()` by default. */
  readonly idDefault?: OutboxIdDefault;
  readonly indexNames?: {
    /** Claim and backlog: (status, next_attempt_at). */
    readonly statusNextAttempt?: string;
    /** Pruning: (status, published_at). */
    readonly statusPublishedAt?: string;
    /**
     * Claim order: (created_at, id) ONLY over PENDING and DISPATCHING rows
     * (partial). Without it, a claim on a large backlog sorts the whole ready
     * backlog on every poll: measured on 1 million rows, 286 ms versus 4.7 ms.
     */
    readonly claimOrder?: string;
    /** Coalescing window lookup: (aggregate_id, event_type). Set means the index is created; needed with the `coalescing` option. */
    readonly aggregateEvent?: string;
    /**
     * Order within an aggregate: (aggregate_type, aggregate_id, created_at, id)
     * over PENDING and DISPATCHING. Set means the index is created; needed with the
     * store option `ordering: OUTBOX_ORDERING.aggregate`.
     */
    readonly aggregateOrder?: string;
    /**
     * Fairness between aggregate types: (aggregate_type, created_at, id)
     * over PENDING and DISPATCHING. Set means the index is created; needed with the
     * store option `fairness: OUTBOX_FAIRNESS.aggregateType`.
     */
    readonly fairness?: string;
  };
  /**
   * The `headers jsonb` column (event headers: `traceparent` and so on). When on, it is
   * in the schema and the DDL; the store needs the same `headers: true` option. For an existing
   * table, through the migration `ALTER TABLE … ADD COLUMN headers jsonb` (without
   * rewriting the table).
   */
  readonly headers?: boolean;
}
