/**
 * Columns `enqueue` does not always write: `headers` with the `headers` option,
 * `id` for events with a given id (idempotent write). The
 * `insertBatchSize` ceiling counts them: 15 columns × batch ≤ 65,535 parameters.
 */
export const OUTBOX_OPTIONAL_INSERTED_COLUMNS = ['headers', 'id'] as const;
