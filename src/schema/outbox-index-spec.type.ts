/** An outbox table index as it must be: name, columns, partiality. */
export interface OutboxIndexSpec {
  /** Key in `indexNames`. */
  readonly key:
    | 'statusNextAttempt'
    | 'statusPublishedAt'
    | 'claimOrder'
    | 'aggregateEvent'
    | 'aggregateOrder'
    | 'fairness';
  readonly name: string;
  /** btree columns in order. */
  readonly columns: readonly string[];
  /** A partial index, `status IN (…)` of these statuses; `null` means a full one. */
  readonly statuses: readonly string[] | null;
}
