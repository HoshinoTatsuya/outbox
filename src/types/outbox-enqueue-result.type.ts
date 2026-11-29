/** Write result: rows inserted, events merged into open coalescing windows, id repeats skipped. */
export interface OutboxEnqueueResult {
  readonly inserted: number;
  readonly merged: number;
  /** Events with a given `id` that is already written: not written a second time. */
  readonly duplicates: number;
}
