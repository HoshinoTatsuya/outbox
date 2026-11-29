/**
 * `Promise.allSettled` with a sliding concurrency window: exactly `limit` tasks
 * are in flight, a slot frees as soon as any of them finishes. Chunks
 * (`slice` + `allSettled` in a loop) would wait for the slowest request of a chunk: 24
 * answers in 10 ms and one 9 s timeout froze the next chunk for 9 s.
 * Results are in the order of the source array.
 */
export const allSettledWithConcurrency = async <T, R>(
  items: readonly T[],
  limit: number,
  fn: (item: T) => Promise<R>,
): Promise<PromiseSettledResult<R>[]> => {
  if (items.length === 0) {
    return [];
  }
  const results: PromiseSettledResult<R>[] = new Array(items.length);
  // The shared cursor is an iterator: each worker takes the next element in the same
  // synchronous step, without an index counter.
  const pending = items.entries();
  const worker = async (): Promise<void> => {
    for (const [index, item] of pending) {
      try {
        results[index] = { status: 'fulfilled', value: await fn(item) };
      } catch (reason) {
        results[index] = { status: 'rejected', reason };
      }
    }
  };
  await Promise.all(Array.from({ length: Math.max(1, Math.min(limit, items.length)) }, () => worker()));
  return results;
};
