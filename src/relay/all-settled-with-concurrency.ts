/**
 * `Promise.allSettled` со скользящим окном параллелизма: в полёте ровно
 * `limit` задач, место освобождается сразу по завершении любой. Чанки
 * (`slice` + `allSettled` в цикле) ждали бы самый медленный запрос чанка: 24
 * ответа за 10 мс и один таймаут на 9 с замораживали следующий чанк на 9 с.
 * Результаты — в порядке исходного массива.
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
  // Общий курсор — итератор: каждый воркер берёт следующий элемент тем же
  // синхронным шагом, без счётчика индексов.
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
