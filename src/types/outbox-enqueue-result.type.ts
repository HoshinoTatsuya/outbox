/** Итог записи: вставлено строк, влито событий в открытые окна слияния, пропущено повторов id. */
export interface OutboxEnqueueResult {
  readonly inserted: number;
  readonly merged: number;
  /** События с заданным `id`, который уже записан: не записаны второй раз. */
  readonly duplicates: number;
}
