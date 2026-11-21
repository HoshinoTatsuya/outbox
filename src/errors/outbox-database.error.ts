/**
 * Отказ базы в операции outbox. `message` — причина Postgres (`relation … does
 * not exist`), а не текст запроса: обёртка drizzle кладёт в `message` SQL со
 * всеми параметрами — payload всех событий батча (замер: 131 497 знаков на
 * отказе первой строки полного INSERT) — а причину прячет в `cause`, которого
 * журнал не читает.
 */
export class OutboxDatabaseError extends Error {
  public constructor(
    /** Операция хранилища (`enqueue`, `claimBatch`, …). */
    public readonly operation: string,
    /** SQLSTATE, если отказ пришёл от сервера. */
    public readonly code: string | undefined,
    message: string,
    cause: unknown,
  ) {
    super(message, { cause });
    this.name = OutboxDatabaseError.name;
  }
}
