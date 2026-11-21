/** Откат транзакции `withPgTransaction` по `tx.rollback()`: наружу — этим отказом, как у drizzle. */
export class OutboxPgRollbackError extends Error {
  public constructor() {
    super('outbox: транзакция откачена вызовом rollback()');
    this.name = OutboxPgRollbackError.name;
  }
}
