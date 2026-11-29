/** A `withPgTransaction` transaction rolled back by `tx.rollback()`: surfaces as this error, as in drizzle. */
export class OutboxPgRollbackError extends Error {
  public constructor() {
    super('outbox: transaction rolled back by a rollback() call');
    this.name = OutboxPgRollbackError.name;
  }
}
