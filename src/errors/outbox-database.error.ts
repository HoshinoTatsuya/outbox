/**
 * A database failure in an outbox operation. `message` is the Postgres reason (`relation … does
 * not exist`), not the query text: the drizzle wrapper puts the SQL with
 * all parameters into `message` (the payload of every event of the batch; measured: 131,497 characters on
 * a failure of the first row of a full INSERT) and hides the reason in `cause`, which the
 * log does not read.
 */
export class OutboxDatabaseError extends Error {
  public constructor(
    /** Store operation (`enqueue`, `claimBatch`, …). */
    public readonly operation: string,
    /** SQLSTATE, if the failure came from the server. */
    public readonly code: string | undefined,
    message: string,
    cause: unknown,
  ) {
    super(message, { cause });
    this.name = OutboxDatabaseError.name;
  }
}
