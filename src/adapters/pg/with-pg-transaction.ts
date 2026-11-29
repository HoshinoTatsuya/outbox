import { outboxValueText } from '../../errors/outbox-value-text';
import type { OutboxTransaction } from '../../types/outbox-transaction.type';
import type { OutboxPgPool } from './outbox-pg-pool.type';
import { OutboxPgRollbackError } from './outbox-pg-rollback.error';
import { pgExecutor } from './pg-executor';

/**
 * A transaction on a pool connection for `enqueue` and `OutboxInbox.once` without
 * drizzle: BEGIN, the work, COMMIT; a throw means ROLLBACK and the same error outward;
 * `tx.rollback()` means a rollback and `OutboxPgRollbackError`. A connection on which
 * BEGIN, ROLLBACK or COMMIT failed is released to the pool with an error, so the pool
 * closes it instead of handing it to the next caller with an open transaction.
 *
 * While the connection is checked out it carries our own `'error'` handler: pg-pool
 * removes its own on checkout, and a server disconnect in the middle of the work (`pg_terminate_backend`,
 * `idle_in_transaction_session_timeout`) without a handler would go out as an
 * unhandled event and crash the process. A disconnect makes the connection unusable:
 * COMMIT is not sent, the server error goes outward, the connection is destroyed.
 */
export const withPgTransaction = async <T>(
  pool: OutboxPgPool,
  work: (tx: OutboxTransaction) => Promise<T>,
): Promise<T> => {
  const client = await pool.connect();
  let broken: Error | undefined;
  let lost: Error | undefined;
  const onError = (error: Error): void => {
    lost ??= error;
  };
  client.on?.('error', onError);
  try {
    try {
      await client.query('BEGIN');
    } catch (error) {
      // BEGIN failed: the connection state is unknown (someone else's aborted
      // transaction, a disconnect), so we do not return it to the pool, otherwise every next
      // call would get the same unusable connection.
      broken = error instanceof Error ? error : new Error(outboxValueText(error));
      throw error;
    }
    const tx: OutboxTransaction = {
      ...pgExecutor(client),
      rollback: (): never => {
        throw new OutboxPgRollbackError();
      },
    };
    let result: T;
    try {
      result = await work(tx);
    } catch (error) {
      await client.query('ROLLBACK').catch((rollbackError: unknown) => {
        broken = rollbackError instanceof Error ? rollbackError : new Error(outboxValueText(rollbackError));
      });
      throw error;
    }
    if (lost !== undefined) {
      // The server closed the connection while the work held it: there is no transaction anymore,
      // COMMIT would answer "not queryable" without a reason, so the server reason goes outward.
      throw lost;
    }
    try {
      await client.query('COMMIT');
    } catch (error) {
      // COMMIT failed: the outcome of the transaction on this connection is unknown, so we do not return it to the pool.
      broken = error instanceof Error ? error : new Error(outboxValueText(error));
      throw error;
    }
    return result;
  } finally {
    client.removeListener?.('error', onError);
    client.release(broken ?? lost);
  }
};
