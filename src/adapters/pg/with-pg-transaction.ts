import { outboxValueText } from '../../errors/outbox-value-text';
import type { OutboxTransaction } from '../../types/outbox-transaction.type';
import type { OutboxPgPool } from './outbox-pg-pool.type';
import { OutboxPgRollbackError } from './outbox-pg-rollback.error';
import { pgExecutor } from './pg-executor';

/**
 * Транзакция на соединении пула для `enqueue` и `OutboxInbox.once` без
 * drizzle: BEGIN, работа, COMMIT; бросок — ROLLBACK и тот же отказ наружу;
 * `tx.rollback()` — откат и `OutboxPgRollbackError`. Соединение, на котором
 * не прошёл BEGIN, ROLLBACK или COMMIT, отдаётся пулу с ошибкой — пул его
 * закроет, а не выдаст следующему с незакрытой транзакцией.
 *
 * Пока соединение выдано, на нём висит свой обработчик `'error'`: pg-pool при
 * выдаче снимает свой, и обрыв сервером посреди работы (`pg_terminate_backend`,
 * `idle_in_transaction_session_timeout`) без обработчика уходил бы
 * необработанным событием и ронял процесс. Обрыв делает соединение негодным:
 * COMMIT не посылается, наружу — ошибка сервера, соединение уничтожается.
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
      // BEGIN не прошёл: состояние соединения неизвестно (прерванная чужая
      // транзакция, обрыв) — в пул его не возвращаем, иначе каждый следующий
      // вызов получал бы то же негодное соединение.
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
      // Сервер оборвал соединение, пока работа его держала: транзакции уже нет,
      // COMMIT ответил бы «не годно» без причины — наружу причина сервера.
      throw lost;
    }
    try {
      await client.query('COMMIT');
    } catch (error) {
      // COMMIT не прошёл: исход транзакции на этом соединении неизвестен — в пул его не возвращаем.
      broken = error instanceof Error ? error : new Error(outboxValueText(error));
      throw error;
    }
    return result;
  } finally {
    client.removeListener?.('error', onError);
    client.release(broken ?? lost);
  }
};
