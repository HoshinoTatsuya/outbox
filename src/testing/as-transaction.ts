import type { OutboxExecutor } from '../types/outbox-executor.type';
import type { OutboxTransaction } from '../types/outbox-transaction.type';

/**
 * Исполнитель с `rollback()` поверх базы — ТОЛЬКО для проверок «отказ до
 * первого запроса»: транзакции под ним нет, и проверка, дошедшая до записи,
 * писала бы в автокоммите.
 */
export const asTransaction = (executor: OutboxExecutor): OutboxTransaction => ({
  // Новый объект, а не дописанный исходный: база набора не должна стать «транзакцией» для соседних проверок.
  execute: (query) => executor.execute(query),
  rollback: (): never => {
    throw new Error('asTransaction: транзакции нет');
  },
});
