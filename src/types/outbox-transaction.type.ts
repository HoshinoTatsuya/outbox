import type { OutboxExecutor } from './outbox-executor.type';

/**
 * Транзакция вызывающего для `enqueue`: исполнитель с `rollback()` —
 * транзакция drizzle (`db.transaction(tx => …)`), вложенная транзакция или
 * `withPgTransaction` из `@hoshinotatsuya/outbox/pg`. Корневая база (пул) сюда не
 * подходит, и это проверяется и типом, и в рантайме: без транзакции событие
 * не атомарно с записью вызывающего, INSERT больше пачки пишется частично, а
 * advisory-блокировка слияния снимается сразу после своей инструкции — два
 * писателя одного ключа открыли бы два окна.
 */
export interface OutboxTransaction extends OutboxExecutor {
  rollback(): never;
}
