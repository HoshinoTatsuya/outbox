import type { OutboxPgQueryable } from './outbox-pg-queryable.type';

/**
 * Пул pg — структурно: выдаёт соединение для транзакции. `on`/`removeListener`
 * — у соединения pg (`PoolClient`) они есть: пока соединение выдано, pg-pool
 * снимает свой обработчик `'error'`, и обрыв сервером без нашего обработчика
 * роняет процесс. Соединение без событий (своя обёртка) их может не иметь.
 */
export interface OutboxPgPool {
  connect(): Promise<
    OutboxPgQueryable & {
      release(error?: Error | boolean): void;
      on?(event: 'error', listener: (error: Error) => void): unknown;
      removeListener?(event: 'error', listener: (error: Error) => void): unknown;
    }
  >;
}
