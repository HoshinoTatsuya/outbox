import type { OutboxPgQueryable } from './outbox-pg-queryable.type';

/**
 * A pg pool, structurally: it hands out a connection for a transaction. `on`/`removeListener`:
 * a pg connection (`PoolClient`) has them: while the connection is checked out, pg-pool
 * removes its own `'error'` handler, and a server disconnect without our handler
 * crashes the process. A connection without events (a custom wrapper) may lack them.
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
