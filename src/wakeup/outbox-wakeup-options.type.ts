import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxListenClient } from './outbox-listen-client.type';

/** `OutboxWakeup` settings. */
export interface OutboxWakeupOptions {
  /** The same channel as the store `notifyChannel`. */
  readonly channel: string;
  /** A new connected connection (`new Client(…)` + `connect()`); also called on reconnect. */
  readonly connect: () => Promise<OutboxListenClient>;
  /** The pause before reconnecting after a disconnect; 1 s by default. */
  readonly reconnectDelayMs?: number;
  /**
   * The ceiling of `connect` and `LISTEN`; 10 s by default. Without it a hung
   * connect (a frozen network, a pooler without free connections) turned
   * wakeup off forever, leaving only polling. At the ceiling, a reconnect.
   */
  readonly connectTimeoutMs?: number;
  readonly logger?: OutboxLogger;
}
