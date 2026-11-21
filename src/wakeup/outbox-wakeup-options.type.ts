import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxListenClient } from './outbox-listen-client.type';

/** Настройки `OutboxWakeup`. */
export interface OutboxWakeupOptions {
  /** Тот же канал, что `notifyChannel` хранилища. */
  readonly channel: string;
  /** Новое подключённое соединение (`new Client(…)` + `connect()`); зовётся и при переподключении. */
  readonly connect: () => Promise<OutboxListenClient>;
  /** Пауза перед переподключением после разрыва; по умолчанию 1 с. */
  readonly reconnectDelayMs?: number;
  /**
   * Потолок `connect` и `LISTEN`; по умолчанию 10 с. Без него зависшее
   * подключение (замёрзшая сеть, пулер без свободных соединений) отключало
   * пробуждение навсегда — оставался только опрос. По потолку — переподключение.
   */
  readonly connectTimeoutMs?: number;
  readonly logger?: OutboxLogger;
}
