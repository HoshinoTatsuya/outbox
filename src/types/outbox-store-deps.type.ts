import type { OutboxMetrics } from './outbox-metrics.type';

/** Зависимости хранилища, кроме базы. */
export interface OutboxStoreDeps {
  /** Счётчик слияний при записи (опция `coalescing`). */
  readonly metrics?: Pick<OutboxMetrics, 'coalesced'>;
  /** Источник jitter; по умолчанию `Math.random`. */
  readonly random?: () => number;
  /**
   * Заголовки текущего контекста для каждого события (опция `headers`):
   * обычно — внедрение контекста трассировки (`propagation.inject` в объект).
   * Явные заголовки события важнее; негодный `traceparent` отбрасывается.
   */
  readonly headers?: () => Readonly<Record<string, unknown>> | undefined;
}
