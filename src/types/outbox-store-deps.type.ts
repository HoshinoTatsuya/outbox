import type { OutboxMetrics } from './outbox-metrics.type';

/** Store dependencies besides the database. */
export interface OutboxStoreDeps {
  /** Coalescing counter on write (the `coalescing` option). */
  readonly metrics?: Pick<OutboxMetrics, 'coalesced'>;
  /** The jitter source; `Math.random` by default. */
  readonly random?: () => number;
  /**
   * Headers of the current context for each event (the `headers` option):
   * usually trace context injection (`propagation.inject` into an object).
   * Explicit event headers take precedence; an unusable `traceparent` is dropped.
   */
  readonly headers?: () => Readonly<Record<string, unknown>> | undefined;
}
