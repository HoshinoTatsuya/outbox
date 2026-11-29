import type { OutboxStore } from '../store/outbox-store';
import type { OutboxAroundDelivery } from '../types/outbox-around-delivery.type';
import type { OutboxClassifier } from '../types/outbox-classifier.type';
import type { OutboxDeliveryPort } from '../types/outbox-delivery-port.type';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';
import type { OutboxWakeupSource } from '../types/outbox-wakeup-source.type';

/** Relay dependencies. */
export interface OutboxRelayDeps {
  readonly store: OutboxStore;
  /** The delivery port (usually `OutboxHandlers.deliver`). */
  readonly deliver: OutboxDeliveryPort;
  /** The verdict on a delivery failure; by default, by the error class. */
  readonly classify?: OutboxClassifier;
  readonly metrics?: OutboxMetrics;
  readonly logger?: OutboxLogger;
  /** The process clock; `new Date()` by default. */
  readonly clock?: () => Date;
  /**
   * A wakeup without waiting for the tick (`OutboxWakeup` on `LISTEN`): an event
   * written with the `notifyChannel` option goes out at once, and polling stays as a
   * safety net for a lost notification.
   */
  readonly wakeup?: OutboxWakeupSource;
  /** A wrapper around each delivery: continuing the event's trace and so on. */
  readonly around?: OutboxAroundDelivery;
}
