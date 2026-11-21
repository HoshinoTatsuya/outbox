import type { OutboxStore } from '../store/outbox-store';
import type { OutboxAroundDelivery } from '../types/outbox-around-delivery.type';
import type { OutboxClassifier } from '../types/outbox-classifier.type';
import type { OutboxDeliveryPort } from '../types/outbox-delivery-port.type';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';
import type { OutboxWakeupSource } from '../types/outbox-wakeup-source.type';

/** Зависимости релея. */
export interface OutboxRelayDeps {
  readonly store: OutboxStore;
  /** Порт доставки (обычно — `OutboxHandlers.deliver`). */
  readonly deliver: OutboxDeliveryPort;
  /** Вердикт по отказу доставки; по умолчанию — по классу ошибки. */
  readonly classify?: OutboxClassifier;
  readonly metrics?: OutboxMetrics;
  readonly logger?: OutboxLogger;
  /** Часы процесса; по умолчанию `new Date()`. */
  readonly clock?: () => Date;
  /**
   * Пробуждение без ожидания тика (`OutboxWakeup` на `LISTEN`): событие,
   * записанное с опцией `notifyChannel`, уходит сразу, а опрос остаётся
   * страховкой на потерянное уведомление.
   */
  readonly wakeup?: OutboxWakeupSource;
  /** Обёртка каждой доставки — продолжение трейса события и т. п. */
  readonly around?: OutboxAroundDelivery;
}
