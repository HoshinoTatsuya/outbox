import { deepFreeze } from '../deep-freeze';

/**
 * Исход доставки одного события — метка `result` счётчика доставок
 * (`OutboxMetrics.delivered`).
 */
export const OUTBOX_DELIVERY_RESULT = {
  /** Доставлено (в том числе вердикт `satisfied`). */
  published: 'published',
  /** Попытка потрачена, повтор с backoff (или DEAD). */
  failed: 'failed',
  /** Отсрочка без траты попытки. */
  deferred: 'deferred',
  /** Окончательный отказ получателя (опция `rejected`). */
  rejected: 'rejected',
} as const;

/** Закрытый набор метки `result`: адаптер метрик заводит ряды нулём на старте. */
export const OUTBOX_DELIVERY_RESULTS = [
  OUTBOX_DELIVERY_RESULT.published,
  OUTBOX_DELIVERY_RESULT.failed,
  OUTBOX_DELIVERY_RESULT.deferred,
  OUTBOX_DELIVERY_RESULT.rejected,
] as const;

deepFreeze(OUTBOX_DELIVERY_RESULT);

deepFreeze(OUTBOX_DELIVERY_RESULTS);
