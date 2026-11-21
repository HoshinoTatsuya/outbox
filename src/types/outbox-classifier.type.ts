import type { OutboxDelivery } from './outbox-delivery.type';
import type { OutboxVerdict } from './outbox-verdict.type';

/** Вердикт по отказу доставки (например, по HTTP-статусу ответа получателя). */
export type OutboxClassifier = (error: unknown, delivery: OutboxDelivery) => OutboxVerdict;
