import type { OutboxDelivery } from './outbox-delivery.type';
import type { OutboxVerdict } from './outbox-verdict.type';

/** The verdict on a delivery failure (for example, by the HTTP status of the receiver's answer). */
export type OutboxClassifier = (error: unknown, delivery: OutboxDelivery) => OutboxVerdict;
