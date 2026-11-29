import type { OutboxDelivery } from './outbox-delivery.type';
import type { OutboxDeliveryContext } from './outbox-delivery-context.type';

/**
 * The delivery port: hand the request to the receiver. Returned means delivered; threw means
 * the classifier decides the outcome (`OutboxDeliveryDeferredError` is a deferral,
 * `OutboxDeliveryRejectedError` a final refusal, anything else a retry).
 * It must be idempotent: delivery is at least once.
 */
export type OutboxDeliveryPort = (delivery: OutboxDelivery, context: OutboxDeliveryContext) => Promise<void>;
