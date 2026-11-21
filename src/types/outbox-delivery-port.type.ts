import type { OutboxDelivery } from './outbox-delivery.type';
import type { OutboxDeliveryContext } from './outbox-delivery-context.type';

/**
 * Порт доставки: отдать запрос получателю. Вернулась — доставлено; бросила —
 * исход решает классификатор (`OutboxDeliveryDeferredError` — отсрочка,
 * `OutboxDeliveryRejectedError` — окончательный отказ, прочее — повтор).
 * Обязана быть идемпотентной: доставка at least once.
 */
export type OutboxDeliveryPort = (delivery: OutboxDelivery, context: OutboxDeliveryContext) => Promise<void>;
