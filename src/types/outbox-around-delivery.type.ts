import type { OutboxDelivery } from './outbox-delivery.type';

/**
 * Обёртка доставки (`OutboxRelayDeps.around`): продолжить трейс события
 * (`delivery.traceparent` — родитель), поставить контекст логгера и т. п.
 * Обязана вызвать `deliver` ровно один раз и вернуть его исход: проглоченный
 * отказ релей всё равно засчитает отказом, а невызванная доставка — отказ.
 */
export type OutboxAroundDelivery = (delivery: OutboxDelivery, deliver: () => Promise<void>) => Promise<void>;
