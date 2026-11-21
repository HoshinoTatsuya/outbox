import type { OutboxDelivery } from '../types/outbox-delivery.type';
import type { OutboxDeliveryContext } from '../types/outbox-delivery-context.type';
import type { OutboxDeliveryPort } from '../types/outbox-delivery-port.type';

/** Обработчик одного типа события. */
export type OutboxHandler = (
  payload: unknown,
  delivery: OutboxDelivery,
  context: OutboxDeliveryContext,
) => Promise<void>;

/**
 * Реестр обработчиков по типу события — порт доставки для релея. Разворачивает
 * зависимость: модуль-владелец события регистрирует обработчик сам, релей о
 * нём не знает (иначе модуль, пишущий события, и релей, доставляющий их,
 * импортировали бы друг друга).
 *
 * Второй обработчик того же типа — исключение, а не «победил последний»:
 * молчаливая подмена видна иначе только по пропавшим событиям. Тип БЕЗ
 * обработчика — провал доставки с причиной (повтор, затем DEAD), а не потеря:
 * событие могла записать новая версия перед откатом деплоя.
 */
export class OutboxHandlers {
  private readonly _handlers = new Map<string, OutboxHandler>();

  public register(eventType: string, handler: OutboxHandler): this {
    if (this._handlers.has(eventType)) {
      throw new Error(`outbox: обработчик события ${eventType} уже зарегистрирован`);
    }
    this._handlers.set(eventType, handler);
    return this;
  }

  public has(eventType: string): boolean {
    return this._handlers.has(eventType);
  }

  /** Порт доставки (`OutboxRelayDeps.deliver`). */
  public readonly deliver: OutboxDeliveryPort = async (delivery, context) => {
    const handler = this._handlers.get(delivery.eventType);
    if (handler === undefined) {
      throw new Error(`outbox: нет обработчика события ${delivery.eventType}`);
    }
    await handler(delivery.payload, delivery, context);
  };
}
