import type { OutboxDelivery } from '../types/outbox-delivery.type';
import type { OutboxDeliveryContext } from '../types/outbox-delivery-context.type';
import type { OutboxDeliveryPort } from '../types/outbox-delivery-port.type';

/** A handler of one event type. */
export type OutboxHandler = (
  payload: unknown,
  delivery: OutboxDelivery,
  context: OutboxDeliveryContext,
) => Promise<void>;

/**
 * A registry of handlers by event type: the delivery port for the relay. It inverts
 * the dependency: the module that owns an event registers the handler itself, the relay does not
 * know about it (otherwise the module writing events and the relay delivering them
 * would import each other).
 *
 * A second handler of the same type is an exception, not "the last one wins":
 * a silent replacement is otherwise visible only by missing events. A type WITHOUT a
 * handler is a delivery failure with a reason (retry, then DEAD), not a loss:
 * the event could have been written by a new version before a deploy rollback.
 */
export class OutboxHandlers {
  private readonly _handlers = new Map<string, OutboxHandler>();

  public register(eventType: string, handler: OutboxHandler): this {
    if (this._handlers.has(eventType)) {
      throw new Error(`outbox: a handler for event ${eventType} is already registered`);
    }
    this._handlers.set(eventType, handler);
    return this;
  }

  public has(eventType: string): boolean {
    return this._handlers.has(eventType);
  }

  /** The delivery port (`OutboxRelayDeps.deliver`). */
  public readonly deliver: OutboxDeliveryPort = async (delivery, context) => {
    const handler = this._handlers.get(delivery.eventType);
    if (handler === undefined) {
      throw new Error(`outbox: no handler for event ${delivery.eventType}`);
    }
    await handler(delivery.payload, delivery, context);
  };
}
