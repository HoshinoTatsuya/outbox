import { OUTBOX_DELIVERY_DEFERRED_MARK as DEFERRED } from './outbox-delivery-deferred-mark.constant';
import { outboxHasMark } from './outbox-has-mark';

/**
 * The receiver refused TEMPORARILY and asks to retry later (backpressure).
 * The default classifier gives the `defer` verdict: the attempt is not spent, the event
 * type is not claimed until the pause ends. Thrown by the delivery.
 *
 * Recognised by the mark (`is`), not `instanceof`: thrown from another copy of the
 * package, it would otherwise read as an ordinary failure and spend an attempt.
 */
export class OutboxDeliveryDeferredError extends Error {
  public readonly [DEFERRED] = true;

  public constructor(message: string) {
    super(message);
    this.name = OutboxDeliveryDeferredError.name;
  }

  /** A deferral from any copy of the package. */
  public static is(error: unknown): boolean {
    return outboxHasMark(error, DEFERRED);
  }
}
