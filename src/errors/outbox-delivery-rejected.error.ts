import { OUTBOX_DELIVERY_REJECTED_MARK as REJECTED } from './outbox-delivery-rejected-mark.constant';
import { outboxHasMark } from './outbox-has-mark';

/**
 * The receiver refused FOR GOOD (a verdict on the input data). The default
 * classifier gives the `reject` verdict: with the `rejected` option, status REJECTED at once,
 * without it, an ordinary failure with backoff. Thrown by the delivery.
 *
 * Recognised by the mark (`is`), not `instanceof`: thrown from another copy of the
 * package, it would otherwise read as a retry.
 */
export class OutboxDeliveryRejectedError extends Error {
  public readonly [REJECTED] = true;

  public constructor(message: string) {
    super(message);
    this.name = OutboxDeliveryRejectedError.name;
  }

  /** A final refusal from any copy of the package. */
  public static is(error: unknown): boolean {
    return outboxHasMark(error, REJECTED);
  }
}
