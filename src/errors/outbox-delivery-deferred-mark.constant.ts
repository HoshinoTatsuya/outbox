/**
 * The delivery deferral mark. Through `Symbol.for`, shared by ALL copies of the package in the
 * process: a delivery port may throw a deferral from its own copy of outbox (another
 * version in a monorepo), and `instanceof` is false then.
 */
export const OUTBOX_DELIVERY_DEFERRED_MARK: unique symbol = Symbol.for(
  '@hoshinotatsuya/outbox:delivery-deferred',
);
