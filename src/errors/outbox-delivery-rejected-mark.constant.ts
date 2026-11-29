/** The final delivery refusal mark, shared by all copies of the package (`Symbol.for`). */
export const OUTBOX_DELIVERY_REJECTED_MARK: unique symbol = Symbol.for(
  '@hoshinotatsuya/outbox:delivery-rejected',
);
