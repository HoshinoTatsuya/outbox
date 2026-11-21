/** Метка окончательного отказа доставки — общая для всех копий пакета (`Symbol.for`). */
export const OUTBOX_DELIVERY_REJECTED_MARK: unique symbol = Symbol.for(
  '@hoshinotatsuya/outbox:delivery-rejected',
);
