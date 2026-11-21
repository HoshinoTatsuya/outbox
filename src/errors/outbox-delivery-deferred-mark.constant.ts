/**
 * Метка отсрочки доставки. Через `Symbol.for` — общая для ВСЕХ копий пакета в
 * процессе: порт доставки может бросить отсрочку из своей копии outbox (другая
 * версия в монорепозитории), и `instanceof` тогда ложен.
 */
export const OUTBOX_DELIVERY_DEFERRED_MARK: unique symbol = Symbol.for(
  '@hoshinotatsuya/outbox:delivery-deferred',
);
