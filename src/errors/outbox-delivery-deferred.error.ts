import { OUTBOX_DELIVERY_DEFERRED_MARK as DEFERRED } from './outbox-delivery-deferred-mark.constant';
import { outboxHasMark } from './outbox-has-mark';

/**
 * Получатель отказал ВРЕМЕННО и просит повторить позже (backpressure).
 * Классификатор по умолчанию даёт вердикт `defer`: попытка не тратится, тип
 * события до конца паузы не захватывается. Бросает его доставка.
 *
 * Распознаётся по метке (`is`), а не `instanceof`: брошенный из другой копии
 * пакета, он иначе читался бы как обычный отказ и тратил попытку.
 */
export class OutboxDeliveryDeferredError extends Error {
  public readonly [DEFERRED] = true;

  public constructor(message: string) {
    super(message);
    this.name = OutboxDeliveryDeferredError.name;
  }

  /** Отсрочка из любой копии пакета. */
  public static is(error: unknown): boolean {
    return outboxHasMark(error, DEFERRED);
  }
}
