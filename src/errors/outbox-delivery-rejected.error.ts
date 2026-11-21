import { OUTBOX_DELIVERY_REJECTED_MARK as REJECTED } from './outbox-delivery-rejected-mark.constant';
import { outboxHasMark } from './outbox-has-mark';

/**
 * Получатель отказал ОКОНЧАТЕЛЬНО (приговор входным данным). Классификатор по
 * умолчанию даёт вердикт `reject`: с опцией `rejected` — статус REJECTED сразу,
 * без неё — обычный провал с backoff. Бросает его доставка.
 *
 * Распознаётся по метке (`is`), а не `instanceof`: брошенный из другой копии
 * пакета, он иначе читался бы как повтор.
 */
export class OutboxDeliveryRejectedError extends Error {
  public readonly [REJECTED] = true;

  public constructor(message: string) {
    super(message);
    this.name = OutboxDeliveryRejectedError.name;
  }

  /** Окончательный отказ из любой копии пакета. */
  public static is(error: unknown): boolean {
    return outboxHasMark(error, REJECTED);
  }
}
