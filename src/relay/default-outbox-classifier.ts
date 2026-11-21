import { OUTBOX_VERDICT } from '../constants/outbox-verdict.constant';
import { OutboxDeliveryDeferredError } from '../errors/outbox-delivery-deferred.error';
import { OutboxDeliveryRejectedError } from '../errors/outbox-delivery-rejected.error';
import type { OutboxVerdict } from '../types/outbox-verdict.type';

/**
 * Вердикт по умолчанию: отсрочка и окончательный отказ — по классу ошибки
 * доставки, всё прочее — повтор. «Не смогли определить» — повтор, а не
 * доставлено: потеря события хуже лишней попытки. Класс — по метке
 * (`OutboxDeliveryDeferredError.is`), а не `instanceof`: порт доставки может
 * бросить отказ из другой копии пакета.
 */
export const defaultOutboxClassifier = (error: unknown): OutboxVerdict => {
  if (OutboxDeliveryDeferredError.is(error)) {
    return OUTBOX_VERDICT.defer;
  }
  if (OutboxDeliveryRejectedError.is(error)) {
    return OUTBOX_VERDICT.reject;
  }
  return OUTBOX_VERDICT.retry;
};
