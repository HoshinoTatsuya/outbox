import { OUTBOX_VERDICT } from '../constants/outbox-verdict.constant';
import { OutboxDeliveryDeferredError } from '../errors/outbox-delivery-deferred.error';
import { OutboxDeliveryRejectedError } from '../errors/outbox-delivery-rejected.error';
import type { OutboxVerdict } from '../types/outbox-verdict.type';

/**
 * The default verdict: deferral and final refusal by the delivery error class,
 * everything else is a retry. "Could not determine" is a retry, not
 * delivered: losing an event is worse than an extra attempt. The class is recognised by the mark
 * (`OutboxDeliveryDeferredError.is`), not `instanceof`: a delivery port may
 * throw a refusal from another copy of the package.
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
