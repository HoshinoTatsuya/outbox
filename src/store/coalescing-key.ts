import { OUTBOX_COALESCING_DEFAULTS } from '../constants/outbox-coalescing-defaults.constant';

/**
 * Ключ слияния: тип события и агрегат через разделитель (`coalescing.keySeparator`,
 * по умолчанию нулевой символ — в типе события его не бывает).
 */
export const coalescingKey = (
  eventType: string,
  aggregateId: string,
  separator: string = OUTBOX_COALESCING_DEFAULTS.keySeparator,
): string => `${eventType}${separator}${aggregateId}`;
