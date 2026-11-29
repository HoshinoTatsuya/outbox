import { OUTBOX_COALESCING_DEFAULTS } from '../constants/outbox-coalescing-defaults.constant';

/**
 * Coalescing key: the event type and the aggregate through the separator (`coalescing.keySeparator`,
 * by default the NUL character, which never occurs in an event type).
 */
export const coalescingKey = (
  eventType: string,
  aggregateId: string,
  separator: string = OUTBOX_COALESCING_DEFAULTS.keySeparator,
): string => `${eventType}${separator}${aggregateId}`;
