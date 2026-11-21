import type { OUTBOX_DELIVERY_RESULTS } from '../constants/outbox-delivery-result.constant';

export type OutboxDeliveryResult = (typeof OUTBOX_DELIVERY_RESULTS)[number];
