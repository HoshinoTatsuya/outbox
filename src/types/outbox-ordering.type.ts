import type { OUTBOX_ORDERING } from '../constants/outbox-ordering.constant';

export type OutboxOrdering = (typeof OUTBOX_ORDERING)[keyof typeof OUTBOX_ORDERING];
