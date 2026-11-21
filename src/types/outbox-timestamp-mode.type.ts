import type { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';

export type OutboxTimestampMode = (typeof OUTBOX_TIMESTAMP)[keyof typeof OUTBOX_TIMESTAMP];
