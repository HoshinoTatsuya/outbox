import type { OUTBOX_STATUS } from '../constants/outbox-status.constant';

export type OutboxStatus = (typeof OUTBOX_STATUS)[keyof typeof OUTBOX_STATUS];
