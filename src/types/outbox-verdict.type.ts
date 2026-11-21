import type { OUTBOX_VERDICT } from '../constants/outbox-verdict.constant';

export type OutboxVerdict = (typeof OUTBOX_VERDICT)[keyof typeof OUTBOX_VERDICT];
