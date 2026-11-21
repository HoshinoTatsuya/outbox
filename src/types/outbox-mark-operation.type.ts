import type { OUTBOX_MARK_OPERATION } from '../constants/outbox-mark-operation.constant';

export type OutboxMarkOperation = (typeof OUTBOX_MARK_OPERATION)[keyof typeof OUTBOX_MARK_OPERATION];
