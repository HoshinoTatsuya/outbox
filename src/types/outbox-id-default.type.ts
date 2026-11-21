import type { OUTBOX_ID_DEFAULT } from '../constants/outbox-id-default.constant';

export type OutboxIdDefault = (typeof OUTBOX_ID_DEFAULT)[keyof typeof OUTBOX_ID_DEFAULT];
