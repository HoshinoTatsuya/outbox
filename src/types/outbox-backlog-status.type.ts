import type { OUTBOX_BACKLOG_STATUSES } from '../constants/outbox-backlog-status.constant';

export type OutboxBacklogStatus = (typeof OUTBOX_BACKLOG_STATUSES)[number];
