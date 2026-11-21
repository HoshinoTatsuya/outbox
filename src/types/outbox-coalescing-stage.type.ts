import type { OUTBOX_COALESCING_STAGE } from '../constants/outbox-coalescing-stage.constant';

export type OutboxCoalescingStage = (typeof OUTBOX_COALESCING_STAGE)[keyof typeof OUTBOX_COALESCING_STAGE];
