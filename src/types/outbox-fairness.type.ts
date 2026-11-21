import type { OUTBOX_FAIRNESS } from '../constants/outbox-fairness.constant';

export type OutboxFairness = (typeof OUTBOX_FAIRNESS)[keyof typeof OUTBOX_FAIRNESS];
