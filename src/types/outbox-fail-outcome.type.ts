import type { OUTBOX_FAIL_OUTCOME } from '../constants/outbox-fail-outcome.constant';

export type OutboxFailOutcome = (typeof OUTBOX_FAIL_OUTCOME)[keyof typeof OUTBOX_FAIL_OUTCOME];
