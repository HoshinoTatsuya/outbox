import type { OUTBOX_INDEX_PROBLEM } from '../constants/outbox-index-problem.constant';

/** An unusable outbox table index: which, why, and what the database really has. */
export interface OutboxIndexProblem {
  readonly name: string;
  readonly problem: (typeof OUTBOX_INDEX_PROBLEM)[keyof typeof OUTBOX_INDEX_PROBLEM];
  /** What was expected and what was found, for the log. */
  readonly detail: string;
}
