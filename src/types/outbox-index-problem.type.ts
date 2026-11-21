import type { OUTBOX_INDEX_PROBLEM } from '../constants/outbox-index-problem.constant';

/** Негодный индекс таблицы outbox: какой, чем и что в базе на самом деле. */
export interface OutboxIndexProblem {
  readonly name: string;
  readonly problem: (typeof OUTBOX_INDEX_PROBLEM)[keyof typeof OUTBOX_INDEX_PROBLEM];
  /** Что ожидалось и что нашлось — для журнала. */
  readonly detail: string;
}
