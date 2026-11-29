import type { OutboxCoalescingRule } from './outbox-coalescing-rule.type';

/** The option of coalescing events of one key. */
export interface OutboxCoalescingOptions {
  /**
   * The first int4 of the coalescing advisory lock key (the second is the key hash). Each
   * table of the database has its own: two-argument keys do not overlap with
   * one-argument bigint ones, but identical spaces of two tables do.
   */
  readonly lockNamespace: number;
  /** Rules by event type; types without a rule are delivered one by one. An empty set is refused. */
  readonly rules: Readonly<Record<string, OutboxCoalescingRule>>;
  /**
   * The separator of type and aggregate in the coalescing lock key (by default
   * `OUTBOX_DEFAULTS.coalescingKeySeparator`). Set by those who move to the
   * library from their own implementation: the key must match the previous one, otherwise
   * during the rollout old and new pods take DIFFERENT locks for one key
   * and open two coalescing windows. Occurs neither in the event type nor in the aggregate.
   */
  readonly keySeparator?: string;
}
