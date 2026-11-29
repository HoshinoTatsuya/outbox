/**
 * Which DEAD to select (`deadLetters`, `requeueDead`, `deleteDead`). Conditions
 * combine with AND. An empty filter is refused, not "all": DEAD triage in
 * production, where one missing argument would turn "return one event" into
 * "return everything", is exactly the mistake manual SQL did not protect from. All of them
 * only with an explicit `all: true`.
 */
export interface OutboxDeadFilter {
  readonly eventTypes?: readonly string[];
  readonly ids?: readonly string[];
  /** `created_at` ≥ this moment. */
  readonly createdFrom?: Date;
  /** `created_at` < this moment. */
  readonly createdBefore?: Date;
  /** A substring of the `last_error` reason. */
  readonly errorContains?: string;
  /** All DEAD, only explicitly. */
  readonly all?: true;
}
