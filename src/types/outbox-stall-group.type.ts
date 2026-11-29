/** A group of types whose delivery is watched (`OutboxStallWatch`). */
export interface OutboxStallGroup {
  /** Group types; an empty list is refused (the group would always be silent). */
  readonly eventTypes: readonly string[];
  /** Waiting longer gives a `stalled` notice. */
  readonly lagMs: number;
}
