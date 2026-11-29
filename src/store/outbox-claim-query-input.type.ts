import type { SQL } from 'drizzle-orm';

/** What the claim query needs besides the settings. */
export interface OutboxClaimQueryInput {
  readonly table: SQL;
  /** Answer columns with the `t` alias. */
  readonly returning: SQL;
  readonly now: Date;
  readonly stuckBefore: Date;
  readonly token: string;
  readonly limit: number;
  readonly excludeEventTypes: readonly string[];
}
