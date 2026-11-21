import type { SQL } from 'drizzle-orm';

/** Что нужно запросу захвата, кроме настроек. */
export interface OutboxClaimQueryInput {
  readonly table: SQL;
  /** Колонки ответа с псевдонимом `t`. */
  readonly returning: SQL;
  readonly now: Date;
  readonly stuckBefore: Date;
  readonly token: string;
  readonly limit: number;
  readonly excludeEventTypes: readonly string[];
}
