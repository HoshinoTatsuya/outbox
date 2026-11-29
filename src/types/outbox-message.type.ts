import type { OutboxStatus } from './outbox-status.type';

/**
 * An outbox table row as the store returns it: dates are Date (naive time
 * as the LOCAL time of the process, with the same parsing as the pg driver), the payload is the
 * value parsed by the driver ONCE (jsonb with a string inside stays a
 * string: the delivery must check it rather than get an object that was never
 * written).
 */
export interface OutboxMessage {
  readonly id: string;
  readonly aggregateType: string;
  readonly aggregateId: string;
  readonly eventType: string;
  readonly payload: unknown;
  readonly status: OutboxStatus;
  readonly attempts: number;
  readonly maxAttempts: number;
  readonly nextAttemptAt: Date;
  readonly claimedAt: Date | null;
  /** The claim token: pass marks apply only to rows with it. */
  readonly claimedBy: string | null;
  readonly publishedAt: Date | null;
  readonly lastError: string | null;
  readonly createdAt: Date;
  /** Event headers (the `headers` option); without the option or without headers, `null`. */
  readonly headers: Readonly<Record<string, string>> | null;
}
