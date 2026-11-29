import { types } from 'pg';

import type { OutboxQueryResult } from '../types/outbox-executor.type';
import type { OutboxMessage } from '../types/outbox-message.type';
import type { OutboxStatus } from '../types/outbox-status.type';

/** A table row as the driver returns it (database column names). */
type RawRow = Record<string, unknown>;

/**
 * Time from the answer → Date. drizzle over node-postgres returns timestamp as a STRING
 * (it disables the driver parser), so parsing uses the driver's own parser by
 * field type: naive `timestamp` as the LOCAL time of the process, `timestamptz` with
 * the offset. The same parser as the driver's, not a custom regex: the match
 * must be literal, including the truncation of microseconds.
 *
 * The parser returns `±infinity` as a NUMBER, while the declared type promises Date: a number
 * would crash the reader on `.getTime()`. It is wrapped into a Date (Invalid Date).
 */
export const decodeTimestamp = (value: unknown, dataTypeID: number | undefined): Date | null => {
  if (value === null || value === undefined) {
    return null;
  }
  if (value instanceof Date) {
    return value;
  }
  const parsed: unknown =
    typeof value === 'string' ? types.getTypeParser(dataTypeID ?? types.builtins.TIMESTAMP)(value) : value;
  if (typeof parsed === 'string') {
    // The driver time parser was overridden by the consumer (`setTypeParser(1114,
    // s => s)`): a string instead of a Date. `new Date(Number(string))` would give Invalid
    // Date silently, and deadline comparisons would become false: refuse with a reason.
    throw new Error(
      `outbox: time came as the string "${parsed}"; the pg parser of type ${String(dataTypeID)} is overridden; ` +
        'outbox expects a Date from the default driver parser',
    );
  }
  return parsed instanceof Date ? parsed : new Date(Number(parsed));
};

/** The answer field type by column name. */
export const fieldTypes = (result: OutboxQueryResult): Map<string, number> =>
  new Map((result.fields ?? []).map((field) => [field.name, field.dataTypeID]));

const required = (value: Date | null, column: string): Date => {
  if (value === null) {
    throw new Error(`outbox: column ${column} came as NULL`);
  }
  return value;
};

/** An answer row → an event. The payload is as the driver parsed it, ONCE. */
export const decodeOutboxRow = (raw: RawRow, types: Map<string, number>): OutboxMessage => {
  const at = (column: string): Date | null => decodeTimestamp(raw[column], types.get(column));
  return {
    id: String(raw.id),
    aggregateType: String(raw.aggregate_type),
    aggregateId: String(raw.aggregate_id),
    eventType: String(raw.event_type),
    payload: raw.payload,
    status: String(raw.status) as OutboxStatus,
    attempts: Number(raw.attempts),
    maxAttempts: Number(raw.max_attempts),
    nextAttemptAt: required(at('next_attempt_at'), 'next_attempt_at'),
    claimedAt: at('claimed_at'),
    claimedBy: raw.claimed_by === null || raw.claimed_by === undefined ? null : String(raw.claimed_by),
    publishedAt: at('published_at'),
    lastError: raw.last_error === null || raw.last_error === undefined ? null : String(raw.last_error),
    createdAt: required(at('created_at'), 'created_at'),
    headers:
      raw.headers === null || raw.headers === undefined
        ? null
        : (raw.headers as Readonly<Record<string, string>>),
  };
};
