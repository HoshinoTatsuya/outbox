import { customType } from 'drizzle-orm/pg-core';
import { types } from 'pg';
import { outboxValueText } from '../errors/outbox-value-text';
import type { OutboxTimestampColumn } from './outbox-timestamp-column.type';

/** Field widths of the wall time `YYYY-MM-DD HH:MM:SS.mmm`. */
const WIDTH = { year: 4, part: 2, milliseconds: 3 } as const;

const pad = (value: number, width: number = WIDTH.part): string => String(value).padStart(width, '0');

/**
 * A time column value is a moment: Invalid Date (and a non-Date from `as any`) is
 * refused here, with a reason, instead of the literal "0NaN-0NaN-…" the server
 * would reject in the text of someone else's INSERT.
 */
const moment = (value: unknown): Date => {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new RangeError(
      `outbox: time is Invalid Date: a time column was given something that is not a moment (${outboxValueText(value)})`,
    );
  }
  return value;
};

/** A moment as wall time of the process zone, without an offset. */
export const formatLocalTimestamp = (value: Date): string => {
  moment(value);
  return (
    `${pad(value.getFullYear(), WIDTH.year)}-${pad(value.getMonth() + 1)}-${pad(value.getDate())} ` +
    `${pad(value.getHours())}:${pad(value.getMinutes())}:${pad(value.getSeconds())}.` +
    pad(value.getMilliseconds(), WIDTH.milliseconds)
  );
};

/** A number (`±infinity` from the driver parser) → Date: the declared column type is Date. */
const asDate = (parsed: unknown): Date => (parsed instanceof Date ? parsed : new Date(Number(parsed)));

/**
 * `timestamp WITHOUT time zone` read and written as the LOCAL time of the
 * process, as the pg driver and TypeORM do. `timestamp()` from pg-core treats
 * a naive value as UTC and silently shifts the axis by the zone difference. Parsing uses the driver
 * parser; `dataType` is exactly `timestamp`, so that the drizzle-kit snapshot sees no
 * type change for a column declared that way before.
 */
export const naiveLocalTimestamp: OutboxTimestampColumn = customType<{
  data: Date;
  driverData: string | Date | number;
}>({
  dataType: () => 'timestamp',
  fromDriver: (value) =>
    value instanceof Date ? value : asDate(types.getTypeParser(types.builtins.TIMESTAMP)(String(value))),
  toDriver: (value) => {
    const raw: unknown = value;
    return typeof raw === 'number' ? raw : formatLocalTimestamp(value);
  },
});

/** `timestamp with time zone` with the same data type (Date) as the naive column. */
export const zonedTimestamp: OutboxTimestampColumn = customType<{
  data: Date;
  driverData: string | Date | number;
}>({
  dataType: () => 'timestamp with time zone',
  fromDriver: (value) =>
    value instanceof Date ? value : asDate(types.getTypeParser(types.builtins.TIMESTAMPTZ)(String(value))),
  toDriver: (value) => {
    const raw: unknown = value;
    return typeof raw === 'number' ? raw : moment(value).toISOString();
  },
});
