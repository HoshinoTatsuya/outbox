import { customType } from 'drizzle-orm/pg-core';
import { types } from 'pg';
import { outboxValueText } from '../errors/outbox-value-text';

/** Ширина полей стенного времени `YYYY-MM-DD HH:MM:SS.mmm`. */
const WIDTH = { year: 4, part: 2, milliseconds: 3 } as const;

const pad = (value: number, width: number = WIDTH.part): string => String(value).padStart(width, '0');

/**
 * Значение колонки времени — момент: Invalid Date (и не-Date из `as any`) —
 * отказ здесь, с причиной, а не литерал «0NaN-0NaN-…», который отверг бы
 * сервер в тексте чужого INSERT.
 */
const moment = (value: unknown): Date => {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new RangeError(
      `outbox: время — Invalid Date: в колонку времени передан не момент (${outboxValueText(value)})`,
    );
  }
  return value;
};

/** Момент как стенное время зоны процесса, без смещения. */
export const formatLocalTimestamp = (value: Date): string => {
  moment(value);
  return (
    `${pad(value.getFullYear(), WIDTH.year)}-${pad(value.getMonth() + 1)}-${pad(value.getDate())} ` +
    `${pad(value.getHours())}:${pad(value.getMinutes())}:${pad(value.getSeconds())}.` +
    pad(value.getMilliseconds(), WIDTH.milliseconds)
  );
};

/** Число (`±infinity` от парсера драйвера) → Date: объявленный тип колонки — Date. */
const asDate = (parsed: unknown): Date => (parsed instanceof Date ? parsed : new Date(Number(parsed)));

/**
 * `timestamp WITHOUT time zone`, прочитанный и записанный как МЕСТНОЕ время
 * процесса — как у драйвера pg и TypeORM. `timestamp()` из pg-core трактует
 * naive-значение как UTC и сдвигает ось на разницу зон молча. Разбор — парсером
 * драйвера; `dataType` — ровно `timestamp`, чтобы снимок drizzle-kit не видел
 * смены типа у колонки, объявленной так раньше.
 */
export const naiveLocalTimestamp = customType<{ data: Date; driverData: string | Date | number }>({
  dataType: () => 'timestamp',
  fromDriver: (value) =>
    value instanceof Date ? value : asDate(types.getTypeParser(types.builtins.TIMESTAMP)(String(value))),
  toDriver: (value) => {
    const raw: unknown = value;
    return typeof raw === 'number' ? raw : formatLocalTimestamp(value);
  },
});

/** `timestamp with time zone` с тем же типом данных (Date), что и naive-колонка. */
export const zonedTimestamp = customType<{ data: Date; driverData: string | Date | number }>({
  dataType: () => 'timestamp with time zone',
  fromDriver: (value) =>
    value instanceof Date ? value : asDate(types.getTypeParser(types.builtins.TIMESTAMPTZ)(String(value))),
  toDriver: (value) => {
    const raw: unknown = value;
    return typeof raw === 'number' ? raw : moment(value).toISOString();
  },
});
