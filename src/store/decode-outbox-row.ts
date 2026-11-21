import { types } from 'pg';

import type { OutboxQueryResult } from '../types/outbox-executor.type';
import type { OutboxMessage } from '../types/outbox-message.type';
import type { OutboxStatus } from '../types/outbox-status.type';

/** Строка таблицы, как её отдаёт драйвер (имена колонок базы). */
type RawRow = Record<string, unknown>;

/**
 * Время из ответа → Date. drizzle над node-postgres отдаёт timestamp СТРОКОЙ
 * (он отключает парсер драйвера), поэтому разбор — парсером самого драйвера по
 * типу поля: naive `timestamp` — как МЕСТНОЕ время процесса, `timestamptz` — со
 * смещением. Тот же парсер, что у драйвера, а не своя регулярка: совпадение
 * обязано быть буквальным, включая усечение микросекунд.
 *
 * `±infinity` парсер отдаёт ЧИСЛОМ, а объявленный тип обещает Date: число
 * уронило бы читателя на `.getTime()`. Оно оборачивается в Date (Invalid Date).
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
    // Парсер времени драйвера переопределён потребителем (`setTypeParser(1114,
    // s => s)`): строка вместо Date. `new Date(Number(строка))` дал бы Invalid
    // Date молча, и сравнения сроков стали бы ложными — отказ с причиной.
    throw new Error(
      `outbox: время пришло строкой «${parsed}» — парсер типа ${String(dataTypeID)} в pg переопределён; ` +
        'outbox ждёт Date от парсера драйвера по умолчанию',
    );
  }
  return parsed instanceof Date ? parsed : new Date(Number(parsed));
};

/** Тип поля ответа по имени колонки. */
export const fieldTypes = (result: OutboxQueryResult): Map<string, number> =>
  new Map((result.fields ?? []).map((field) => [field.name, field.dataTypeID]));

const required = (value: Date | null, column: string): Date => {
  if (value === null) {
    throw new Error(`outbox: колонка ${column} пришла NULL`);
  }
  return value;
};

/** Строка ответа → событие. payload — как разобрал драйвер, ОДИН раз. */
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
