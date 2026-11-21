import { sql } from 'drizzle-orm';
import {
  type ExtraConfigColumn,
  index,
  integer,
  jsonb,
  type PgColumnBuilderBase,
  pgSchema,
  pgTable,
  primaryKey,
  text,
  uuid,
  varchar,
} from 'drizzle-orm/pg-core';

import { identifier } from '../config/config-identifier';
import { OUTBOX_COLUMN_LENGTH } from '../constants/outbox-column-length.constant';
import { OUTBOX_DEFAULTS } from '../constants/outbox-defaults.constant';
import { OUTBOX_ID_DEFAULT } from '../constants/outbox-id-default.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import { outboxConstraintName } from './outbox-constraint-name';
import { outboxIndexSpecs } from './outbox-index-specs';
import type { OutboxTableOptions } from './outbox-table-options.type';
import { naiveLocalTimestamp, zonedTimestamp } from './outbox-timestamp-columns';

/** Колонки таблицы. */
const columnsOf = (options: OutboxTableOptions) => {
  const timestamp = options.timestamps === OUTBOX_TIMESTAMP.naiveLocal ? naiveLocalTimestamp : zonedTimestamp;
  const id = uuid('id')
    .notNull()
    .default(sql.raw(options.idDefault ?? OUTBOX_ID_DEFAULT.genRandomUuid));
  return {
    // PRIMARY KEY колонки меняет только флаг построителя; приведение типа
    // оставляет у таблицы один тип при обоих способах объявить PK.
    id: options.primaryKeyName === undefined ? (id.primaryKey() as unknown as typeof id) : id,
    aggregateType: varchar('aggregate_type', { length: OUTBOX_COLUMN_LENGTH.aggregateType }).notNull(),
    aggregateId: varchar('aggregate_id', { length: OUTBOX_COLUMN_LENGTH.aggregateId }).notNull(),
    eventType: varchar('event_type', { length: OUTBOX_COLUMN_LENGTH.eventType }).notNull(),
    payload: jsonb('payload').notNull(),
    status: varchar('status', { length: OUTBOX_COLUMN_LENGTH.status })
      .notNull()
      .default(OUTBOX_STATUS.pending),
    attempts: integer('attempts').notNull().default(0),
    // Хранилище пишет max_attempts явно; DEFAULT — для чужих INSERT и снимка
    // drizzle-kit, и он тот же, что у настроек.
    maxAttempts: integer('max_attempts').notNull().default(OUTBOX_DEFAULTS.maxAttempts),
    nextAttemptAt: timestamp('next_attempt_at').notNull(),
    claimedAt: timestamp('claimed_at'),
    claimedBy: varchar('claimed_by', { length: OUTBOX_COLUMN_LENGTH.claimedBy }),
    publishedAt: timestamp('published_at'),
    lastError: text('last_error'),
    // DEFAULT остаётся ради формы существующих таблиц; библиотека пишет
    // `created_at` явно часами процесса (`OUTBOX_INSERTED_COLUMNS`).
    createdAt: timestamp('created_at').notNull().default(sql`now()`),
  };
};

/**
 * Таблица по колонкам: PK, индексы из `outboxIndexSpecs`. Обобщена по набору
 * колонок, чтобы тип таблицы знал колонку `headers`, когда она есть.
 */
const tableOf = <TColumns extends ReturnType<typeof columnsOf> & Record<string, PgColumnBuilderBase>>(
  options: OutboxTableOptions,
  columns: TColumns,
) => {
  const specs = outboxIndexSpecs(options);
  // Таблица в схеме — `pgSchema(…).table`; тип — как у `pgTable`: имя схемы
  // запросам drizzle нужно в рантайме, а не в типе таблицы.
  const table =
    options.schema === undefined
      ? pgTable
      : (pgSchema(identifier('schema', options.schema)).table as unknown as typeof pgTable);
  return table(options.name, columns, (t) => {
    // Колонки индексов — по имени колонки базы: список индексов один на схему,
    // DDL и проверку базы (`outboxIndexSpecs`).
    const byName = new Map<string, ExtraConfigColumn>(
      Object.values(t).map((column) => [(column as ExtraConfigColumn).name, column as ExtraConfigColumn]),
    );
    const column = (name: string): ExtraConfigColumn => {
      const found = byName.get(name);
      if (found === undefined) {
        throw new Error(`outbox: у таблицы нет колонки ${name}`);
      }
      return found;
    };
    return [
      ...(options.primaryKeyName === undefined
        ? []
        : [primaryKey({ name: options.primaryKeyName, columns: [column('id')] })]),
      ...specs.map((spec) => {
        const [first, ...rest] = spec.columns.map(column) as [ExtraConfigColumn, ...ExtraConfigColumn[]];
        const built = index(spec.name).on(first, ...rest);
        return spec.statuses === null
          ? built
          : built.where(
              sql`${column('status')} IN (${sql.raw(spec.statuses.map((status) => `'${status}'`).join(', '))})`,
            );
      }),
    ];
  });
};

/** Колонки таблицы с опцией `headers`. */
const columnsWithHeaders = (options: OutboxTableOptions) => ({
  ...columnsOf(options),
  headers: jsonb('headers').$type<Record<string, string>>(),
});

/**
 * Таблица outbox для схемы drizzle — то, что видит drizzle-kit и запросы
 * сервиса к этой таблице (разбор DEAD и т. п.). Хранилищу библиотеки схема не
 * нужна: оно пишет сырой SQL по имени таблицы.
 *
 * Сервис объявляет её в своей схеме: `export const outboxEvents =
 * defineOutboxTable({...})`, и `drizzle-kit generate` пишет миграцию. Для
 * ручной миграции — `outboxTableSql` с теми же опциями (их совпадение держит
 * db-спека схемы).
 *
 * PK двумя способами, потому что так их видит drizzle-kit: PRIMARY KEY
 * колонки и именованное ограничение — разные снимки, и неверный способ дал бы
 * миграцию «снять PK, поставить PK» на живой таблице.
 *
 * `headers: true` (литералом) — колонка `headers` есть и в типе таблицы
 * (`OutboxTableWithHeaders`); опция, известная только в рантайме (`boolean`),
 * даёт тип без неё — колонка тогда есть только в рантайме.
 */
export function defineOutboxTable(
  options: OutboxTableOptions & { readonly headers: true },
): ReturnType<typeof tableOf<ReturnType<typeof columnsWithHeaders>>>;
export function defineOutboxTable(
  options: OutboxTableOptions,
): ReturnType<typeof tableOf<ReturnType<typeof columnsOf>>>;
export function defineOutboxTable(options: OutboxTableOptions) {
  // Имя — идентификатор до 63 знаков: длиннее Postgres молча обрезал бы, и
  // таблица жила бы под другим именем, чем у хранилища.
  identifier('name', options.name);
  if (options.primaryKeyName !== undefined) {
    outboxConstraintName('primaryKeyName', options.primaryKeyName);
  }
  return options.headers === true
    ? tableOf(options, columnsWithHeaders(options))
    : tableOf(options, columnsOf(options));
}

/** Тип таблицы outbox для запросов сервиса. */
export type OutboxTable = ReturnType<typeof tableOf<ReturnType<typeof columnsOf>>>;

/** Тип таблицы outbox с колонкой `headers` (`defineOutboxTable({ …, headers: true })`). */
export type OutboxTableWithHeaders = ReturnType<typeof tableOf<ReturnType<typeof columnsWithHeaders>>>;
