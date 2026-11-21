import type { SQL } from 'drizzle-orm';
import { getTableConfig, type PgColumn, PgDialect } from 'drizzle-orm/pg-core';

import { OUTBOX_ID_DEFAULT } from '../constants/outbox-id-default.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { OutboxStore } from '../store/outbox-store';
import { createTestDatabase, describeDb, type TestDatabase } from '../testing/outbox-test-database';
import { defineOutboxTable } from './define-outbox-table';
import type { OutboxTableOptions } from './outbox-table-options.type';
import { outboxTableSql } from './outbox-table-sql';

/** Колонка, как её видит каталог. */
interface CatalogColumn {
  name: string;
  type: string;
  notNull: boolean;
  default: string | null;
}

/** Имя типа каталога → имя, которым его пишет drizzle (`getSQLType`). */
const drizzleTypeName = (catalog: string): string =>
  catalog.replace(/^character varying/, 'varchar').replace(/^timestamp without time zone$/, 'timestamp');

/**
 * Предикат частичного индекса — множество строковых литералов: каталог пишет
 * его как `status::text = ANY (ARRAY[...])`, drizzle — как `IN (...)`, и
 * сравнение текстов говорило бы о форматировании, а не о смысле.
 */
const literalsOf = (predicate: string | null): string[] | null =>
  predicate === null ? null : [...predicate.matchAll(/'([^']*)'/g)].map((match) => match[1] ?? '').sort();

/** Строка из drizzle-схемы в том же виде. */
const fromSchema = (options: OutboxTableOptions) => {
  const config = getTableConfig(defineOutboxTable(options));
  return {
    columns: config.columns
      .map((column) => ({
        name: column.name,
        type: column.getSQLType(),
        notNull: column.notNull,
        hasDefault: column.hasDefault,
      }))
      .sort((a, b) => a.name.localeCompare(b.name)),
    indexes: config.indexes
      .map((index) => ({
        name: index.config.name,
        columns: index.config.columns.map((column) => (column as PgColumn).name),
        predicate: literalsOf(
          index.config.where === undefined ? null : new PgDialect().sqlToQuery(index.config.where as SQL).sql,
        ),
      }))
      .sort((a, b) => String(a.name).localeCompare(String(b.name))),
    // Оба способа объявить PK — списком: колонка с PRIMARY KEY рядом с
    // именованным ограничением дала бы два PK, и сравнение с каталогом обязано
    // это увидеть, а не выбрать одно из двух.
    primaryKeys: [
      ...config.primaryKeys.map((key) => key.getName()),
      ...config.columns.filter((column) => column.primary).map(() => `${options.name}_pkey`),
    ],
  };
};

/** Тип колонки времени в каталоге для режима опций. */
const catalogTime = (options: OutboxTableOptions): string =>
  options.timestamps === OUTBOX_TIMESTAMP.naiveLocal
    ? 'timestamp without time zone'
    : 'timestamp with time zone';

const VARIANTS: Array<[string, OutboxTableOptions]> = [
  ['новая таблица', { name: 'ob_new', timestamps: OUTBOX_TIMESTAMP.zoned }],
  [
    'naive-время, PK колонки',
    {
      name: 'ob_naive',
      timestamps: OUTBOX_TIMESTAMP.naiveLocal,
      indexNames: { statusNextAttempt: 'IDX_ob_naive_next', statusPublishedAt: 'IDX_ob_naive_published' },
    },
  ],
  [
    'naive-время, именованный PK, uuid-ossp, индекс окна',
    {
      name: 'ob_named',
      timestamps: OUTBOX_TIMESTAMP.naiveLocal,
      primaryKeyName: 'PK_ob_named',
      idDefault: OUTBOX_ID_DEFAULT.uuidGenerateV4,
      indexNames: { aggregateEvent: 'IDX_ob_named_aggregate_event' },
    },
  ],
  [
    'все необязательные части: заголовки, порядок агрегата, справедливость, окно слияния',
    {
      name: 'ob_full',
      timestamps: OUTBOX_TIMESTAMP.zoned,
      headers: true,
      indexNames: {
        aggregateEvent: 'ob_full_aggregate_event_idx',
        aggregateOrder: 'ob_full_aggregate_order_idx',
        fairness: 'ob_full_fairness_idx',
      },
    },
  ],
];

/**
 * Схема drizzle (`defineOutboxTable`) и DDL ручной миграции (`outboxTableSql`)
 * с одними опциями описывают одну таблицу: проверяется по каталогу базы, а не
 * сравнением строк. Время — по сути: naive-колонка хранит стенное время
 * процесса и при другой зоне сервера.
 */
describeDb('Таблица outbox: схема drizzle и DDL', () => {
  let database: TestDatabase;

  /** DDL — внутри проверки, а не в beforeAll: тогда его исполнение принадлежит тесту. */
  const createTable = async (options: OutboxTableOptions): Promise<void> => {
    await database.pool.query(`DROP TABLE IF EXISTS ${options.name}`);
    await database.pool.query(outboxTableSql(options).replaceAll('--> statement-breakpoint', ''));
  };

  beforeAll(async () => {
    database = await createTestDatabase();
    await database.pool.query('CREATE EXTENSION IF NOT EXISTS "uuid-ossp"');
  });

  afterAll(async () => {
    await database?.drop();
  });

  it('фикстура не выродилась: зона процесса — не UTC, зона сервера — UTC', async () => {
    const { rows } = await database.pool.query<{ zone: string }>(
      "SELECT current_setting('TimeZone') AS zone",
    );

    expect({
      processOffset: new Date('2026-11-01T12:00:00Z').getTimezoneOffset() !== 0,
      server: rows[0]?.zone,
    }).toEqual({
      processOffset: true,
      server: 'UTC',
    });
  });

  it.each(VARIANTS)(
    '%s: колонки, NOT NULL, DEFAULT, PK и индексы совпадают со схемой drizzle',
    async (_label, options) => {
      await createTable(options);
      const { rows: columns } = await database.pool.query<CatalogColumn>(
        `SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, a.attnotnull AS "notNull",
              pg_get_expr(d.adbin, d.adrelid) AS default
         FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
        WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attname`,
        [options.name],
      );
      const { rows: indexes } = await database.pool.query<{
        name: string;
        primary: boolean;
        columns: string[];
        predicate: string | null;
      }>(
        `SELECT c.relname AS name, i.indisprimary AS primary,
              array(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY k(n, o)
                      JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.n ORDER BY k.o) AS columns,
              pg_get_expr(i.indpred, i.indrelid) AS predicate
         FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
        WHERE i.indrelid = $1::regclass ORDER BY c.relname`,
        [options.name],
      );
      const schema = fromSchema(options);

      expect(
        columns
          .map((column) => ({
            name: column.name,
            type: drizzleTypeName(column.type),
            notNull: column.notNull,
            hasDefault: column.default !== null,
          }))
          .sort((a, b) => a.name.localeCompare(b.name)),
      ).toEqual(schema.columns);
      expect({
        indexes: indexes
          .filter((index) => !index.primary)
          .map((index) => ({
            name: index.name,
            columns: index.columns,
            predicate: literalsOf(index.predicate),
          }))
          .sort((a, b) => a.name.localeCompare(b.name)),
        primaryKeys: indexes.filter((index) => index.primary).map((index) => index.name),
      }).toEqual({ indexes: schema.indexes, primaryKeys: schema.primaryKeys });
      // Сверка не выродилась: тип времени в каталоге — ровно тот, что задан
      // режимом, у КАЖДОЙ колонки времени (иначе обе стороны могли бы совпасть
      // на одном и том же неверном типе), PK ровно один, индекс окна слияния —
      // ровно когда задано его имя.
      expect(
        columns.filter((column) => column.name.endsWith('_at')).map((column) => [column.name, column.type]),
      ).toEqual(
        ['claimed_at', 'created_at', 'next_attempt_at', 'published_at'].map((name) => [
          name,
          catalogTime(options),
        ]),
      );
      expect(schema.primaryKeys).toEqual([options.primaryKeyName ?? `${options.name}_pkey`]);
      expect(schema.indexes.map((index) => index.name)).toContain(
        options.indexNames?.claimOrder ?? `${options.name}_claim_order_idx`,
      );
      for (const key of ['aggregateEvent', 'aggregateOrder', 'fairness'] as const) {
        expect(schema.indexes.some((index) => index.name === options.indexNames?.[key])).toBe(
          options.indexNames?.[key] !== undefined,
        );
      }
      expect(columns.some((column) => column.name === 'headers')).toBe(options.headers === true);
      // Каталог согласен с проверкой хранилища: ни одной находки на таблице из DDL.
      const store = new OutboxStore(database.db, {
        table: options.name,
        ...(options.indexNames?.aggregateEvent === undefined
          ? {}
          : {
              coalescing: {
                lockNamespace: 1,
                rules: { t: { quietMs: 1, maxDelayMs: 1, merge: (a: unknown) => a } },
              },
            }),
        ...(options.indexNames?.aggregateOrder === undefined ? {} : { ordering: 'aggregate' as const }),
        ...(options.indexNames?.fairness === undefined ? {} : { fairness: 'aggregate-type' as const }),
      });
      await expect(store.checkIndexes(options.indexNames)).resolves.toEqual([]);
      const idDefault = columns.find((column) => column.name === 'id')?.default;
      expect(idDefault).toBe(options.idDefault ?? OUTBOX_ID_DEFAULT.genRandomUuid);
      // Выборка не выродилась: частичный индекс порядка захвата есть и сравнён по предикату.
      expect(
        schema.indexes.filter(
          (index) => index.name === (options.indexNames?.claimOrder ?? `${options.name}_claim_order_idx`),
        ),
      ).toEqual([
        expect.objectContaining({
          columns: ['created_at', 'id'],
          predicate: [OUTBOX_STATUS.dispatching, OUTBOX_STATUS.pending].sort(),
        }),
      ]);
    },
  );

  it.each([
    ['naive', 'ob_naive', OUTBOX_TIMESTAMP.naiveLocal, '2026-11-01 15:00:00'],
    ['zoned', 'ob_new', OUTBOX_TIMESTAMP.zoned, '2026-11-01 12:00:00+00'],
  ] as const)(
    '%s: запись через схему drizzle и через хранилище — один момент; в базе — %s',
    async (_label, name, timestamps, stored) => {
      const options = VARIANTS.find(([, variant]) => variant.name === name)?.[1];
      if (options === undefined) {
        throw new Error(`нет варианта ${name}`);
      }
      await createTable(options);
      const table = defineOutboxTable({ name, timestamps });
      const moment = new Date('2026-11-01T12:00:00.000Z');
      await database.db.insert(table).values({
        aggregateType: 'agg',
        aggregateId: 'drizzle',
        eventType: 't',
        payload: {},
        nextAttemptAt: moment,
        createdAt: moment,
      });
      const store = new OutboxStore(database.db, { table: name });
      await database.db.transaction((tx) =>
        store.enqueue(
          tx,
          [{ aggregateType: 'agg', aggregateId: 'store', eventType: 't', payload: {} }],
          moment,
        ),
      );

      const { rows } = await database.pool.query<{ id: string; text: string }>(
        `SELECT aggregate_id AS id, created_at::text AS text FROM ${name} ORDER BY aggregate_id`,
      );
      const claimed = await store.claimBatch(10, moment);
      const viaDrizzle = await database.db.select().from(table);

      expect(rows).toEqual([
        { id: 'drizzle', text: stored },
        { id: 'store', text: stored },
      ]);
      expect(claimed.map((message) => message.createdAt)).toEqual([moment, moment]);
      expect(viaDrizzle.map((row) => [row.createdAt, row.status])).toEqual([
        [moment, OUTBOX_STATUS.dispatching],
        [moment, OUTBOX_STATUS.dispatching],
      ]);
    },
  );

  it('schema: DDL создаёт таблицу и индексы в своей схеме, схема drizzle — в ней же, хранилище её видит; негодное имя схемы — отказ', async () => {
    const options: OutboxTableOptions = {
      name: 'ob_in_schema',
      schema: 'ob_app',
      timestamps: OUTBOX_TIMESTAMP.zoned,
    };
    await database.pool.query('CREATE SCHEMA IF NOT EXISTS ob_app');
    for (const statement of outboxTableSql(options).split('--> statement-breakpoint')) {
      await database.pool.query(statement);
    }

    const { rows } = await database.pool.query<{ inSchema: boolean; inPublic: boolean; indexes: number }>(
      `SELECT to_regclass('ob_app.ob_in_schema') IS NOT NULL AS "inSchema",
              to_regclass('public.ob_in_schema') IS NOT NULL AS "inPublic",
              (SELECT count(*)::int FROM pg_indexes WHERE schemaname = 'ob_app' AND tablename = 'ob_in_schema') AS indexes`,
    );
    const store = new OutboxStore(database.db, { table: 'ob_in_schema', schema: 'ob_app' });

    expect(rows).toEqual([{ inSchema: true, inPublic: false, indexes: 4 }]);
    expect(getTableConfig(defineOutboxTable(options)).schema).toBe('ob_app');
    await expect(store.checkIndexes()).resolves.toEqual([]);
    expect(() => outboxTableSql({ ...options, schema: 'ob"; DROP' })).toThrow('schema');
    expect(() => defineOutboxTable({ ...options, schema: 'Ob' })).toThrow('schema');
  });

  it('DDL: инструкции разделены как в миграциях drizzle-kit; имя таблицы вне [a-z_] — отказ', () => {
    const ddl = outboxTableSql({ name: 'ob_x', timestamps: OUTBOX_TIMESTAMP.zoned });

    expect(
      ddl.split('--> statement-breakpoint').map((part) => part.trim().split(' ').slice(0, 2).join(' ')),
    ).toEqual(['CREATE TABLE', 'CREATE INDEX', 'CREATE INDEX', 'CREATE INDEX']);
    expect(() => outboxTableSql({ name: 'ob; DROP', timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow('name');
    expect(() => defineOutboxTable({ name: 'Ob', timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow('name');
  });

  it('производное имя индекса длиннее 63 байт — отказ: Postgres обрезал бы его молча', () => {
    const name = `t${'x'.repeat(40)}`;

    expect(() => outboxTableSql({ name, timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow(
      'indexNames.statusNextAttempt',
    );
    expect(() => defineOutboxTable({ name, timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow(OutboxConfigError);
    expect(() =>
      outboxTableSql({
        name,
        timestamps: OUTBOX_TIMESTAMP.zoned,
        indexNames: { statusNextAttempt: 'a_next', statusPublishedAt: 'a_published', claimOrder: 'a_claim' },
      }),
    ).not.toThrow();
  });

  it('имя таблицы длиннее 63 знаков — отказ и в DDL, и в схеме, даже с заданными именами индексов', async () => {
    const indexNames = {
      statusNextAttempt: 'l_next',
      statusPublishedAt: 'l_published',
      claimOrder: 'l_claim',
    };
    const long = `t${'x'.repeat(63)}`;
    const edge = `t${'x'.repeat(62)}`;

    expect(() => outboxTableSql({ name: long, timestamps: OUTBOX_TIMESTAMP.zoned, indexNames })).toThrow(
      OutboxConfigError,
    );
    expect(() => defineOutboxTable({ name: long, timestamps: OUTBOX_TIMESTAMP.zoned, indexNames })).toThrow(
      OutboxConfigError,
    );
    // 63 — предел: таблица создаётся под ТЕМ ЖЕ именем, и хранилище её находит.
    await database.pool.query(
      outboxTableSql({ name: edge, timestamps: OUTBOX_TIMESTAMP.zoned, indexNames }).replaceAll(
        '--> statement-breakpoint',
        '',
      ),
    );
    const { rows } = await database.pool.query<{ name: string }>(
      `SELECT relname AS name FROM pg_class WHERE relname LIKE 'txxx%' AND relkind = 'r'`,
    );
    expect(rows).toEqual([{ name: edge }]);
    await expect(new OutboxStore(database.db, { table: edge }).backlogStats()).resolves.toMatchObject({
      pending: 0,
    });
  });

  it.each([
    ['primaryKeyName длиннее 63 байт', { primaryKeyName: `pk_${'x'.repeat(61)}` }, 'primaryKeyName'],
    ['primaryKeyName с кавычкой', { primaryKeyName: 'pk"; DROP TABLE users; --' }, 'primaryKeyName'],
    [
      'имя индекса с кавычкой',
      { indexNames: { claimOrder: 'c"; DROP TABLE users; --' } },
      'indexNames.claimOrder',
    ],
  ])('%s — отказ и в DDL, и в схеме: имя идёт в DDL в кавычках', (_label, extra, field) => {
    const options = { name: 'ob_names', timestamps: OUTBOX_TIMESTAMP.zoned, ...extra };

    expect(() => outboxTableSql(options)).toThrow(field);
    expect(() => defineOutboxTable(options)).toThrow(field);
  });

  it('имя ограничения со своим регистром и знаками существующей схемы — принимается', () => {
    const options = {
      name: 'ob_names',
      timestamps: OUTBOX_TIMESTAMP.zoned,
      primaryKeyName: 'Ob-Names PK',
      indexNames: { claimOrder: 'Ob Claim-Order' },
    };

    expect(outboxTableSql(options)).toContain('CONSTRAINT "Ob-Names PK" PRIMARY KEY("id")');
    expect(getTableConfig(defineOutboxTable(options)).primaryKeys[0]?.getName()).toBe('Ob-Names PK');
  });

  it('DEFAULT max_attempts в DDL и схеме — из OUTBOX_DEFAULTS, а не второй литерал', () => {
    jest.isolateModules(() => {
      jest.doMock('../constants/outbox-defaults.constant', () => ({
        OUTBOX_DEFAULTS: {
          ...jest.requireActual('../constants/outbox-defaults.constant').OUTBOX_DEFAULTS,
          maxAttempts: 7,
        },
      }));
      const sqlOf: typeof outboxTableSql = require('./outbox-table-sql').outboxTableSql;
      const schemaOf: typeof defineOutboxTable = require('./define-outbox-table').defineOutboxTable;
      const options = { name: 'ob_default', timestamps: OUTBOX_TIMESTAMP.zoned };

      const column = getTableConfig(schemaOf(options)).columns.find((item) => item.name === 'max_attempts');

      expect({
        ddl: sqlOf(options).includes('"max_attempts" integer DEFAULT 7 NOT NULL'),
        schema: column?.default,
      }).toEqual({ ddl: true, schema: 7 });
    });
  });

  it.each([OUTBOX_TIMESTAMP.naiveLocal, OUTBOX_TIMESTAMP.zoned])(
    'время %s: Invalid Date в колонку — отказ с причиной у источника, а не литерал «0NaN-…» для сервера',
    (timestamps) => {
      const column = getTableConfig(defineOutboxTable({ name: 'ob_t', timestamps })).columns.find(
        (item) => item.name === 'next_attempt_at',
      );

      const error = (() => {
        try {
          return { value: column?.mapToDriverValue(new Date(Number.NaN)) };
        } catch (failure) {
          return failure;
        }
      })();

      expect([(error as Error).name, String((error as Error).message).slice(0, 28)]).toEqual([
        'RangeError',
        'outbox: время — Invalid Date',
      ]);
    },
  );

  // Имя идёт в DDL сырым: проверка обязана держать ОБА конца строки. Хвост
  // после имени и голова перед ним — каждая форма в обеих функциях.
  it.each([
    ['хвост после имени', 'ob; DROP TABLE users; --'],
    ['голова перед именем', 'DROP TABLE users; ob'],
    ['цифра в начале', '1ob'],
    ['перевод строки в конце', 'ob\n'],
  ])('имя таблицы: %s — отказ и в DDL, и в схеме drizzle', (_label, name) => {
    expect(() => outboxTableSql({ name, timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow(OutboxConfigError);
    expect(() => defineOutboxTable({ name, timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow(OutboxConfigError);
  });
});
