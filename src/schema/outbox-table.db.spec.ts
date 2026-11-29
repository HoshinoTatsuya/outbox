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

/** A column as the catalog sees it. */
interface CatalogColumn {
  name: string;
  type: string;
  notNull: boolean;
  default: string | null;
}

/** Catalog type name → the name drizzle writes it with (`getSQLType`). */
const drizzleTypeName = (catalog: string): string =>
  catalog.replace(/^character varying/, 'varchar').replace(/^timestamp without time zone$/, 'timestamp');

/**
 * A partial index predicate is a set of string literals: the catalog writes
 * it as `status::text = ANY (ARRAY[...])`, drizzle as `IN (...)`, and
 * comparing texts would be about formatting, not meaning.
 */
const literalsOf = (predicate: string | null): string[] | null =>
  predicate === null ? null : [...predicate.matchAll(/'([^']*)'/g)].map((match) => match[1] ?? '').sort();

/** A row from the drizzle schema in the same form. */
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
    // Both ways of declaring the PK as a list: a column with PRIMARY KEY next to
    // a named constraint would give two PKs, and the comparison with the catalog must
    // see this, not choose one of the two.
    primaryKeys: [
      ...config.primaryKeys.map((key) => key.getName()),
      ...config.columns.filter((column) => column.primary).map(() => `${options.name}_pkey`),
    ],
  };
};

/** The catalog type of a time column for the options mode. */
const catalogTime = (options: OutboxTableOptions): string =>
  options.timestamps === OUTBOX_TIMESTAMP.naiveLocal
    ? 'timestamp without time zone'
    : 'timestamp with time zone';

const VARIANTS: Array<[string, OutboxTableOptions]> = [
  ['new table', { name: 'ob_new', timestamps: OUTBOX_TIMESTAMP.zoned }],
  [
    'naive time, column PK',
    {
      name: 'ob_naive',
      timestamps: OUTBOX_TIMESTAMP.naiveLocal,
      indexNames: { statusNextAttempt: 'IDX_ob_naive_next', statusPublishedAt: 'IDX_ob_naive_published' },
    },
  ],
  [
    'naive time, named PK, uuid-ossp, window index',
    {
      name: 'ob_named',
      timestamps: OUTBOX_TIMESTAMP.naiveLocal,
      primaryKeyName: 'PK_ob_named',
      idDefault: OUTBOX_ID_DEFAULT.uuidGenerateV4,
      indexNames: { aggregateEvent: 'IDX_ob_named_aggregate_event' },
    },
  ],
  [
    'all optional parts: headers, aggregate order, fairness, coalescing window',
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
 * The drizzle schema (`defineOutboxTable`) and the manual migration DDL (`outboxTableSql`)
 * with the same options describe one table: checked against the database catalog, not
 * by comparing strings. Time is checked by meaning: a naive column stores the wall time of the
 * process even with a different server zone.
 */
describeDb('Outbox table: drizzle schema and DDL', () => {
  let database: TestDatabase;

  /** DDL inside the check, not in beforeAll: then its execution belongs to the test. */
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

  it('the fixture did not degenerate: the process zone is not UTC, the server zone is UTC', async () => {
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
    '%s: columns, NOT NULL, DEFAULT, PK and indexes match the drizzle schema',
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
      // The comparison did not degenerate: the time type in the catalog is exactly the one set by
      // the mode, for EVERY time column (otherwise both sides could match
      // on the same wrong type), there is exactly one PK, the coalescing window index exists
      // exactly when its name is set.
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
      // The catalog agrees with the store check: not a single finding on the table from the DDL.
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
      // The sample did not degenerate: the partial claim order index exists and was compared by predicate.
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
    '%s: a write through the drizzle schema and through the store is one moment; the database has %s',
    async (_label, name, timestamps, stored) => {
      const options = VARIANTS.find(([, variant]) => variant.name === name)?.[1];
      if (options === undefined) {
        throw new Error(`no variant ${name}`);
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

  it('schema: the DDL creates the table and indexes in its own schema, the drizzle schema is in the same one, the store sees it; an invalid schema name is refused', async () => {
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

  it('DDL: statements are separated as in drizzle-kit migrations; a table name outside [a-z_] is refused', () => {
    const ddl = outboxTableSql({ name: 'ob_x', timestamps: OUTBOX_TIMESTAMP.zoned });

    expect(
      ddl.split('--> statement-breakpoint').map((part) => part.trim().split(' ').slice(0, 2).join(' ')),
    ).toEqual(['CREATE TABLE', 'CREATE INDEX', 'CREATE INDEX', 'CREATE INDEX']);
    expect(() => outboxTableSql({ name: 'ob; DROP', timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow('name');
    expect(() => defineOutboxTable({ name: 'Ob', timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow('name');
  });

  it('a derived index name longer than 63 bytes is refused: Postgres would truncate it silently', () => {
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

  it('a table name longer than 63 characters is refused both in DDL and in the schema, even with index names set', async () => {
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
    // 63 is the limit: the table is created under THE SAME name, and the store finds it.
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
    ['primaryKeyName longer than 63 bytes', { primaryKeyName: `pk_${'x'.repeat(61)}` }, 'primaryKeyName'],
    ['primaryKeyName with a quote', { primaryKeyName: 'pk"; DROP TABLE users; --' }, 'primaryKeyName'],
    [
      'an index name with a quote',
      { indexNames: { claimOrder: 'c"; DROP TABLE users; --' } },
      'indexNames.claimOrder',
    ],
  ])(
    '%s is refused both in DDL and in the schema: the name goes into DDL in quotes',
    (_label, extra, field) => {
      const options = { name: 'ob_names', timestamps: OUTBOX_TIMESTAMP.zoned, ...extra };

      expect(() => outboxTableSql(options)).toThrow(field);
      expect(() => defineOutboxTable(options)).toThrow(field);
    },
  );

  it('a constraint name with its own case and characters of an existing schema is accepted', () => {
    const options = {
      name: 'ob_names',
      timestamps: OUTBOX_TIMESTAMP.zoned,
      primaryKeyName: 'Ob-Names PK',
      indexNames: { claimOrder: 'Ob Claim-Order' },
    };

    expect(outboxTableSql(options)).toContain('CONSTRAINT "Ob-Names PK" PRIMARY KEY("id")');
    expect(getTableConfig(defineOutboxTable(options)).primaryKeys[0]?.getName()).toBe('Ob-Names PK');
  });

  it('DEFAULT max_attempts in the DDL and the schema comes from OUTBOX_DEFAULTS, not a second literal', () => {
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
    'time %s: Invalid Date in a column is refused with a reason at the source, not a "0NaN-…" literal for the server',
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
        'outbox: time is Invalid Date',
      ]);
    },
  );

  // The name goes into DDL raw: the check must hold BOTH ends of the string. A tail
  // after the name and a head before it, each form in both functions.
  it.each([
    ['a tail after the name', 'ob; DROP TABLE users; --'],
    ['a head before the name', 'DROP TABLE users; ob'],
    ['a digit at the start', '1ob'],
    ['a newline at the end', 'ob\n'],
  ])('table name: %s is refused both in DDL and in the drizzle schema', (_label, name) => {
    expect(() => outboxTableSql({ name, timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow(OutboxConfigError);
    expect(() => defineOutboxTable({ name, timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow(OutboxConfigError);
  });
});
