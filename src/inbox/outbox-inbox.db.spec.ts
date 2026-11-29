import { getTableConfig } from 'drizzle-orm/pg-core';

import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { asTransaction } from '../testing/as-transaction';
import {
  closeTransaction,
  createTestDatabase,
  describeDb,
  openTransaction,
  rejectionOf,
  type TestDatabase,
  waitForLockWaiters,
} from '../testing/outbox-test-database';
import type { OutboxTransaction } from '../types/outbox-transaction.type';
import { defineInboxTable } from './define-inbox-table';
import { inboxTableSql } from './inbox-table-sql';
import { OutboxInbox } from './outbox-inbox';

const TABLE = 'ob_inbox';
const NOW = new Date('2026-11-01T12:00:00.000Z');

/** Inbox on a real database: exactly one processing effect per (consumer, message). */
describeDb('OutboxInbox', () => {
  let database: TestDatabase;
  let inbox: OutboxInbox;

  const effects = async (): Promise<string[]> =>
    (await database.pool.query<{ note: string }>('SELECT note FROM effects ORDER BY note')).rows.map(
      (row) => row.note,
    );
  const processInTx = (consumer: string, messageId: string, note: string) =>
    database.db.transaction((tx) =>
      inbox.once(tx, consumer, messageId, async () => {
        await tx.execute(`INSERT INTO effects VALUES ('${note}')`);
        return note;
      }),
    );

  beforeAll(async () => {
    database = await createTestDatabase();
    await database.pool.query(
      inboxTableSql({ name: TABLE, timestamps: OUTBOX_TIMESTAMP.zoned }).replaceAll(
        '--> statement-breakpoint',
        '',
      ),
    );
    await database.pool.query('CREATE TABLE effects (note text NOT NULL)');
    inbox = new OutboxInbox(database.db, { table: TABLE });
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await database.pool.query(`TRUNCATE ${TABLE}, effects`);
  });

  it('first delivery is processed in the receiver transaction; a repeat is skipped; another consumer processes its own', async () => {
    const first = await processInTx('billing', 'm-1', 'billing:1');
    const repeat = await processInTx('billing', 'm-1', 'billing:again');
    const other = await processInTx('audit', 'm-1', 'audit:1');

    expect({ first, repeat, other }).toEqual({
      first: { processed: true, result: 'billing:1' },
      repeat: { processed: false },
      other: { processed: true, result: 'audit:1' },
    });
    expect(await effects()).toEqual(['audit:1', 'billing:1']);
    await expect(inbox.seen('billing', 'm-1')).resolves.toBe(true);
  });

  it('processing failed: the mark is rolled back too, a repeat processes again', async () => {
    const failure = await rejectionOf(
      database.db.transaction((tx) =>
        inbox.once(tx, 'billing', 'm-2', async () => {
          await tx.execute(`INSERT INTO effects VALUES ('half-done')`);
          throw new Error('processing failure');
        }),
      ),
    );
    const retry = await processInTx('billing', 'm-2', 'billing:2');

    expect((failure as Error).message).toBe('processing failure');
    expect(retry).toEqual({ processed: true, result: 'billing:2' });
    expect(await effects()).toEqual(['billing:2']);
  });

  it('two simultaneous repeats of one message: the second waits for the COMMIT of the first and skips processing', async () => {
    const holder = await openTransaction(database.url);
    try {
      await holder.query(
        `INSERT INTO ${TABLE} (consumer, message_id, processed_at) VALUES ('billing', 'm-3', now())`,
      );
      await holder.query(`INSERT INTO effects VALUES ('first')`);
      const second = processInTx('billing', 'm-3', 'second');
      await waitForLockWaiters(database.pool, 'ON CONFLICT', 1);
      await holder.query('COMMIT');

      expect(await second).toEqual({ processed: false });
    } finally {
      await closeTransaction(holder);
    }
    expect(await effects()).toEqual(['first']);
  });

  it('schema: the DDL and the drizzle schema in their own schema, inbox with the same schema works', async () => {
    const options = { name: 'inbox_in_schema', schema: 'inbox_app', timestamps: OUTBOX_TIMESTAMP.zoned };
    await database.pool.query('CREATE SCHEMA IF NOT EXISTS inbox_app');
    for (const statement of inboxTableSql(options).split('--> statement-breakpoint')) {
      await database.pool.query(statement);
    }
    const scoped = new OutboxInbox(database.db, { table: 'inbox_in_schema', schema: 'inbox_app' });

    const outcome = await database.db.transaction((tx) => scoped.once(tx, 'c', 'm', async () => 'done'));
    const { rows } = await database.pool.query<{ inSchema: boolean; n: number }>(
      `SELECT to_regclass('inbox_app.inbox_in_schema') IS NOT NULL AS "inSchema",
              (SELECT count(*)::int FROM inbox_app.inbox_in_schema) AS n`,
    );

    expect({ outcome, rows, schema: getTableConfig(defineInboxTable(options)).schema }).toEqual({
      outcome: { processed: true, result: 'done' },
      rows: [{ inSchema: true, n: 1 }],
      schema: 'inbox_app',
    });
    expect(() => inboxTableSql({ ...options, schema: 'x"y' })).toThrow('schema');
  });

  it('the root database instead of a transaction, empty keys: refused before the query', async () => {
    const errors = [
      await rejectionOf(inbox.once(database.db as unknown as OutboxTransaction, 'c', 'm', async () => 1)),
      await rejectionOf(inbox.once(asTransaction(database.db), '', 'm', async () => 1)),
      await rejectionOf(inbox.once(asTransaction(database.db), 'c', 'x'.repeat(129), async () => 1)),
    ];

    expect(errors.map((error) => (error as Error).name)).toEqual(['TypeError', 'RangeError', 'RangeError']);
    expect((await database.pool.query(`SELECT count(*)::int AS n FROM ${TABLE}`)).rows).toEqual([{ n: 0 }]);
  });

  it('seen: unusable keys are refused before the query, as in once', async () => {
    const errors = [
      await rejectionOf(inbox.seen(undefined as unknown as string, 'm')),
      await rejectionOf(inbox.seen('c', '')),
      await rejectionOf(inbox.seen('x'.repeat(129), 'm')),
      await rejectionOf(inbox.seen('c', 'm\u0000')),
      // The driver would replace a lone surrogate with U+FFFD: the stored key ≠ the key in JS.
      await rejectionOf(inbox.seen('c\ud800', 'm')),
      await rejectionOf(inbox.once(asTransaction(database.db), 'c', 'm\udc00', async () => 1)),
    ];

    expect(errors.map((error) => (error as Error).name)).toEqual([
      'RangeError',
      'RangeError',
      'RangeError',
      'RangeError',
      'RangeError',
      'RangeError',
    ]);
  });

  it('once: the key length is in characters, as in varchar(128): 128 characters outside the BMP pass, 129 are refused', async () => {
    const wide = '😀'.repeat(128);

    const accepted = await processInTx('c', wide, 'wide');
    const refused = await rejectionOf(
      inbox.once(asTransaction(database.db), 'c', `${wide}😀`, async () => 1),
    );

    expect({ accepted, refused: (refused as Error).name }).toEqual({
      accepted: { processed: true, result: 'wide' },
      refused: 'RangeError',
    });
  });

  it('an executor without a row count (rowCount null): once does not skip processing silently but refuses', async () => {
    const handled: string[] = [];
    const outcome = await rejectionOf(
      database.db.transaction((tx) => {
        const blind = {
          execute: async (query: Parameters<OutboxTransaction['execute']>[0]) => ({
            ...(await tx.execute(query as never)),
            rowCount: null,
          }),
          rollback: (): never => tx.rollback(),
        };
        return inbox.once(blind, 'c', 'blind', async () => {
          handled.push('handled');
        });
      }),
    );

    expect({ name: (outcome as Error).name, rowCount: String(outcome).includes('rowCount') }).toEqual({
      name: 'OutboxDatabaseError',
      rowCount: true,
    });
    expect(handled).toEqual([]);
  });

  it('prune deletes marks older than the retention without touching fresh ones', async () => {
    await database.db.transaction((tx) =>
      inbox.once(tx, 'c', 'old', async () => 0, new Date(NOW.getTime() - 10_000)),
    );
    await database.db.transaction((tx) => inbox.once(tx, 'c', 'fresh', async () => 0, NOW));

    const deleted = await inbox.prune(new Date(NOW.getTime() - 1_000));

    expect(deleted).toBe(1);
    await expect(inbox.seen('c', 'fresh')).resolves.toBe(true);
    await expect(inbox.seen('c', 'old')).resolves.toBe(false);
  });

  it('an inbox name whose derived index name is longer than 63 bytes is refused both in DDL and in the schema; at the limit, a table under the same name', async () => {
    const long = `i${'x'.repeat(46)}`; // + _processed_at_idx = 64
    const edge = `i${'x'.repeat(45)}`; // = 63

    expect(() => inboxTableSql({ name: long, timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow(
      OutboxConfigError,
    );
    expect(() => defineInboxTable({ name: long, timestamps: OUTBOX_TIMESTAMP.zoned })).toThrow(
      OutboxConfigError,
    );
    await database.pool.query(
      inboxTableSql({ name: edge, timestamps: OUTBOX_TIMESTAMP.zoned }).replaceAll(
        '--> statement-breakpoint',
        '',
      ),
    );
    const { rows } = await database.pool.query<{ name: string }>(
      `SELECT c.relname AS name FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
        WHERE i.indrelid = '${edge}'::regclass ORDER BY 1`,
    );
    expect(rows.map((row) => row.name)).toEqual([`${edge}_pkey`, `${edge}_processed_at_idx`].sort());
  });

  it('the drizzle schema and the DDL describe one table: columns, PK and index', async () => {
    const config = getTableConfig(defineInboxTable({ name: TABLE, timestamps: OUTBOX_TIMESTAMP.zoned }));
    const { rows } = await database.pool.query<{ name: string; type: string; notnull: boolean }>(
      `SELECT attname AS name, format_type(atttypid, atttypmod) AS type, attnotnull AS notnull
         FROM pg_attribute WHERE attrelid = '${TABLE}'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attname`,
    );
    const indexes = await database.pool.query<{ name: string }>(
      `SELECT c.relname AS name FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
        WHERE i.indrelid = '${TABLE}'::regclass ORDER BY 1`,
    );

    expect(
      rows.map((row) => [row.name, row.type.replace('character varying', 'varchar'), row.notnull]),
    ).toEqual(
      config.columns
        .map((column) => [column.name, column.getSQLType(), column.notNull])
        .sort((a, b) => String(a[0]).localeCompare(String(b[0]))),
    );
    expect(indexes.rows.map((row) => row.name)).toEqual(
      [config.primaryKeys[0]?.getName(), ...config.indexes.map((index) => index.config.name)].sort(),
    );
  });
});
