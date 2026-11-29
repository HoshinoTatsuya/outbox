import { randomUUID } from 'node:crypto';

import type { SQL } from 'drizzle-orm';
import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';
import { PgDialect } from 'drizzle-orm/pg-core';
import { Client, Pool } from 'pg';

import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import type { OutboxTableOptions } from '../schema/outbox-table-options.type';
import { outboxTableSql } from '../schema/outbox-table-sql';
import type { OutboxExecutor, OutboxQueryResult } from '../types/outbox-executor.type';
import type { OutboxMessage } from '../types/outbox-message.type';
import type { OutboxStatus } from '../types/outbox-status.type';
import { dropDatabase } from './drop-database';

/** The superuser URL: `pnpm test` starts postgres:17 in docker. */
export const PG_TEST_URL = process.env.PG_TEST_URL;

/** Without a URL the suite is skipped, and jest-assert-no-skipped fails the run. */
export const describeDb = PG_TEST_URL ? describe : describe.skip;

/**
 * A separate suite database (jest workers do not share tables). The suite runs under the
 * APPLICATION ROLE, without superuser rights, as the owner of its database: a superuser
 * sees other sessions entirely, bypasses rights for ANALYZE and catalogs, and a check
 * under it would be green for the wrong reason. `adminUrl` is the superuser
 * of the same database, for fixtures that need another role (a horizon holder).
 */
export interface TestDatabase {
  readonly url: string;
  readonly adminUrl: string;
  /** The application role `pool` runs under. */
  readonly role: string;
  readonly pool: Pool;
  readonly db: NodePgDatabase;
  drop(): Promise<void>;
}

export const createTestDatabase = async (): Promise<TestDatabase> => {
  const suffix = randomUUID().replaceAll('-', '');
  const name = `outbox_${suffix}`;
  const role = `outbox_app_${suffix}`;
  const admin = new Client({ connectionString: PG_TEST_URL });
  await admin.connect();
  await admin.query(
    `CREATE ROLE ${role} LOGIN PASSWORD 'app' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`,
  );
  await admin.query(`CREATE DATABASE ${name} OWNER ${role}`);
  await admin.end();
  const adminUrl = new URL(PG_TEST_URL as string);
  adminUrl.pathname = `/${name}`;
  const url = new URL(adminUrl.toString());
  url.username = role;
  url.password = 'app';
  const pool = new Pool({ connectionString: url.toString(), max: 10 });
  // Fixture control: the suite really is not under a superuser.
  const { rows } = await pool.query<{ superuser: boolean }>(
    'SELECT rolsuper AS superuser FROM pg_roles WHERE rolname = current_user',
  );
  if (rows[0]?.superuser !== false) {
    throw new Error('the test role turned out to be a superuser: rights checks would prove nothing');
  }
  return {
    url: url.toString(),
    adminUrl: adminUrl.toString(),
    role,
    pool,
    db: drizzle({ client: pool }),
    drop: async () => {
      await pool.end();
      const cleanup = new Client({ connectionString: PG_TEST_URL });
      await cleanup.connect();
      await dropDatabase(cleanup, name);
      await cleanup.query(`DROP ROLE IF EXISTS ${role}`);
      await cleanup.end();
    },
  };
};

/**
 * The outbox table and a counter of INSERT STATEMENTS (not rows): batching is visible only
 * this way, since 505 rows would also be inserted by one statement. A statement-level
 * trigger is rolled back together with the insert.
 */
export const createOutboxTable = async (
  pool: Pool,
  name: string,
  options: Partial<OutboxTableOptions> = {},
): Promise<void> => {
  await pool.query(
    outboxTableSql({ timestamps: OUTBOX_TIMESTAMP.naiveLocal, ...options, name }).replaceAll(
      '--> statement-breakpoint',
      '',
    ),
  );
  await pool.query(`
    CREATE TABLE IF NOT EXISTS test_insert_statements (tbl text NOT NULL);
    CREATE OR REPLACE FUNCTION test_count_insert() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      INSERT INTO test_insert_statements VALUES (TG_TABLE_NAME);
      RETURN NULL;
    END $$;
    CREATE TRIGGER test_count_insert AFTER INSERT ON ${name}
      FOR EACH STATEMENT EXECUTE FUNCTION test_count_insert();
  `);
};

/** A table row read by the pg driver (naive time is local). */
export interface Row {
  id: string;
  aggregate_type: string;
  aggregate_id: string;
  event_type: string;
  payload: unknown;
  status: string;
  attempts: number;
  max_attempts: number;
  next_attempt_at: Date;
  claimed_at: Date | null;
  claimed_by: string | null;
  published_at: Date | null;
  last_error: string | null;
  created_at: Date;
  /** Only for tables with the `headers` option. */
  headers?: Record<string, string> | null;
}

/** A fixture row; the label is `aggregate_id`. */
export interface Seed {
  label: string;
  status: OutboxStatus;
  createdAt: Date;
  eventType?: string;
  nextAttemptAt?: Date;
  claimedAt?: Date | null;
  claimedBy?: string | null;
  publishedAt?: Date | null;
  lastError?: string | null;
  attempts?: number;
  maxAttempts?: number;
  payload?: unknown;
}

export const DEFAULT_TYPE = 'test.changed';

export const seed = async (pool: Pool, table: string, ...rows: Seed[]): Promise<void> => {
  for (const row of rows) {
    await pool.query(
      `INSERT INTO ${table}
         (aggregate_type, aggregate_id, event_type, payload, status, attempts, max_attempts,
          next_attempt_at, claimed_at, claimed_by, published_at, last_error, created_at)
       VALUES ('agg', $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
      [
        row.label,
        row.eventType ?? DEFAULT_TYPE,
        JSON.stringify(row.payload ?? { label: row.label }),
        row.status,
        row.attempts ?? 0,
        row.maxAttempts ?? 10,
        row.nextAttemptAt ?? new Date(row.createdAt.getTime()),
        row.claimedAt ?? null,
        row.claimedBy ?? null,
        row.publishedAt ?? null,
        row.lastError ?? null,
        row.createdAt,
      ],
    );
  }
};

export const readRows = async (pool: Pool, table: string): Promise<Map<string, Row>> => {
  const { rows } = await pool.query<Row>(`SELECT * FROM ${table}`);
  return new Map(rows.map((row) => [row.aggregate_id, row]));
};

export const rowOf = (rows: Map<string, Row>, label: string): Row => {
  const row = rows.get(label);
  if (row === undefined) {
    throw new Error(`fixture ${label} not found`);
  }
  return row;
};

/** A row → the event as the store must return it. */
export const messageOf = (row: Row): OutboxMessage => ({
  id: row.id,
  aggregateType: row.aggregate_type,
  aggregateId: row.aggregate_id,
  eventType: row.event_type,
  payload: row.payload,
  status: row.status as OutboxStatus,
  attempts: row.attempts,
  maxAttempts: row.max_attempts,
  nextAttemptAt: row.next_attempt_at,
  claimedAt: row.claimed_at,
  claimedBy: row.claimed_by,
  publishedAt: row.published_at,
  lastError: row.last_error,
  createdAt: row.created_at,
  headers: row.headers ?? null,
});

export const insertStatements = async (pool: Pool, table: string): Promise<number> => {
  const { rows } = await pool.query<{ n: number }>(
    'SELECT count(*)::int AS n FROM test_insert_statements WHERE tbl = $1',
    [table],
  );
  return rows[0]?.n ?? -1;
};

export const pause = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

/**
 * Waits until `count` queries with `fragment` are waiting for a lock.
 * Polling the database, not a timer: the check starts when the race is ALREADY set up.
 */
export const waitForLockWaiters = async (pool: Pool, fragment: string, count: number): Promise<void> => {
  for (let attempt = 0; attempt < 400; attempt += 1) {
    const { rows } = await pool.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM pg_stat_activity
        WHERE datname = current_database() AND wait_event_type = 'Lock' AND query ILIKE $1`,
      [`%${fragment}%`],
    );
    if (rows[0]?.n === count) {
      return;
    }
    await pause(25);
  }
  throw new Error(`gave up waiting for ${count} queries "${fragment}" waiting for a lock`);
};

/** A separate connection with an open transaction. */
export const openTransaction = async (url: string): Promise<Client> => {
  const client = new Client({ connectionString: url });
  await client.connect();
  await client.query('BEGIN');
  return client;
};

export const closeTransaction = async (client: Client): Promise<void> => {
  await client.query('ROLLBACK').catch(() => undefined);
  await client.end();
};

/**
 * A spy executor: records the text of each query and can interfere after the answer.
 * `rollback` is carried over only if the wrapped one has it: a spy over a
 * transaction is a transaction, over a database it is not.
 */
export const spyExecutor = <T extends OutboxExecutor>(
  inner: T,
  after?: (text: string, result: OutboxQueryResult | readonly OutboxQueryResult[]) => Promise<void>,
): { executor: T; texts: string[]; params: unknown[][] } => {
  const dialect = new PgDialect();
  const texts: string[] = [];
  const params: unknown[][] = [];
  return {
    texts,
    params,
    executor: {
      ...(typeof (inner as { rollback?: unknown }).rollback === 'function'
        ? { rollback: () => (inner as unknown as { rollback(): never }).rollback() }
        : {}),
      execute: async (query: Parameters<OutboxExecutor['execute']>[0]) => {
        // Executors accept a string as is (pgExecutor, drizzle), and so does the spy.
        const compiled =
          typeof query === 'string' ? { sql: query, params: [] } : dialect.sqlToQuery(query as SQL);
        texts.push(compiled.sql);
        params.push(compiled.params);
        const result = await inner.execute(query);
        await after?.(compiled.sql, result);
        return result;
      },
    } as unknown as T,
  };
};

/** A promise rejection → the rejection itself; success is a check error. */
export const rejectionOf = async (work: Promise<unknown>): Promise<unknown> =>
  work.then(
    () => {
      throw new Error('expected a rejection');
    },
    (error: unknown) => error,
  );
