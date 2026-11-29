import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';
import { Client, Pool } from 'pg';

import { OUTBOX_ORDERING } from '../constants/outbox-ordering.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OUTBOX_TIMESTAMP } from '../constants/outbox-timestamp.constant';
import { OutboxRelay } from '../relay/outbox-relay';
import { outboxTableSql } from '../schema/outbox-table-sql';
import { createTestDatabase, pause, type TestDatabase } from '../testing/outbox-test-database';
import type { NewOutboxMessage } from '../types/new-outbox-message.type';
import type { OutboxOptions } from '../types/outbox-options.type';
import { OutboxStore } from './outbox-store';

/** The PgBouncer URL in transaction mode in front of the same Postgres (`scripts/with-pgbouncer.sh`). */
const PG_POOLER_URL = process.env.PG_POOLER_URL;
const describePooler = process.env.PG_TEST_URL && PG_POOLER_URL ? describe : describe.skip;

const TABLE = 'ob_pooler';
const CHANNEL = 'ob_pooler_wake';

/**
 * Through a real PgBouncer 1.26 in transaction mode with ONE server
 * connection per database and role: everything session-level (SET, a session-level advisory
 * lock, LISTEN) would move to the next pooler client. Delivery, aggregate
 * order, coalescing, maintenance and a CONCURRENTLY index migration must
 * work the same as directly.
 */
describePooler('OutboxStore through PgBouncer (transaction mode)', () => {
  let database: TestDatabase;
  let pooler: Pool;
  let db: NodePgDatabase;

  const storeOf = (options: Partial<OutboxOptions> = {}) =>
    new OutboxStore(db, { table: TABLE, ...options }, { random: () => 0.5 });
  const message = (
    aggregateId: string,
    seq: number,
    extra: Partial<NewOutboxMessage> = {},
  ): NewOutboxMessage => ({
    aggregateType: 'order',
    aggregateId,
    eventType: 'order.changed',
    payload: { seq },
    ...extra,
  });
  const statuses = async (): Promise<Record<string, number>> => {
    const { rows } = await database.pool.query<{ status: string; n: number }>(
      `SELECT status, count(*)::int AS n FROM ${TABLE} GROUP BY status`,
    );
    return Object.fromEntries(rows.map((row) => [row.status, row.n]));
  };

  beforeAll(async () => {
    database = await createTestDatabase();
    // The same database and application role, but through the pooler.
    const direct = new URL(database.url);
    const url = new URL(PG_POOLER_URL as string);
    url.username = direct.username;
    url.password = direct.password;
    url.pathname = direct.pathname;
    pooler = new Pool({ connectionString: url.toString(), max: 8 });
    db = drizzle({ client: pooler });
  });

  afterAll(async () => {
    await pooler?.end();
    await database?.drop();
  });

  beforeEach(async () => {
    await database.pool.query(`DROP TABLE IF EXISTS ${TABLE}`);
    await database.pool.query(
      outboxTableSql({
        name: TABLE,
        timestamps: OUTBOX_TIMESTAMP.naiveLocal,
        indexNames: {
          aggregateOrder: `${TABLE}_aggregate_order_idx`,
          aggregateEvent: `${TABLE}_aggregate_event_idx`,
        },
      }).replaceAll('--> statement-breakpoint', ''),
    );
  });

  it('the fixture did not degenerate: clients really go through the pooler to one server connection', async () => {
    const pids = await Promise.all(
      Array.from({ length: 6 }, async () => {
        const { rows } = await pooler.query<{ pid: number; port: number }>(
          'SELECT pg_backend_pid() AS pid, inet_server_port() AS port',
        );
        return rows[0]?.pid;
      }),
    );

    expect(new Set(pids).size).toBe(1);
  });

  it('three relays through the pooler, aggregate order: every event is delivered, within an aggregate in write order', async () => {
    const aggregates = Array.from({ length: 8 }, (_, i) => `agg-${i}`);
    const store = storeOf({ ordering: OUTBOX_ORDERING.aggregate, batchSize: 7 });
    for (let seq = 0; seq < 6; seq += 1) {
      await db.transaction((tx) =>
        store.enqueue(
          tx,
          aggregates.map((id) => message(id, seq)),
        ),
      );
    }
    const delivered: Array<[string, number]> = [];
    const relays = Array.from(
      { length: 3 },
      () =>
        new OutboxRelay({
          store: storeOf({ ordering: OUTBOX_ORDERING.aggregate, batchSize: 7 }),
          deliver: async (delivery) => {
            delivered.push([delivery.aggregateId, (delivery.payload as { seq: number }).seq]);
            await pause(1);
          },
          logger: { log: () => undefined, warn: () => undefined, error: () => undefined },
        }),
    );

    for (let round = 0; round < 40 && (await statuses())[OUTBOX_STATUS.pending] !== undefined; round += 1) {
      await Promise.all(relays.map((relay) => relay.drain()));
    }

    const byAggregate = new Map<string, number[]>();
    for (const [id, seq] of delivered) {
      byAggregate.set(id, [...(byAggregate.get(id) ?? []), seq]);
    }
    expect(await statuses()).toEqual({ [OUTBOX_STATUS.published]: 48 });
    expect(Object.fromEntries(byAggregate)).toEqual(
      Object.fromEntries(aggregates.map((id) => [id, [0, 1, 2, 3, 4, 5]])),
    );
  });

  it('coalescing through the pooler: parallel writes of one key give one window (a transaction-level lock)', async () => {
    const store = storeOf({
      coalescing: {
        lockNamespace: 7,
        rules: { 'order.changed': { quietMs: 60_000, maxDelayMs: 600_000, merge: (_a, b) => b } },
      },
    });

    const results = await Promise.all(
      Array.from({ length: 5 }, (_, seq) =>
        db.transaction((tx) => store.enqueue(tx, [message('same', seq)])),
      ),
    );

    expect({
      inserted: results.reduce((sum, result) => sum + result.inserted, 0),
      merged: results.reduce((sum, result) => sum + result.merged, 0),
      rows: (await database.pool.query(`SELECT count(*)::int AS n FROM ${TABLE}`)).rows,
    }).toEqual({ inserted: 1, merged: 4, rows: [{ n: 1 }] });
  });

  it('a write notification through the pooler reaches a listener connected directly', async () => {
    const listener = new Client({ connectionString: database.url });
    await listener.connect();
    try {
      const heard = new Promise<string>((resolve) => {
        listener.on('notification', (notification) => resolve(notification.channel));
      });
      await listener.query(`LISTEN "${CHANNEL}"`);
      const store = storeOf({ notifyChannel: CHANNEL });

      await db.transaction((tx) => store.enqueue(tx, [message('n', 0)]));

      await expect(Promise.race([heard, pause(3_000).then(() => 'silence')])).resolves.toBe(CHANNEL);
    } finally {
      await listener.end();
    }
  });

  it('a CONCURRENTLY index migration through the pooler on a live table; checkIndexes sees it as usable', async () => {
    const store = storeOf();
    await database.pool.query(`DROP INDEX ${TABLE}_claim_order_idx`);
    await db.transaction((tx) => store.enqueue(tx, [message('live', 0)]));
    const before = await store.checkIndexes({
      aggregateOrder: `${TABLE}_aggregate_order_idx`,
      aggregateEvent: `${TABLE}_aggregate_event_idx`,
    });

    await pooler.query(
      `CREATE INDEX CONCURRENTLY IF NOT EXISTS "${TABLE}_claim_order_idx" ON "${TABLE}" USING btree ("created_at","id") WHERE "status" IN ('pending', 'dispatching')`,
    );
    const after = await store.checkIndexes({
      aggregateOrder: `${TABLE}_aggregate_order_idx`,
      aggregateEvent: `${TABLE}_aggregate_event_idx`,
    });

    expect({ before: before.map((problem) => [problem.name, problem.problem]), after }).toEqual({
      before: [[`${TABLE}_claim_order_idx`, 'missing']],
      after: [],
    });
  });

  it('maintenance through the pooler: snapshot, DEAD triage and pruning', async () => {
    const store = storeOf();
    await db.transaction((tx) => store.enqueue(tx, [message('a', 0), message('b', 0), message('c', 0)]));
    await database.pool.query(
      `UPDATE ${TABLE} SET status = CASE aggregate_id WHEN 'a' THEN 'dead' WHEN 'b' THEN 'published' ELSE status END,
              published_at = CASE aggregate_id WHEN 'b' THEN now() - interval '10 days' END`,
    );

    const stats = await store.backlogStats({ all: ['order.changed'] });
    const requeued = await store.requeueDead({ all: true });
    const pruned = await store.prune(new Date());

    expect({ stats, requeued, pruned, left: await statuses() }).toEqual({
      stats: expect.objectContaining({ pending: 1, dead: 1, pendingByGroup: { all: 1 } }),
      requeued: 1,
      pruned: 1,
      left: { [OUTBOX_STATUS.pending]: 2 },
    });
  });
});
