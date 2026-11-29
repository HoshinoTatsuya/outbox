import { inboxTableSql, OUTBOX_STATUS, OUTBOX_TIMESTAMP } from '@hoshinotatsuya/outbox';

import { createReceiver } from '../examples/inbox';
import { createOutbox, createOutboxTableSql, placeOrder, start, stop } from '../examples/quick-start';
import { createTestDatabase, describeDb, type TestDatabase } from './testing/outbox-test-database';

/** README examples run on a real Postgres: "compiles" does not yet mean "works". */
describeDb('README examples on a real database [needs PG_TEST_URL]', () => {
  let database: TestDatabase;

  beforeAll(async () => {
    database = await createTestDatabase();
    await database.pool.query(createOutboxTableSql);
    await database.pool.query('CREATE TABLE orders (id text PRIMARY KEY, total integer NOT NULL)');
    await database.pool.query(inboxTableSql({ name: 'app_inbox', timestamps: OUTBOX_TIMESTAMP.zoned }));
    await database.pool.query('CREATE TABLE invoices (order_id text PRIMARY KEY, total integer)');
  });
  afterAll(async () => {
    await database?.drop();
  });

  it('quick-start: the event is written together with the order, delivered with exactly its payload and marked PUBLISHED', async () => {
    const sent: unknown[] = [];
    const outbox = createOutbox(database.pool, async (payload) => {
      sent.push(payload);
    });
    await placeOrder(outbox, 'o-1', 120);
    // The same order id makes the INSERT fail: the event is rolled back too (atomic with the caller's record).
    await expect(placeOrder(outbox, 'o-1', 999)).rejects.toThrow();
    await expect(outbox.relay.drain()).resolves.toMatchObject({ published: 1, failed: 0, dead: 0 });
    // Start and stop from the example: the index check on start and a stop without hanging.
    await start(outbox);
    await stop(outbox);
    expect(sent).toEqual([{ id: 'o-1', total: 120 }]);
    const { rows } = await database.pool.query<{ status: string; aggregate_id: string }>(
      'SELECT status, aggregate_id FROM app_outbox_events',
    );
    expect(rows).toEqual([{ status: OUTBOX_STATUS.published, aggregate_id: 'o-1' }]);
  });

  it('inbox: a repeated delivery of the same message does not repeat the effect', async () => {
    const receive = createReceiver(database.db);
    const first = await receive('11111111-1111-4111-8111-111111111111', { id: 'o-1', total: 120 });
    const again = await receive('11111111-1111-4111-8111-111111111111', { id: 'o-1', total: 120 });
    expect({ first: first.processed, again: again.processed }).toEqual({ first: true, again: false });
    const { rows } = await database.pool.query('SELECT order_id, total FROM invoices');
    expect(rows).toEqual([{ order_id: 'o-1', total: 120 }]);
  });
});
