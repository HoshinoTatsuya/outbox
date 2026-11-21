import { inboxTableSql, OUTBOX_STATUS, OUTBOX_TIMESTAMP } from '@hoshinotatsuya/outbox';

import { createReceiver } from '../examples/inbox';
import { createOutbox, createOutboxTableSql, placeOrder, start, stop } from '../examples/quick-start';
import { createTestDatabase, describeDb, type TestDatabase } from './testing/outbox-test-database';

/** Примеры README исполняются на настоящем Postgres: «компилируется» ещё не значит «работает». */
describeDb('примеры README на настоящей базе [нужен PG_TEST_URL]', () => {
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

  it('quick-start: событие записано вместе с заказом, доставлено ровно с его payload и помечено PUBLISHED', async () => {
    const sent: unknown[] = [];
    const outbox = createOutbox(database.pool, async (payload) => {
      sent.push(payload);
    });
    await placeOrder(outbox, 'o-1', 120);
    // Тот же id заказа — отказ INSERT: откатывается и событие (атомарность с записью вызывающего).
    await expect(placeOrder(outbox, 'o-1', 999)).rejects.toThrow();
    await expect(outbox.relay.drain()).resolves.toMatchObject({ published: 1, failed: 0, dead: 0 });
    // Запуск и остановка из примера: проверка индексов на старте и остановка без зависания.
    await start(outbox);
    await stop(outbox);
    expect(sent).toEqual([{ id: 'o-1', total: 120 }]);
    const { rows } = await database.pool.query<{ status: string; aggregate_id: string }>(
      'SELECT status, aggregate_id FROM app_outbox_events',
    );
    expect(rows).toEqual([{ status: OUTBOX_STATUS.published, aggregate_id: 'o-1' }]);
  });

  it('inbox: повторная доставка того же сообщения не повторяет эффект', async () => {
    const receive = createReceiver(database.db);
    const first = await receive('11111111-1111-4111-8111-111111111111', { id: 'o-1', total: 120 });
    const again = await receive('11111111-1111-4111-8111-111111111111', { id: 'o-1', total: 120 });
    expect({ first: first.processed, again: again.processed }).toEqual({ first: true, again: false });
    const { rows } = await database.pool.query('SELECT order_id, total FROM invoices');
    expect(rows).toEqual([{ order_id: 'o-1', total: 120 }]);
  });
});
