import { Client } from 'pg';

import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OutboxRelay } from '../relay/outbox-relay';
import { OutboxStore } from '../store/outbox-store';
import {
  createOutboxTable,
  createTestDatabase,
  describeDb,
  pause,
  type TestDatabase,
} from '../testing/outbox-test-database';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxListenClient } from './outbox-listen-client.type';
import { OutboxWakeup } from './outbox-wakeup';

const TABLE = 'ob_wakeup';
const CHANNEL = 'ob_wakeup_events';

/**
 * Wakeup on LISTEN on a real database: a relay polling once an hour
 * delivers the event right after COMMIT, so it was the notification that woke it, not
 * the tick. A listener disconnect gives a reconnect and wakeups again.
 */
describeDb('OutboxWakeup: LISTEN/NOTIFY', () => {
  let database: TestDatabase;
  let logger: { log: jest.Mock; warn: jest.Mock; error: jest.Mock };

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE);
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await database.pool.query(`TRUNCATE ${TABLE}`);
    logger = { log: jest.fn(), warn: jest.fn(), error: jest.fn() };
  });

  const setup = () => {
    const connects = { count: 0 };
    const wakeup = new OutboxWakeup({
      channel: CHANNEL,
      connect: async () => {
        connects.count += 1;
        const client = new Client({ connectionString: database.url });
        await client.connect();
        return client;
      },
      reconnectDelayMs: 20,
      logger: logger as unknown as OutboxLogger,
    });
    const store = new OutboxStore(database.db, { table: TABLE, notifyChannel: CHANNEL });
    const delivered: string[] = [];
    const waiters: Array<{ count: number; resolve: () => void }> = [];
    const relay = new OutboxRelay({
      store,
      wakeup,
      logger: logger as unknown as OutboxLogger,
      deliver: async (delivery) => {
        delivered.push(delivery.aggregateId);
        for (const waiter of waiters.filter((item) => delivered.length >= item.count)) {
          waiter.resolve();
        }
      },
    });
    const deliveredCount = (count: number): Promise<void> =>
      new Promise((resolve) => {
        if (delivered.length >= count) {
          resolve();
        } else {
          waiters.push({ count, resolve });
        }
      });
    const enqueue = (label: string) =>
      database.db.transaction((tx) =>
        store.enqueue(tx, [{ aggregateType: 'agg', aggregateId: label, eventType: 't', payload: {} }]),
      );
    const listening = async (expected: boolean): Promise<void> => {
      for (let attempt = 0; attempt < 400 && wakeup.listening !== expected; attempt += 1) {
        await pause(10);
      }
      expect(wakeup.listening).toBe(expected);
    };
    const reconnected = async (count: number): Promise<void> => {
      for (let attempt = 0; attempt < 400 && !(connects.count >= count && wakeup.listening); attempt += 1) {
        await pause(10);
      }
      expect({ connects: connects.count >= count, listening: wakeup.listening }).toEqual({
        connects: true,
        listening: true,
      });
    };
    return { wakeup, relay, delivered, deliveredCount, enqueue, listening, reconnected };
  };

  it('the event goes out right after COMMIT with polling once an hour; stop closes the listener connection', async () => {
    const { relay, deliveredCount, enqueue, listening, delivered } = setup();
    relay.start(3_600_000);
    await listening(true);
    // The listener is ready: LISTEN ran, the first "catch-up" wakeup went over an empty table.
    await pause(50);

    await enqueue('a');
    await deliveredCount(1);
    await relay.stop();

    expect(delivered).toEqual(['a']);
    await listening(false);
    const { rows } = await database.pool.query<{ status: string }>(`SELECT status FROM ${TABLE}`);
    expect(rows).toEqual([{ status: OUTBOX_STATUS.published }]);
  });

  it('a listener disconnect (pg_terminate_backend) gives a reconnect, events wake the relay again', async () => {
    const { relay, deliveredCount, enqueue, listening, reconnected } = setup();
    relay.start(3_600_000);
    await listening(true);
    await pause(50);

    const admin = await database.pool.query<{ terminated: boolean }>(
      `SELECT pg_terminate_backend(pid) AS terminated FROM pg_stat_activity
        WHERE datname = current_database() AND query = 'LISTEN "${CHANNEL}"' AND pid <> pg_backend_pid()`,
    );
    expect(admin.rows).toEqual([{ terminated: true }]);
    await reconnected(2);
    await pause(50);

    await enqueue('after-reconnect');
    await deliveredCount(1);
    await relay.stop();

    expect(logger.warn.mock.calls.map(([text]) => String(text))).toContainEqual(
      expect.stringContaining('connection lost'),
    );
  });

  it('an event written BEFORE the subscription goes out right after LISTEN, not on the tick', async () => {
    const { relay, deliveredCount, enqueue, delivered } = setup();
    await enqueue('before-start');

    relay.start(3_600_000);
    await deliveredCount(1);
    await relay.stop();

    expect(delivered).toEqual(['before-start']);
  });

  /** A fake connection: LISTEN answers when the check says so. */
  const fakeClient = (listen: Promise<void>): OutboxListenClient => ({
    query: () => listen,
    on: () => undefined,
    end: async () => undefined,
  });
  const until = async (condition: () => boolean): Promise<boolean> => {
    for (let attempt = 0; attempt < 100 && !condition(); attempt += 1) {
      await pause(10);
    }
    return condition();
  };

  it('close with a live subscriber, then a new subscription: the connection opens again', async () => {
    let connects = 0;
    const wakeup = new OutboxWakeup({
      channel: CHANNEL,
      connect: async () => {
        connects += 1;
        return fakeClient(Promise.resolve());
      },
      logger: logger as unknown as OutboxLogger,
    });
    wakeup.subscribe(() => undefined);
    await until(() => wakeup.listening);
    await wakeup.close();

    const woken: string[] = [];
    const unsubscribe = wakeup.subscribe(() => woken.push('wake'));
    const listening = await until(() => wakeup.listening && woken.length > 0);
    unsubscribe();

    expect({ connects, listening, woken }).toEqual({ connects: 2, listening: true, woken: ['wake'] });
  });

  it('close while LISTEN is running: not a single wakeup after the close', async () => {
    let answer: () => void = () => undefined;
    const listen = new Promise<void>((resolve) => {
      answer = resolve;
    });
    const wakeup = new OutboxWakeup({
      channel: CHANNEL,
      connect: async () => fakeClient(listen),
      logger: logger as unknown as OutboxLogger,
    });
    const woken: string[] = [];
    wakeup.subscribe(() => woken.push('wake'));
    const started = await until(() => wakeup.listening);
    await wakeup.close();

    answer();
    await pause(30);

    expect({ started, woken, listening: wakeup.listening }).toEqual({
      started: true,
      woken: [],
      listening: false,
    });
  });

  it('connect does not answer: at the connectTimeoutMs ceiling a reconnect, the late connection is closed', async () => {
    let connects = 0;
    let lateEnded = 0;
    let lateConnect: (client: OutboxListenClient) => void = () => undefined;
    const wakeup = new OutboxWakeup({
      channel: CHANNEL,
      connect: async () => {
        connects += 1;
        if (connects === 1) {
          return await new Promise<OutboxListenClient>((resolve) => {
            lateConnect = resolve;
          });
        }
        return fakeClient(Promise.resolve());
      },
      reconnectDelayMs: 20,
      connectTimeoutMs: 30,
      logger: logger as unknown as OutboxLogger,
    });
    const woken: string[] = [];
    wakeup.subscribe(() => woken.push('wake'));

    const listening = await until(() => wakeup.listening && woken.length > 0);
    lateConnect({
      ...fakeClient(Promise.resolve()),
      end: async () => {
        lateEnded += 1;
      },
    });
    await until(() => lateEnded > 0);
    await wakeup.close();

    expect({ listening, connects, lateEnded }).toEqual({ listening: true, connects: 2, lateEnded: 1 });
  });

  it('LISTEN does not answer: at the ceiling the connection is dropped and a new one is opened', async () => {
    let connects = 0;
    let ended = 0;
    const wakeup = new OutboxWakeup({
      channel: CHANNEL,
      connect: async () => {
        connects += 1;
        return connects === 1
          ? {
              ...fakeClient(new Promise(() => undefined)),
              end: async () => {
                ended += 1;
              },
            }
          : fakeClient(Promise.resolve());
      },
      reconnectDelayMs: 20,
      connectTimeoutMs: 30,
      logger: logger as unknown as OutboxLogger,
    });
    const woken: string[] = [];
    wakeup.subscribe(() => woken.push('wake'));

    const listening = await until(() => woken.length > 0);
    await wakeup.close();

    expect({ listening, connects, ended }).toEqual({ listening: true, connects: 2, ended: 1 });
  });

  it('an invalid channel and reconnect period are a setting refusal', () => {
    expect(() => new OutboxWakeup({ channel: 'Bad Channel', connect: async () => ({}) as never })).toThrow(
      'channel',
    );
    expect(
      () => new OutboxWakeup({ channel: 'ok', connect: async () => ({}) as never, reconnectDelayMs: 0 }),
    ).toThrow('reconnectDelayMs');
    expect(
      () => new OutboxWakeup({ channel: 'ok', connect: async () => ({}) as never, connectTimeoutMs: 0 }),
    ).toThrow('connectTimeoutMs');
  });
});
