import { OUTBOX_COALESCING_STAGE } from '../constants/outbox-coalescing-stage.constant';
import { OUTBOX_DEFAULTS } from '../constants/outbox-defaults.constant';
import { OUTBOX_DELIVERY_RESULT } from '../constants/outbox-delivery-result.constant';
import { OUTBOX_MARK_OPERATION } from '../constants/outbox-mark-operation.constant';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OUTBOX_VERDICT } from '../constants/outbox-verdict.constant';
import { OutboxDeliveryDeferredError } from '../errors/outbox-delivery-deferred.error';
import { OutboxDeliveryRejectedError } from '../errors/outbox-delivery-rejected.error';
import { OutboxHandlers } from '../handlers/outbox-handlers';
import { OutboxStore } from '../store/outbox-store';
import {
  createOutboxTable,
  createTestDatabase,
  DEFAULT_TYPE,
  describeDb,
  readRows,
  rowOf,
  type Seed,
  seed,
  type TestDatabase,
} from '../testing/outbox-test-database';
import type { OutboxDelivery } from '../types/outbox-delivery.type';
import type { OutboxDeliveryPort } from '../types/outbox-delivery-port.type';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';
import type { OutboxOptions } from '../types/outbox-options.type';
import { OutboxRelay } from './outbox-relay';
import type { OutboxRelayDeps } from './outbox-relay-deps.type';

const TABLE = 'ob_relay';
const NOW = new Date('2026-11-01T12:00:00.000Z');
const at = (offsetMs: number): Date => new Date(NOW.getTime() + offsetMs);
const OTHER_TYPE = 'test.other';
const MERGED = 'test.merged';
/** The delivery ceiling in the spec is short: the ceiling check does not wait 20 s. */
const CEILING_MS = 200;

/**
 * What a relay pass leaves in the event row, on a real database: delivery,
 * failure, deferral, DEAD, REJECTED, coalescing on delivery, the ceiling, late
 * marks, a database failure. The clock is fake (`clock`), and the rows use it too.
 */
describeDb('OutboxRelay on a real database', () => {
  let database: TestDatabase;
  let now: Date;
  let logger: { log: jest.Mock; warn: jest.Mock; error: jest.Mock };
  let metrics: {
    delivered: jest.Mock;
    backlog: jest.Mock;
    oldestPendingAge: jest.Mock;
    collected: jest.Mock;
    coalesced: jest.Mock;
    staleMarks: jest.Mock;
  };

  const pool = () => database.pool;
  const read = () => readRows(pool(), TABLE);
  const put = (...rows: Seed[]): Promise<void> => seed(pool(), TABLE, ...rows);
  const pending = (label: string, extra: Partial<Seed> = {}): Seed => ({
    label,
    status: OUTBOX_STATUS.pending,
    createdAt: at(-10_000),
    nextAttemptAt: at(-1_000),
    ...extra,
  });
  const relayOf = (
    deliver: OutboxDeliveryPort,
    options: Partial<OutboxOptions> = {},
    extra: Partial<OutboxRelayDeps> = {},
  ): { relay: OutboxRelay; store: OutboxStore } => {
    const store = new OutboxStore(
      database.db,
      { table: TABLE, deliveryTimeoutMs: CEILING_MS, ...options },
      { random: () => 0.5 },
    );
    const relay = new OutboxRelay({
      store,
      deliver,
      metrics: metrics as unknown as OutboxMetrics,
      logger: logger as unknown as OutboxLogger,
      clock: () => now,
      ...extra,
    });
    return { relay, store };
  };
  const JITTER = Math.floor(0.5 * OUTBOX_DEFAULTS.backoffBaseMs);

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE);
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await pool().query(`TRUNCATE ${TABLE}`);
    now = NOW;
    logger = { log: jest.fn(), warn: jest.fn(), error: jest.fn() };
    metrics = {
      delivered: jest.fn(),
      backlog: jest.fn(),
      oldestPendingAge: jest.fn(),
      collected: jest.fn(),
      coalesced: jest.fn(),
      staleMarks: jest.fn(),
    };
  });

  it('delivery: PUBLISHED, no reason, attempts untouched; the port gets the payload, the events and the signal', async () => {
    await put(pending('e', { attempts: 2, lastError: 'previous failure' }));
    const before = rowOf(await read(), 'e');
    const seen: Array<{ delivery: OutboxDelivery; aborted: boolean }> = [];
    const { relay } = relayOf(async (delivery, { signal }) => {
      seen.push({ delivery, aborted: signal.aborted });
    });

    const report = await relay.runOnce();

    expect(rowOf(await read(), 'e')).toEqual({
      ...before,
      status: OUTBOX_STATUS.published,
      claimed_at: NOW,
      claimed_by: expect.any(String) as unknown as string,
      published_at: NOW,
      last_error: null,
    });
    expect(
      seen.map(({ delivery, aborted }) => ({
        payload: delivery.payload,
        ids: delivery.messages.map((m) => m.id),
        aborted,
      })),
    ).toEqual([{ payload: { label: 'e' }, ids: [before.id], aborted: false }]);
    expect(report).toMatchObject({
      skipped: false,
      claimed: 1,
      deliveries: 1,
      published: 1,
      failed: 0,
      stale: 0,
    });
    expect(metrics.delivered.mock.calls).toEqual([[DEFAULT_TYPE, OUTBOX_DELIVERY_RESULT.published]]);
  });

  it('a delivery failure: PENDING, attempt +1, the reason is the failure text, the next attempt after backoff', async () => {
    await put(pending('e', { attempts: 1 }));
    const before = rowOf(await read(), 'e');
    const { relay } = relayOf(async () => {
      throw new Error('receiver answered 500');
    });

    const report = await relay.runOnce();

    expect(rowOf(await read(), 'e')).toEqual({
      ...before,
      status: OUTBOX_STATUS.pending,
      attempts: 2,
      last_error: 'receiver answered 500',
      claimed_at: NOW,
      claimed_by: expect.any(String) as unknown as string,
      next_attempt_at: at(OUTBOX_DEFAULTS.backoffBaseMs * 2 + JITTER),
    });
    expect(report).toMatchObject({ failed: 1, published: 0, dead: 0 });
    expect(metrics.delivered.mock.calls).toEqual([[DEFAULT_TYPE, OUTBOX_DELIVERY_RESULT.failed]]);
    expect(logger.warn).toHaveBeenCalledTimes(1);
  });

  it('a synchronous delivery throw is the same failure, the pass does not crash', async () => {
    await put(pending('e'));
    const { relay } = relayOf(() => {
      throw new Error('synchronously');
    });

    await relay.runOnce();

    expect(rowOf(await read(), 'e')).toMatchObject({
      status: OUTBOX_STATUS.pending,
      attempts: 1,
      last_error: 'synchronously',
    });
  });

  it('deferral: PENDING without spending an attempt; other events of the type in the pass are not sent to the receiver; the type is paused until it ends', async () => {
    await put(
      pending('d1', { createdAt: at(-3_000) }),
      pending('d2', { createdAt: at(-2_000) }),
      pending('o1', { createdAt: at(-1_000), eventType: OTHER_TYPE }),
    );
    const calls: string[] = [];
    let busy = true;
    const { relay } = relayOf(
      async (delivery) => {
        calls.push(delivery.messages[0]?.aggregateId ?? '?');
        if (delivery.eventType === DEFAULT_TYPE && busy) {
          throw new OutboxDeliveryDeferredError('receiver queue full');
        }
      },
      { dispatchConcurrency: 1 },
    );

    const first = await relay.runOnce();

    const rows = await read();
    expect(calls).toEqual(['d1', 'o1']);
    for (const label of ['d1', 'd2']) {
      expect(rowOf(rows, label)).toMatchObject({
        status: OUTBOX_STATUS.pending,
        attempts: 0,
        last_error: 'receiver queue full',
        next_attempt_at: at(OUTBOX_DEFAULTS.backpressureDelayMs + JITTER),
      });
    }
    expect(rowOf(rows, 'o1').status).toBe(OUTBOX_STATUS.published);
    expect(first).toMatchObject({ deferred: 2, published: 1, pausedTypes: [DEFAULT_TYPE] });

    // While the pause runs, new events of the type are not claimed although their time has come; other types are.
    await put(
      pending('d3', { createdAt: at(-600), nextAttemptAt: NOW }),
      pending('o2', { createdAt: at(-500), eventType: OTHER_TYPE, nextAttemptAt: NOW }),
    );
    busy = false;
    now = at(1_000);
    const during = await relay.runOnce();
    expect({ claimed: during.claimed, calls: calls.slice(2), d3: rowOf(await read(), 'd3').status }).toEqual({
      claimed: 1,
      calls: ['o2'],
      d3: OUTBOX_STATUS.pending,
    });

    // The pause ended: the type is claimed again (d1, d2 still wait for their time).
    now = at(OUTBOX_DEFAULTS.backpressureDelayMs);
    const after = await relay.runOnce();
    expect({ calls: calls.slice(3), paused: after.pausedTypes }).toEqual({ calls: ['d3'], paused: [] });
  });

  it('the last attempt of an event older than the lifetime: DEAD and one log entry with the reason; a younger one is retried', async () => {
    await put(
      pending('old', { attempts: 9, createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs - 1) }),
      pending('young', { attempts: 9, createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs + 60_000) }),
    );
    const { relay } = relayOf(async () => {
      throw new Error('boom');
    });

    const report = await relay.runOnce();

    const rows = await read();
    expect({ old: rowOf(rows, 'old').status, young: rowOf(rows, 'young').status }).toEqual({
      old: OUTBOX_STATUS.dead,
      young: OUTBOX_STATUS.pending,
    });
    expect(report).toMatchObject({ dead: 1, failed: 1 });
    expect(logger.error).toHaveBeenCalledTimes(1);
    expect(String(logger.error.mock.calls[0]?.[0])).toBe(
      `[outbox] event ${rowOf(rows, 'old').id} (${DEFAULT_TYPE}) went to DEAD after 10 attempts: boom`,
    );
  });

  it('an event without a handler (OutboxHandlers): a failure that spends an attempt, with a reason', async () => {
    await put(pending('known'), pending('unknown', { eventType: 'test.nobody' }));
    const handled: unknown[] = [];
    const handlers = new OutboxHandlers().register(DEFAULT_TYPE, async (payload) => {
      handled.push(payload);
    });
    const { relay } = relayOf(handlers.deliver);

    await relay.runOnce();

    const rows = await read();
    expect(handled).toEqual([{ label: 'known' }]);
    expect(rowOf(rows, 'known').status).toBe(OUTBOX_STATUS.published);
    expect(rowOf(rows, 'unknown')).toMatchObject({
      status: OUTBOX_STATUS.pending,
      attempts: 1,
      last_error: 'outbox: no handler for event test.nobody',
    });
  });

  it('ceiling: a delivery that never answers is a failure with a reason, the signal is aborted, the pass does not wait for it; the classifier is not asked', async () => {
    await put(pending('e'));
    let signal: AbortSignal | undefined;
    const classify = jest.fn(() => OUTBOX_VERDICT.satisfied);
    const { relay } = relayOf(
      (_delivery, context) => {
        signal = context.signal;
        return new Promise<void>(() => undefined);
      },
      {},
      { classify },
    );
    // The receiver never answers: a pass that resolved is already the proof
    // that the ceiling fired, and a hang would be caught by the test timeout.
    const report = await relay.runOnce();

    expect(rowOf(await read(), 'e')).toMatchObject({
      status: OUTBOX_STATUS.pending,
      attempts: 1,
      last_error: `the receiver of event ${DEFAULT_TYPE} did not answer within ${CEILING_MS} ms`,
    });
    expect({
      aborted: signal?.aborted,
      classified: classify.mock.calls.length,
      failed: report.failed,
    }).toEqual({
      aborted: true,
      classified: 0,
      failed: 1,
    });
  });

  it('the rejected option: the reject verdict gives REJECTED at once; without the option an ordinary retry', async () => {
    const reject: OutboxDeliveryPort = async () => {
      throw new OutboxDeliveryRejectedError('invalid domain');
    };
    await put(pending('e'));

    const { relay: plain } = relayOf(reject);
    const withoutOption = await plain.runOnce();
    const afterPlain = rowOf(await read(), 'e');
    await pool().query(`TRUNCATE ${TABLE}`);
    await put(pending('e'));
    const { relay: rejecting } = relayOf(reject, { rejected: true });
    const withOption = await rejecting.runOnce();
    const afterRejecting = rowOf(await read(), 'e');

    expect({
      without: { status: afterPlain.status, attempts: afterPlain.attempts, failed: withoutOption.failed },
      with: {
        status: afterRejecting.status,
        attempts: afterRejecting.attempts,
        reason: afterRejecting.last_error,
        publishedAt: afterRejecting.published_at,
        rejected: withOption.rejected,
      },
    }).toEqual({
      without: { status: OUTBOX_STATUS.pending, attempts: 1, failed: 1 },
      with: {
        status: OUTBOX_STATUS.rejected,
        attempts: 1,
        reason: 'invalid domain',
        publishedAt: NOW,
        rejected: 1,
      },
    });
    expect(metrics.delivered.mock.calls).toEqual([
      [DEFAULT_TYPE, OUTBOX_DELIVERY_RESULT.failed],
      [DEFAULT_TYPE, OUTBOX_DELIVERY_RESULT.rejected],
    ]);
  });

  it('classifier: satisfied is delivered; a classifier throw is a retry', async () => {
    await put(pending('satisfied', { createdAt: at(-2_000) }), pending('broken', { createdAt: at(-1_000) }));
    const { relay } = relayOf(
      async () => {
        throw new Error('409 already exists');
      },
      {},
      {
        classify: (_error, delivery) => {
          if (delivery.aggregateId === 'broken') {
            throw new Error('classifier broken');
          }
          return OUTBOX_VERDICT.satisfied;
        },
      },
    );

    await relay.runOnce();

    const rows = await read();
    expect({ satisfied: rowOf(rows, 'satisfied').status, broken: rowOf(rows, 'broken').status }).toEqual({
      satisfied: OUTBOX_STATUS.published,
      broken: OUTBOX_STATUS.pending,
    });
    expect(rowOf(rows, 'broken').attempts).toBe(1);
  });

  it('coalescing on delivery: events of one key give one request with the merged payload, the outcome is shared by all', async () => {
    const merge = (a: unknown, b: unknown): unknown => ({
      links: [...(a as { links: string[] }).links, ...(b as { links: string[] }).links],
    });
    await put(
      pending('k', { eventType: MERGED, payload: { links: ['a'] }, createdAt: at(-3_000) }),
      pending('k', { eventType: MERGED, payload: { links: ['b'] }, createdAt: at(-2_000) }),
      pending('solo', { createdAt: at(-1_000) }),
    );
    const deliveries: Array<{ payload: unknown; messages: number }> = [];
    let fail = true;
    const { relay } = relayOf(
      async (delivery) => {
        deliveries.push({ payload: delivery.payload, messages: delivery.messages.length });
        if (delivery.eventType === MERGED && fail) {
          throw new Error('group failure');
        }
      },
      { coalescing: { lockNamespace: 1, rules: { [MERGED]: { quietMs: 1_000, maxDelayMs: 2_000, merge } } } },
    );

    const failed = await relay.runOnce();
    const { rows: afterFail } = await pool().query<{ status: string; attempts: number }>(
      `SELECT status, attempts FROM ${TABLE} WHERE event_type = $1`,
      [MERGED],
    );
    fail = false;
    now = at(OUTBOX_DEFAULTS.backoffMaxMs * 2);
    const delivered = await relay.runOnce();

    expect(deliveries).toEqual([
      { payload: { links: ['a', 'b'] }, messages: 2 },
      { payload: { label: 'solo' }, messages: 1 },
      { payload: { links: ['a', 'b'] }, messages: 2 },
    ]);
    expect(afterFail).toEqual([
      { status: OUTBOX_STATUS.pending, attempts: 1 },
      { status: OUTBOX_STATUS.pending, attempts: 1 },
    ]);
    expect({ failed: failed.failed, deliveries: failed.deliveries, published: delivered.published }).toEqual({
      failed: 2,
      deliveries: 2,
      published: 2,
    });
    expect(metrics.coalesced.mock.calls).toEqual([
      [OUTBOX_COALESCING_STAGE.dispatch, 1],
      [OUTBOX_COALESCING_STAGE.dispatch, 1],
    ]);
  });

  it('a late mark: the row was reclaimed in the middle of delivery, the reclaimer result is untouched, the mark is counted', async () => {
    await put(pending('e'));
    const { relay } = relayOf(async (delivery) => {
      // A "neighbouring replica" reclaimed the row while the delivery was running.
      await pool().query(`UPDATE ${TABLE} SET claimed_by = 'other-replica' WHERE id = $1`, [
        delivery.messages[0]?.id,
      ]);
    });

    const report = await relay.runOnce();

    expect(rowOf(await read(), 'e')).toMatchObject({
      status: OUTBOX_STATUS.dispatching,
      claimed_by: 'other-replica',
    });
    expect({ stale: report.stale, published: report.published }).toEqual({ stale: 1, published: 0 });
    expect(metrics.staleMarks.mock.calls).toEqual([[OUTBOX_MARK_OPERATION.published, 1]]);
    expect(logger.warn).toHaveBeenCalledTimes(1);
  });

  it('marks are one statement per outcome kind and isolated: a failure of one does not cancel the others, success goes first', async () => {
    await put(
      pending('ok', { createdAt: at(-4_000) }),
      pending('f1', { createdAt: at(-3_000) }),
      pending('f2', { createdAt: at(-2_000) }),
      pending('later', { createdAt: at(-1_000), eventType: OTHER_TYPE }),
    );
    const { relay, store } = relayOf(async (delivery) => {
      if (delivery.aggregateId === 'later') {
        throw new OutboxDeliveryDeferredError('busy');
      }
      if (delivery.aggregateId !== 'ok') {
        throw new Error('boom');
      }
    });
    const order: string[] = [];
    const markPublished = store.markPublished.bind(store);
    const markDeferredMany = store.markDeferredMany.bind(store);
    jest.spyOn(store, 'markPublished').mockImplementation(async (...args) => {
      order.push('published');
      return await markPublished(...args);
    });
    jest.spyOn(store, 'markDeferredMany').mockImplementation(async (...args) => {
      order.push(`deferred:${args[0].length}`);
      return await markDeferredMany(...args);
    });
    jest.spyOn(store, 'markFailedMany').mockImplementation(async (items) => {
      order.push(`failed:${items.length}`);
      throw new Error('database blinked');
    });

    const report = await relay.runOnce();

    const rows = await read();
    // One statement per outcome kind, not a query per event.
    expect(order).toEqual(['published', 'deferred:1', 'failed:2']);
    expect({
      ok: rowOf(rows, 'ok').status,
      f1: rowOf(rows, 'f1').status,
      f2: rowOf(rows, 'f2').status,
      later: rowOf(rows, 'later').status,
      markErrors: report.markErrors,
      deferred: report.deferred,
    }).toEqual({
      ok: OUTBOX_STATUS.published,
      // The failure mark failed entirely: the events wait for a reclaim, the other outcomes are untouched.
      f1: OUTBOX_STATUS.dispatching,
      f2: OUTBOX_STATUS.dispatching,
      later: OUTBOX_STATUS.pending,
      markErrors: 1,
      deferred: 1,
    });
  });

  it('a database failure: the pass does not crash, one entry about the pass failure with the Postgres reason', async () => {
    const { relay } = relayOf(async () => undefined);
    await pool().query(`ALTER TABLE ${TABLE} RENAME TO ${TABLE}_away`);
    let report: unknown;
    try {
      report = await relay.runOnce();
    } finally {
      await pool().query(`ALTER TABLE ${TABLE}_away RENAME TO ${TABLE}`);
    }

    expect(report).toMatchObject({ skipped: false, claimed: 0 });
    expect(logger.error).toHaveBeenCalledTimes(1);
    expect(String(logger.error.mock.calls[0]?.[0])).toBe(
      `[outbox] relay pass failed: relation "${TABLE}" does not exist`,
    );
  });

  it('stop with a deadline: a hung delivery is interrupted, the event goes to PENDING without spending an attempt', async () => {
    await put(pending('hung', { attempts: 2 }));
    const before = rowOf(await read(), 'hung');
    let aborted = false;
    let entered: () => void = () => undefined;
    const inDelivery = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const { relay } = relayOf(
      async (_delivery, { signal }) => {
        signal.addEventListener('abort', () => {
          aborted = true;
        });
        entered();
        // A receiver that ignores the signal: it never answers.
        await new Promise(() => undefined);
      },
      { deliveryTimeoutMs: 10_000 },
    );
    const pass = relay.runOnce();
    await inDelivery;
    // The receiver ignores the signal: stop and the pass returning is already the proof of the deadline.
    await relay.stop({ deadlineMs: 30 });
    const report = await pass;

    expect(aborted).toBe(true);
    expect(rowOf(await read(), 'hung')).toMatchObject({
      status: OUTBOX_STATUS.pending,
      attempts: before.attempts,
      // Interrupted by the stop goes to PENDING AT ONCE: without a pause and without jitter
      // (jitter is for receiver deferrals, not for our own stop).
      next_attempt_at: NOW,
    });
    expect(report).toMatchObject({ failed: 0, dead: 0 });
  });

  it('stop with a deadline, the pass fitted in: nothing is interrupted', async () => {
    await put(pending('fast'));
    const { relay } = relayOf(async () => undefined);
    const pass = relay.runOnce();
    await relay.stop({ deadlineMs: 5_000 });
    expect((await pass).published).toBe(1);
  });

  it('stop: an invalid deadline is refused', async () => {
    await put(pending('x'));
    const { relay } = relayOf(async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
    });
    const pass = relay.runOnce();
    await expect(relay.stop({ deadlineMs: -1 })).rejects.toThrow('deadlineMs');
    await pass;
  });

  it('NUL in the failure reason is cut out: the mark succeeds instead of failing forever', async () => {
    await put(pending('nul'));
    const { relay } = relayOf(async () => {
      throw new Error('broken\u0000answer');
    });
    const report = await relay.runOnce();
    expect(report).toMatchObject({ failed: 1, markErrors: 0 });
    expect(rowOf(await read(), 'nul').last_error).toBe('brokenanswer');
  });

  it('single-flight: a pass started during a running one is skipped; stop waits for the running pass', async () => {
    await put(pending('e'));
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let entered: () => void = () => undefined;
    const inDelivery = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const { relay } = relayOf(
      async () => {
        entered();
        await gate;
      },
      { deliveryTimeoutMs: 10_000 },
    );

    const first = relay.runOnce();
    await inDelivery;
    const second = await relay.runOnce();
    let stopped = false;
    const stopping = relay.stop().then(() => {
      stopped = true;
    });
    await new Promise((resolve) => setImmediate(resolve));
    const stoppedBeforeRelease = stopped;
    release();
    await stopping;

    expect({ second: second.skipped, stoppedBeforeRelease, published: (await first).published }).toEqual({
      second: true,
      stoppedBeforeRelease: false,
      published: 1,
    });
  });

  it('a metric throws: the delivery is marked, the batch does not stay DISPATCHING for a repeated delivery', async () => {
    await put(pending('a'), pending('b'));
    metrics.delivered.mockImplementation(() => {
      throw new Error('label not registered');
    });
    const deliveries: string[] = [];
    const { relay } = relayOf(async (delivery) => {
      deliveries.push(String((delivery.payload as { label: string }).label));
    });

    const report = await relay.runOnce();

    const rows = await read();
    expect([rowOf(rows, 'a').status, rowOf(rows, 'b').status]).toEqual([
      OUTBOX_STATUS.published,
      OUTBOX_STATUS.published,
    ]);
    expect(report).toMatchObject({ published: 2 });
    expect(deliveries.sort()).toEqual(['a', 'b']);
    // A metric failure gives one line per method, not per call.
    expect(logger.warn.mock.calls.filter(([line]) => String(line).includes('metric delivered'))).toHaveLength(
      1,
    );
  });

  it('a metric throws a NON-error (Object.create(null)): the wrapper does not throw itself, both deliveries are marked', async () => {
    await put(pending('a'), pending('b'));
    metrics.delivered.mockImplementation(() => {
      throw Object.create(null);
    });
    const { relay } = relayOf(async () => undefined);

    const report = await relay.runOnce();

    const rows = await read();
    expect({
      published: report.published,
      statuses: [rowOf(rows, 'a').status, rowOf(rows, 'b').status],
      passFailed: logger.error.mock.calls.length,
    }).toEqual({ published: 2, statuses: [OUTBOX_STATUS.published, OUTBOX_STATUS.published], passFailed: 0 });
  });

  it('the coalescing metric throws before delivery: the events are still delivered and marked', async () => {
    // One aggregate: coalescing on delivery groups the events of one key.
    await put(
      pending('m', { eventType: MERGED, createdAt: at(-3_000) }),
      pending('m', { eventType: MERGED, createdAt: at(-2_000) }),
    );
    metrics.coalesced.mockImplementation(() => {
      throw new Error('label not registered');
    });
    const { relay } = relayOf(async () => undefined, {
      coalescing: {
        lockNamespace: 1,
        rules: {
          [MERGED]: {
            quietMs: 1_000,
            maxDelayMs: 2_000,
            merge: (_target: unknown, source: unknown): unknown => source,
          },
        },
      },
    });

    await relay.runOnce();

    const { rows } = await pool().query<{ status: string }>(
      `SELECT status FROM ${TABLE} WHERE event_type = $1`,
      [MERGED],
    );
    expect(rows.map((row) => row.status)).toEqual([OUTBOX_STATUS.published, OUTBOX_STATUS.published]);
    // Fixture control: coalescing on delivery really happened.
    expect(metrics.coalesced).toHaveBeenCalled();
  });

  it('the logger throws: the pass does not crash, the delivery is marked', async () => {
    await put(pending('l'));
    logger.warn.mockImplementation(() => {
      throw new Error('logger unavailable');
    });
    logger.log.mockImplementation(() => {
      throw new Error('logger unavailable');
    });
    metrics.delivered.mockImplementation(() => {
      throw new Error('label not registered');
    });
    const { relay } = relayOf(async () => undefined);

    await relay.runOnce();

    expect(rowOf(await read(), 'l').status).toBe(OUTBOX_STATUS.published);
  });

  it('a stuck delivery that exhausted attempts and lifetime goes to DEAD before the claim and without a delivery', async () => {
    const window = relayOf(async () => undefined).store.config.reclaimStuckAfterMs;
    const stuckAt = at(-window - 1);
    await put(
      pending('crashes', {
        status: OUTBOX_STATUS.dispatching,
        claimedAt: stuckAt,
        attempts: OUTBOX_DEFAULTS.maxAttempts - 1,
        createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs - 1),
      }),
      pending('young', {
        status: OUTBOX_STATUS.dispatching,
        claimedAt: stuckAt,
        attempts: OUTBOX_DEFAULTS.maxAttempts - 1,
        createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs + 60_000),
      }),
      pending('early', {
        status: OUTBOX_STATUS.dispatching,
        claimedAt: stuckAt,
        attempts: 1,
        createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs - 1),
      }),
    );
    const delivered: string[] = [];
    const { relay } = relayOf(async (delivery) => {
      delivered.push(String((delivery.payload as { label: string }).label));
    });

    const report = await relay.runOnce();

    const rows = await read();
    expect(rowOf(rows, 'crashes')).toMatchObject({
      status: OUTBOX_STATUS.dead,
      attempts: OUTBOX_DEFAULTS.maxAttempts,
      last_error: expect.stringContaining('never reached a mark') as unknown as string,
    });
    // The young one and the one stuck early are reclaimed (an attempt spent) and delivered.
    expect(rowOf(rows, 'young')).toMatchObject({
      status: OUTBOX_STATUS.published,
      attempts: OUTBOX_DEFAULTS.maxAttempts,
    });
    expect(rowOf(rows, 'early')).toMatchObject({ status: OUTBOX_STATUS.published, attempts: 2 });
    expect(delivered.sort()).toEqual(['early', 'young']);
    expect(report).toMatchObject({ dead: 1, published: 2 });
  });

  it('an event that crashes the delivery is not reclaimed forever: each reclaim is an attempt, DEAD at the end', async () => {
    await put(pending('poison', { maxAttempts: 3, createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs - 1) }));
    // "The process crashes" on the event: the claim happened, there was no mark.
    const { store } = relayOf(async () => undefined);
    for (let crash = 0; crash < 5; crash += 1) {
      await store.claimBatch(10, now);
      now = new Date(now.getTime() + store.config.reclaimStuckAfterMs + 1);
      const retired = await store.retireStuck(now);
      if (retired.length > 0) {
        break;
      }
    }
    expect(rowOf(await read(), 'poison')).toMatchObject({ status: OUTBOX_STATUS.dead, attempts: 3 });
  });

  describe('the "drain" pass', () => {
    const many = (count: number): Seed[] =>
      Array.from({ length: count }, (_, i) =>
        pending(`d-${String(i).padStart(3, '0')}`, { createdAt: at(-60_000 + i) }),
      );
    const statuses = async (): Promise<Record<string, number>> => {
      const { rows } = await pool().query<{ status: string; n: number }>(
        `SELECT status, count(*)::int AS n FROM ${TABLE} GROUP BY status`,
      );
      return Object.fromEntries(rows.map((row) => [row.status, row.n]));
    };

    it('a full batch means the next claim at once; a partial one ends the series: 25 events with batch 10 give three passes', async () => {
      await put(...many(25));
      const { relay } = relayOf(async () => undefined, { batchSize: 10 });

      const report = await relay.drain();

      expect(report).toMatchObject({ passes: 3, claimed: 25, published: 25, budgetExhausted: false });
      expect(await statuses()).toEqual({ [OUTBOX_STATUS.published]: 25 });
    });

    it('budget 0 means one pass per tick; the rest waits for the next one, the result says the budget ran out', async () => {
      await put(...many(25));
      const { relay } = relayOf(async () => undefined, { batchSize: 10, drainBudgetMs: 0 });

      const report = await relay.drain();

      expect(report).toMatchObject({ passes: 1, published: 10, budgetExhausted: true });
      expect(await statuses()).toEqual({ [OUTBOX_STATUS.published]: 10, [OUTBOX_STATUS.pending]: 15 });
    });

    it('the budget follows the relay clock: the series ends as soon as it is spent', async () => {
      await put(...many(25));
      // Each clock read moves it by a second: a budget of 2 s runs out after the first pass.
      let ticks = 0;
      const { relay } = relayOf(
        async () => undefined,
        { batchSize: 10, drainBudgetMs: 2_000 },
        {
          clock: () => {
            ticks += 1;
            return new Date(NOW.getTime() + ticks * 1_000);
          },
        },
      );

      const report = await relay.drain();

      expect(report).toMatchObject({ passes: 1, published: 10, budgetExhausted: true });
    });

    it('stop in the middle of a series: the running pass finishes the marks, the next one does not start', async () => {
      await put(...many(30));
      let release: () => void = () => undefined;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let entered: () => void = () => undefined;
      const inDelivery = new Promise<void>((resolve) => {
        entered = resolve;
      });
      const { relay } = relayOf(
        async () => {
          entered();
          await gate;
        },
        { batchSize: 10, deliveryTimeoutMs: 10_000 },
      );

      const draining = relay.drain();
      await inDelivery;
      const stopping = relay.stop();
      release();
      await stopping;
      const report = await draining;

      expect(report).toMatchObject({ passes: 1, published: 10 });
      expect(await statuses()).toEqual({ [OUTBOX_STATUS.published]: 10, [OUTBOX_STATUS.pending]: 20 });
    });

    it('single-flight: a second call during a series gets its result instead of starting its own', async () => {
      await put(...many(5));
      const { relay } = relayOf(async () => undefined, { batchSize: 10 });

      const [first, second] = await Promise.all([relay.drain(), relay.drain()]);

      expect(second).toBe(first);
      expect(first).toMatchObject({ passes: 1, published: 5 });
    });
  });

  it('stop with a deadline: marks that stopped answering hold the stop no longer than marksTimeoutMs', async () => {
    await put(pending('hung', { attempts: 2 }));
    let entered: () => void = () => undefined;
    const inDelivery = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const { relay, store } = relayOf(
      async () => {
        entered();
        await new Promise(() => undefined);
      },
      { deliveryTimeoutMs: 10_000 },
    );
    // The database "froze" on a mark: there is never an answer.
    let markStarted = false;
    jest.spyOn(store, 'markDeferredMany').mockImplementation(() => {
      markStarted = true;
      return new Promise(() => undefined);
    });
    void relay.runOnce();
    await inDelivery;

    await relay.stop({ deadlineMs: 10, marksTimeoutMs: 30 });

    expect(markStarted).toBe(true);
    expect(logger.warn.mock.calls.map(([text]) => String(text))).toContainEqual(
      expect.stringContaining('the pass marks did not finish within 30 ms'),
    );
  });

  it('stop: an invalid marks ceiling is refused', async () => {
    await put(pending('x'));
    const { relay } = relayOf(async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
    });
    const pass = relay.runOnce();
    await expect(relay.stop({ deadlineMs: 1, marksTimeoutMs: -1 })).rejects.toThrow('marksTimeoutMs');
    await pass;
  });

  it('pass marks are a constant number of statements: 30 failures and 30 deferrals give one statement each', async () => {
    await put(
      ...Array.from({ length: 30 }, (_, i) => pending(`f${i}`, { createdAt: at(-60_000 + i) })),
      ...Array.from({ length: 30 }, (_, i) =>
        pending(`d${i}`, { createdAt: at(-30_000 + i), eventType: OTHER_TYPE }),
      ),
    );
    const { relay, store } = relayOf(
      async (delivery) => {
        throw delivery.eventType === OTHER_TYPE ? new OutboxDeliveryDeferredError('busy') : new Error('boom');
      },
      { batchSize: 60 },
    );
    const failed = jest.spyOn(store, 'markFailedMany');
    const deferred = jest.spyOn(store, 'markDeferredMany');

    const report = await relay.runOnce();

    expect({ failedCalls: failed.mock.calls.length, deferredCalls: deferred.mock.calls.length }).toEqual({
      failedCalls: 1,
      deferredCalls: 1,
    });
    expect(report).toMatchObject({ claimed: 60, failed: 30, deferred: 30, markErrors: 0, stale: 0 });
  });

  describe('wakeup', () => {
    /** A source the check controls. */
    const manualWakeup = () => {
      const listeners = new Set<() => void>();
      return {
        listeners,
        source: {
          subscribe: (onWake: () => void) => {
            listeners.add(onWake);
            return () => listeners.delete(onWake);
          },
        },
        wake: () => {
          for (const listener of listeners) {
            listener();
          }
        },
      };
    };

    it('a wakeup gives a pass at once, without a tick; stop unsubscribes', async () => {
      await put(pending('e'));
      const wakeup = manualWakeup();
      let delivered: () => void = () => undefined;
      const done = new Promise<void>((resolve) => {
        delivered = resolve;
      });
      const { relay } = relayOf(async () => delivered(), {}, { wakeup: wakeup.source });

      relay.start(3_600_000);
      wakeup.wake();
      await done;
      await relay.stop();

      expect(wakeup.listeners.size).toBe(0);
    });

    it('a wakeup during a series gives one more series after it: an event written after the claim does not wait for the tick', async () => {
      await put(pending('first'));
      const wakeup = manualWakeup();
      let release: () => void = () => undefined;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let entered: () => void = () => undefined;
      const inDelivery = new Promise<void>((resolve) => {
        entered = resolve;
      });
      const seen: string[] = [];
      let lateDelivered: () => void = () => undefined;
      const late = new Promise<void>((resolve) => {
        lateDelivered = resolve;
      });
      const { relay } = relayOf(
        async (delivery) => {
          seen.push(delivery.aggregateId);
          if (delivery.aggregateId === 'first') {
            entered();
            await gate;
          } else {
            lateDelivered();
          }
        },
        { deliveryTimeoutMs: 10_000 },
        { wakeup: wakeup.source },
      );

      relay.start(3_600_000);
      wakeup.wake();
      await inDelivery;
      await put(pending('late'));
      wakeup.wake();
      release();
      await late;
      await relay.stop();

      expect(seen).toEqual(['first', 'late']);
    });
    it('a wakeup during a SINGLE pass (runOnce, not a series) gives a series after it: the wakeup is not lost', async () => {
      await put(pending('first'));
      const wakeup = manualWakeup();
      let release: () => void = () => undefined;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let entered: () => void = () => undefined;
      const inDelivery = new Promise<void>((resolve) => {
        entered = resolve;
      });
      const seen: string[] = [];
      let lateDelivered: () => void = () => undefined;
      const late = new Promise<void>((resolve) => {
        lateDelivered = resolve;
      });
      const { relay } = relayOf(
        async (delivery) => {
          seen.push(delivery.aggregateId);
          if (delivery.aggregateId === 'first') {
            entered();
            await gate;
          } else {
            lateDelivered();
          }
        },
        { deliveryTimeoutMs: 10_000 },
        { wakeup: wakeup.source },
      );

      relay.start(3_600_000);
      // The start tick has not come yet: the pass is started by hand.
      const pass = relay.runOnce();
      await inDelivery;
      await put(pending('late'));
      wakeup.wake();
      release();
      await pass;
      await late;
      await relay.stop();

      expect(seen).toEqual(['first', 'late']);
    });
  });

  describe('delivery wrapper (around)', () => {
    it('gets the request with the event traceparent; the outcome is the delivery outcome', async () => {
      await put(pending('ok'), pending('fail'));
      const seen: Array<[string, string | null]> = [];
      const { relay } = relayOf(
        async (delivery) => {
          if (delivery.aggregateId === 'fail') {
            throw new Error('boom');
          }
        },
        {},
        {
          around: async (delivery, deliver) => {
            seen.push([delivery.aggregateId, delivery.traceparent]);
            await deliver();
          },
        },
      );

      const report = await relay.runOnce();

      expect(seen.sort()).toEqual([
        ['fail', null],
        ['ok', null],
      ]);
      expect(report).toMatchObject({ published: 1, failed: 1 });
    });

    it('a wrapper that swallowed a failure does not make it a delivery; one that did not call the delivery is a failure', async () => {
      await put(pending('swallowed'), pending('skipped'));
      const { relay } = relayOf(
        async () => {
          throw new Error('boom');
        },
        {},
        {
          around: async (delivery, deliver) => {
            if (delivery.aggregateId === 'swallowed') {
              await deliver().catch(() => undefined);
            }
          },
        },
      );

      const report = await relay.runOnce();

      const rows = await read();
      expect(report).toMatchObject({ published: 0, failed: 2 });
      expect(rowOf(rows, 'swallowed').last_error).toBe('boom');
      expect(rowOf(rows, 'skipped').last_error).toContain('around wrapper did not call the delivery');
    });
    it('the wrapper called the delivery twice and RETHREW the second call failure: the first outcome wins, delivered, the receiver got it once', async () => {
      await put(pending('ok'));
      const calls: string[] = [];
      const { relay } = relayOf(
        async (delivery) => {
          calls.push(delivery.aggregateId);
        },
        {},
        {
          around: async (_delivery, deliver) => {
            await deliver();
            await deliver();
          },
        },
      );

      const report = await relay.runOnce();

      expect({ calls, report: { published: report.published, failed: report.failed } }).toEqual({
        calls: ['ok'],
        report: { published: 1, failed: 0 },
      });
      expect(rowOf(await read(), 'ok').status).toBe(OUTBOX_STATUS.published);
    });

    it('a wrapper that called the delivery twice (a retry inside the wrapper) sends ONE delivery to the receiver', async () => {
      await put(pending('ok'), pending('fail'));
      const calls: string[] = [];
      const second: string[] = [];
      const { relay } = relayOf(
        async (delivery) => {
          calls.push(delivery.aggregateId);
          if (delivery.aggregateId === 'fail') {
            throw new Error('boom');
          }
        },
        {},
        {
          around: async (_delivery, deliver) => {
            await deliver().catch(() => undefined);
            await deliver().catch((error: unknown) => {
              second.push((error as Error).message);
            });
          },
        },
      );

      const report = await relay.runOnce();

      const rows = await read();
      expect(calls.sort()).toEqual(['fail', 'ok']);
      expect(report).toMatchObject({ published: 1, failed: 1 });
      expect(rowOf(rows, 'fail').last_error).toBe('boom');
      expect(second).toEqual([
        expect.stringContaining('exactly once'),
        expect.stringContaining('exactly once'),
      ]);
    });
  });

  it('start: an invalid period is refused; a second start is refused', () => {
    const { relay } = relayOf(async () => undefined);

    expect(() => relay.start(0)).toThrow('pollIntervalMs');
    relay.start(60_000);
    try {
      expect(() => relay.start(60_000)).toThrow('already started');
    } finally {
      void relay.stop();
    }
  });
});
