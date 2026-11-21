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
/** Потолок доставки в спеке — короткий: проверка потолка не ждёт 20 с. */
const CEILING_MS = 200;

/**
 * Что проход релея оставляет в строке события — на настоящей базе: доставка,
 * провал, отсрочка, DEAD, REJECTED, слияние при доставке, потолок, опоздавшие
 * отметки, отказ базы. Часы — поддельные (`clock`), строки — с ними же.
 */
describeDb('OutboxRelay на настоящей базе', () => {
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

  it('доставка: PUBLISHED, причины нет, попытки не тронуты; порту — payload, события и сигнал', async () => {
    await put(pending('e', { attempts: 2, lastError: 'прошлый отказ' }));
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

  it('отказ доставки: PENDING, попытка +1, причина — текст отказа, следующая попытка — через backoff', async () => {
    await put(pending('e', { attempts: 1 }));
    const before = rowOf(await read(), 'e');
    const { relay } = relayOf(async () => {
      throw new Error('получатель ответил 500');
    });

    const report = await relay.runOnce();

    expect(rowOf(await read(), 'e')).toEqual({
      ...before,
      status: OUTBOX_STATUS.pending,
      attempts: 2,
      last_error: 'получатель ответил 500',
      claimed_at: NOW,
      claimed_by: expect.any(String) as unknown as string,
      next_attempt_at: at(OUTBOX_DEFAULTS.backoffBaseMs * 2 + JITTER),
    });
    expect(report).toMatchObject({ failed: 1, published: 0, dead: 0 });
    expect(metrics.delivered.mock.calls).toEqual([[DEFAULT_TYPE, OUTBOX_DELIVERY_RESULT.failed]]);
    expect(logger.warn).toHaveBeenCalledTimes(1);
  });

  it('синхронный бросок доставки — тот же провал, проход не падает', async () => {
    await put(pending('e'));
    const { relay } = relayOf(() => {
      throw new Error('синхронно');
    });

    await relay.runOnce();

    expect(rowOf(await read(), 'e')).toMatchObject({
      status: OUTBOX_STATUS.pending,
      attempts: 1,
      last_error: 'синхронно',
    });
  });

  it('отсрочка: PENDING без траты попытки; остальные события типа в проходе получателю не отправляются; тип на паузе до её конца', async () => {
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
          throw new OutboxDeliveryDeferredError('очередь получателя полна');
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
        last_error: 'очередь получателя полна',
        next_attempt_at: at(OUTBOX_DEFAULTS.backpressureDelayMs + JITTER),
      });
    }
    expect(rowOf(rows, 'o1').status).toBe(OUTBOX_STATUS.published);
    expect(first).toMatchObject({ deferred: 2, published: 1, pausedTypes: [DEFAULT_TYPE] });

    // Пока пауза идёт, новые события типа не захватываются, хотя их срок настал; другие типы — да.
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

    // Пауза кончилась — тип снова захватывается (d1, d2 ещё ждут своего срока).
    now = at(OUTBOX_DEFAULTS.backpressureDelayMs);
    const after = await relay.runOnce();
    expect({ calls: calls.slice(3), paused: after.pausedTypes }).toEqual({ calls: ['d3'], paused: [] });
  });

  it('последняя попытка события старше срока: DEAD и одна запись журнала с причиной; моложе — повтор', async () => {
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
      `[outbox] событие ${rowOf(rows, 'old').id} (${DEFAULT_TYPE}) ушло в DEAD после 10 попыток: boom`,
    );
  });

  it('событие без обработчика (OutboxHandlers): провал с тратой попытки и причиной', async () => {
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
      last_error: 'outbox: нет обработчика события test.nobody',
    });
  });

  it('потолок: доставка, которая не ответит, — провал с причиной, сигнал прерван, проход не ждёт её; классификатор не спрашивается', async () => {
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
    // Получатель не ответит никогда: разрешившийся проход — уже доказательство,
    // что сработал потолок, а зависание поймал бы таймаут теста.
    const report = await relay.runOnce();

    expect(rowOf(await read(), 'e')).toMatchObject({
      status: OUTBOX_STATUS.pending,
      attempts: 1,
      last_error: `получатель события ${DEFAULT_TYPE} не ответил за ${CEILING_MS} мс`,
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

  it('опция rejected: вердикт reject — REJECTED сразу; без опции — обычный повтор', async () => {
    const reject: OutboxDeliveryPort = async () => {
      throw new OutboxDeliveryRejectedError('домен невалиден');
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
        reason: 'домен невалиден',
        publishedAt: NOW,
        rejected: 1,
      },
    });
    expect(metrics.delivered.mock.calls).toEqual([
      [DEFAULT_TYPE, OUTBOX_DELIVERY_RESULT.failed],
      [DEFAULT_TYPE, OUTBOX_DELIVERY_RESULT.rejected],
    ]);
  });

  it('классификатор: satisfied — доставлено; бросок классификатора — повтор', async () => {
    await put(pending('satisfied', { createdAt: at(-2_000) }), pending('broken', { createdAt: at(-1_000) }));
    const { relay } = relayOf(
      async () => {
        throw new Error('409 уже есть');
      },
      {},
      {
        classify: (_error, delivery) => {
          if (delivery.aggregateId === 'broken') {
            throw new Error('классификатор сломан');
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

  it('слияние при доставке: события одного ключа — один запрос со слитым payload, исход — у всех', async () => {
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
          throw new Error('отказ группы');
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

  it('опоздавшая отметка: строку перехватили посреди доставки — итог перехватчика не тронут, отметка посчитана', async () => {
    await put(pending('e'));
    const { relay } = relayOf(async (delivery) => {
      // «Соседняя реплика» перехватила строку, пока шла доставка.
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

  it('отметки — по инструкции на вид исхода и изолированы: отказ одной не отменяет остальные, успех — первым', async () => {
    await put(
      pending('ok', { createdAt: at(-4_000) }),
      pending('f1', { createdAt: at(-3_000) }),
      pending('f2', { createdAt: at(-2_000) }),
      pending('later', { createdAt: at(-1_000), eventType: OTHER_TYPE }),
    );
    const { relay, store } = relayOf(async (delivery) => {
      if (delivery.aggregateId === 'later') {
        throw new OutboxDeliveryDeferredError('занят');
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
      throw new Error('база моргнула');
    });

    const report = await relay.runOnce();

    const rows = await read();
    // Одна инструкция на вид исхода, а не по запросу на событие.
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
      // Отметка провалов упала целиком: события ждут перехвата, остальные исходы не задеты.
      f1: OUTBOX_STATUS.dispatching,
      f2: OUTBOX_STATUS.dispatching,
      later: OUTBOX_STATUS.pending,
      markErrors: 1,
      deferred: 1,
    });
  });

  it('отказ базы: проход не падает, одна запись об отказе прохода с причиной Postgres', async () => {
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
      `[outbox] проход релея не удался: relation "${TABLE}" does not exist`,
    );
  });

  it('stop с дедлайном: зависшая доставка прервана, событие в PENDING без траты попытки', async () => {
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
        // Получатель, игнорирующий сигнал: не отвечает никогда.
        await new Promise(() => undefined);
      },
      { deliveryTimeoutMs: 10_000 },
    );
    const pass = relay.runOnce();
    await inDelivery;
    // Получатель сигнал игнорирует: вернувшиеся stop и проход — уже доказательство дедлайна.
    await relay.stop({ deadlineMs: 30 });
    const report = await pass;

    expect(aborted).toBe(true);
    expect(rowOf(await read(), 'hung')).toMatchObject({
      status: OUTBOX_STATUS.pending,
      attempts: before.attempts,
      // Прерванное остановкой — в PENDING СРАЗУ: без паузы и без разброса
      // (разброс — для отсрочек получателя, а не для своей остановки).
      next_attempt_at: NOW,
    });
    expect(report).toMatchObject({ failed: 0, dead: 0 });
  });

  it('stop с дедлайном, проход уложился — ничего не прерывается', async () => {
    await put(pending('fast'));
    const { relay } = relayOf(async () => undefined);
    const pass = relay.runOnce();
    await relay.stop({ deadlineMs: 5_000 });
    expect((await pass).published).toBe(1);
  });

  it('stop: неверный дедлайн — отказ', async () => {
    await put(pending('x'));
    const { relay } = relayOf(async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
    });
    const pass = relay.runOnce();
    await expect(relay.stop({ deadlineMs: -1 })).rejects.toThrow('deadlineMs');
    await pass;
  });

  it('NUL в причине отказа вырезается: отметка проходит, а не падает вечно', async () => {
    await put(pending('nul'));
    const { relay } = relayOf(async () => {
      throw new Error('битый\u0000ответ');
    });
    const report = await relay.runOnce();
    expect(report).toMatchObject({ failed: 1, markErrors: 0 });
    expect(rowOf(await read(), 'nul').last_error).toBe('битыйответ');
  });

  it('single-flight: проход, начатый во время идущего, пропускается; stop ждёт идущий проход', async () => {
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

  it('метрика бросает — доставка отмечена: пачка не остаётся DISPATCHING для повторной доставки', async () => {
    await put(pending('a'), pending('b'));
    metrics.delivered.mockImplementation(() => {
      throw new Error('метка не зарегистрирована');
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
    // Отказ метрики — одна строка на метод, а не на каждый вызов.
    expect(
      logger.warn.mock.calls.filter(([line]) => String(line).includes('метрика delivered')),
    ).toHaveLength(1);
  });

  it('метрика бросает НЕ ошибку (Object.create(null)) — обёртка не бросает сама, обе доставки отмечены', async () => {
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

  it('метрика слияния бросает до доставки — события всё равно доставлены и отмечены', async () => {
    // Один агрегат: слияние при доставке группирует события одного ключа.
    await put(
      pending('m', { eventType: MERGED, createdAt: at(-3_000) }),
      pending('m', { eventType: MERGED, createdAt: at(-2_000) }),
    );
    metrics.coalesced.mockImplementation(() => {
      throw new Error('метка не зарегистрирована');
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
    // Контроль фикстуры: слияние при доставке действительно было.
    expect(metrics.coalesced).toHaveBeenCalled();
  });

  it('логгер бросает — проход не падает, доставка отмечена', async () => {
    await put(pending('l'));
    logger.warn.mockImplementation(() => {
      throw new Error('журнал недоступен');
    });
    logger.log.mockImplementation(() => {
      throw new Error('журнал недоступен');
    });
    metrics.delivered.mockImplementation(() => {
      throw new Error('метка не зарегистрирована');
    });
    const { relay } = relayOf(async () => undefined);

    await relay.runOnce();

    expect(rowOf(await read(), 'l').status).toBe(OUTBOX_STATUS.published);
  });

  it('зависшая доставка, исчерпавшая попытки и срок, — в DEAD до захвата и без доставки', async () => {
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
      last_error: expect.stringContaining('ни разу не дошла до отметки') as unknown as string,
    });
    // Молодое и рано зависшее — перехвачены (попытка потрачена) и доставлены.
    expect(rowOf(rows, 'young')).toMatchObject({
      status: OUTBOX_STATUS.published,
      attempts: OUTBOX_DEFAULTS.maxAttempts,
    });
    expect(rowOf(rows, 'early')).toMatchObject({ status: OUTBOX_STATUS.published, attempts: 2 });
    expect(delivered.sort()).toEqual(['early', 'young']);
    expect(report).toMatchObject({ dead: 1, published: 2 });
  });

  it('событие, роняющее доставку, не перехватывается вечно: каждый перехват — попытка, в конце — DEAD', async () => {
    await put(pending('poison', { maxAttempts: 3, createdAt: at(-OUTBOX_DEFAULTS.deadAfterMs - 1) }));
    // «Процесс падает» на событии: захват прошёл, отметки не было.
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

  describe('проход «досуха»', () => {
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

    it('полная пачка — следующий захват сразу; неполная — серия кончается: 25 событий при batch 10 — три прохода', async () => {
      await put(...many(25));
      const { relay } = relayOf(async () => undefined, { batchSize: 10 });

      const report = await relay.drain();

      expect(report).toMatchObject({ passes: 3, claimed: 25, published: 25, budgetExhausted: false });
      expect(await statuses()).toEqual({ [OUTBOX_STATUS.published]: 25 });
    });

    it('бюджет 0 — один проход на тик; остаток ждёт следующего, итог говорит, что бюджет кончился', async () => {
      await put(...many(25));
      const { relay } = relayOf(async () => undefined, { batchSize: 10, drainBudgetMs: 0 });

      const report = await relay.drain();

      expect(report).toMatchObject({ passes: 1, published: 10, budgetExhausted: true });
      expect(await statuses()).toEqual({ [OUTBOX_STATUS.published]: 10, [OUTBOX_STATUS.pending]: 15 });
    });

    it('бюджет по часам релея: серия кончается, как только он израсходован', async () => {
      await put(...many(25));
      // Каждое чтение часов сдвигает их на секунду: бюджет 2 с кончается после первого прохода.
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

    it('stop посреди серии: идущий проход доигрывает отметки, следующий не начинается', async () => {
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

    it('single-flight: второй вызов во время серии получает её итог, а не начинает свою', async () => {
      await put(...many(5));
      const { relay } = relayOf(async () => undefined, { batchSize: 10 });

      const [first, second] = await Promise.all([relay.drain(), relay.drain()]);

      expect(second).toBe(first);
      expect(first).toMatchObject({ passes: 1, published: 5 });
    });
  });

  it('stop с дедлайном: отметки, переставшие отвечать, держат остановку не дольше marksTimeoutMs', async () => {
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
    // База «замерзла» на отметке: ответа нет никогда.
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
      expect.stringContaining('отметки прохода не завершились за 30 мс'),
    );
  });

  it('stop: неверный потолок отметок — отказ', async () => {
    await put(pending('x'));
    const { relay } = relayOf(async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
    });
    const pass = relay.runOnce();
    await expect(relay.stop({ deadlineMs: 1, marksTimeoutMs: -1 })).rejects.toThrow('marksTimeoutMs');
    await pass;
  });

  it('отметки прохода — константа инструкций: 30 провалов и 30 отсрочек — по одной инструкции', async () => {
    await put(
      ...Array.from({ length: 30 }, (_, i) => pending(`f${i}`, { createdAt: at(-60_000 + i) })),
      ...Array.from({ length: 30 }, (_, i) =>
        pending(`d${i}`, { createdAt: at(-30_000 + i), eventType: OTHER_TYPE }),
      ),
    );
    const { relay, store } = relayOf(
      async (delivery) => {
        throw delivery.eventType === OTHER_TYPE
          ? new OutboxDeliveryDeferredError('занят')
          : new Error('boom');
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

  describe('пробуждение (wakeup)', () => {
    /** Источник, которым управляет проверка. */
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

    it('пробуждение — проход сразу, без тика; stop отписывается', async () => {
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

    it('пробуждение во время серии — ещё одна серия после неё: событие, записанное после захвата, не ждёт тика', async () => {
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
    it('пробуждение во время ОДИНОЧНОГО прохода (runOnce, не серия) — после него серия: пробуждение не теряется', async () => {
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
      // Тик старта ещё не пришёл: проход начат вручную.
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

  describe('обёртка доставки (around)', () => {
    it('получает запрос с traceparent события; исход — исход доставки', async () => {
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

    it('обёртка, проглотившая отказ, не делает его доставкой; не вызвавшая доставку — отказ', async () => {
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
      expect(rowOf(rows, 'skipped').last_error).toContain('around не вызвала доставку');
    });
    it('обёртка вызвала доставку дважды и ПРОБРОСИЛА отказ второго вызова — исход первого: доставлено, получатель один раз', async () => {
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

    it('обёртка, вызвавшая доставку дважды (повтор внутри обёртки), — получателю уходит ОДНА доставка', async () => {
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
        expect.stringContaining('ровно один раз'),
        expect.stringContaining('ровно один раз'),
      ]);
    });
  });

  it('start: неверный период — отказ; второй start — отказ', () => {
    const { relay } = relayOf(async () => undefined);

    expect(() => relay.start(0)).toThrow('pollIntervalMs');
    relay.start(60_000);
    try {
      expect(() => relay.start(60_000)).toThrow('уже запущен');
    } finally {
      void relay.stop();
    }
  });
});
