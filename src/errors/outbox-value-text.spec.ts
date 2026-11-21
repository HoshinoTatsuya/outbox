import { withPgTransaction } from '../adapters/pg/with-pg-transaction';
import { resolveOutboxConfig } from '../config/resolve-outbox-config';
import { OutboxStallWatch } from '../stall/outbox-stall-watch';
import { prepareOutboxMessage } from '../store/prepare-outbox-message';
import type { OutboxOptions } from '../types/outbox-options.type';
import { OutboxConfigError } from './outbox-config.error';
import { outboxValueText } from './outbox-value-text';

/**
 * Класс «`String(значение)` без защиты»: значение, которое не приводится к
 * строке, в тексте отказа подменяло свой отказ на TypeError «Cannot convert
 * object to primitive value» — без имени поля, а в обработке отказа — обрывом
 * пути, который обязан завершиться.
 */
describe('outboxValueText и тексты отказов из него', () => {
  const opaque = (): unknown => Object.create(null);

  it('приводит к строке то, на чём String бросает: объект без прототипа, бросающий toString и Proxy', () => {
    const throwingToString = {
      toString: () => {
        throw new Error('toString');
      },
    };
    const hostile = new Proxy(
      {},
      {
        get: () => {
          throw new Error('ловушка');
        },
      },
    );

    expect([
      outboxValueText(opaque()),
      outboxValueText(throwingToString),
      outboxValueText(hostile),
      outboxValueText(7),
    ]).toEqual(['[object Object]', '[object Object]', '[значение не приводится к строке]', '7']);
  });

  it('настройка с непреобразуемым значением — OutboxConfigError с именем поля, а не TypeError', () => {
    const fieldOf = (options: Partial<OutboxOptions>): string => {
      try {
        resolveOutboxConfig({ table: 'outbox', ...options });
        return 'принято';
      } catch (error) {
        return error instanceof OutboxConfigError ? error.field : `другой отказ: ${(error as Error).name}`;
      }
    };

    expect([
      fieldOf({ maxAttempts: opaque() as number }),
      fieldOf({ backoffMultiplier: opaque() as number }),
    ]).toEqual(['maxAttempts', 'backoffMultiplier']);
  });

  it('событие с непреобразуемыми maxAttempts, id и deliverAt — RangeError с именем поля', () => {
    const config = resolveOutboxConfig({ table: 'outbox' });
    const base = { aggregateType: 'a', aggregateId: 'x', eventType: 't', payload: {} };
    const messageOf = (patch: Record<string, unknown>): string => {
      try {
        prepareOutboxMessage(config, { ...base, ...patch } as never, new Date(0), undefined);
        return 'принято';
      } catch (error) {
        return `${(error as Error).name}: ${(error as Error).message.split(' — ')[0]}`;
      }
    };

    expect([
      messageOf({ maxAttempts: opaque() }),
      messageOf({ id: opaque() }),
      messageOf({ deliverAt: opaque() }),
    ]).toEqual([
      'RangeError: outbox.enqueue: maxAttempts',
      'RangeError: outbox.enqueue: id',
      'RangeError: outbox.enqueue: deliverAt',
    ]);
  });

  it('withPgTransaction: BEGIN отказал НЕ ошибкой — наружу тот же отказ, соединение отдано пулу как негодное', async () => {
    const thrown = opaque();
    const released: unknown[] = [];
    const pool = {
      connect: async () => ({
        query: async () => {
          throw thrown;
        },
        release: (error?: Error | boolean) => {
          released.push(error);
        },
      }),
    };

    const failure = await withPgTransaction(pool, async () => 'не дошло').then(
      () => null,
      (error: unknown) => error,
    );

    expect({ same: failure === thrown, released: released.map((error) => error instanceof Error) }).toEqual({
      same: true,
      released: [true],
    });
  });

  it('OutboxStallWatch: время ожидания объектом без прототипа — предупреждение и застой, а не TypeError', async () => {
    const warn = jest.fn();
    const sent: string[] = [];
    const watch = new OutboxStallWatch({
      groups: { g: { eventTypes: ['t'], lagMs: 1 } },
      repeatMs: 1,
      sendTimeoutMs: 1_000,
      notify: async (notice) => {
        sent.push(notice.kind);
      },
      logger: { log: jest.fn(), warn, error: jest.fn() },
    });
    const oldest = Object.assign(Object.create(null) as object, { getTime: () => Number.NaN }) as Date;

    await watch.observe(
      { pending: 1, dead: 0, dispatching: 0, oldestPendingAt: null, oldestPendingAtByGroup: { g: oldest } },
      1_000,
    );

    expect({ sent, warned: warn.mock.calls.length }).toEqual({ sent: ['stalled'], warned: 1 });
  });
});
