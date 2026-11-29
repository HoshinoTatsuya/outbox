import { withPgTransaction } from '../adapters/pg/with-pg-transaction';
import { resolveOutboxConfig } from '../config/resolve-outbox-config';
import { OutboxStallWatch } from '../stall/outbox-stall-watch';
import { prepareOutboxMessage } from '../store/prepare-outbox-message';
import type { OutboxOptions } from '../types/outbox-options.type';
import { OutboxConfigError } from './outbox-config.error';
import { outboxValueText } from './outbox-value-text';

/**
 * The class "`String(value)` without protection": a value that cannot be converted to a
 * string, in a failure text, replaced its own failure with the TypeError "Cannot convert
 * object to primitive value" without the field name, and in failure handling it cut off the
 * path that must complete.
 */
describe('outboxValueText and the failure texts built from it', () => {
  const opaque = (): unknown => Object.create(null);

  it('converts to a string what String throws on: an object without a prototype, a throwing toString and a Proxy', () => {
    const throwingToString = {
      toString: () => {
        throw new Error('toString');
      },
    };
    const hostile = new Proxy(
      {},
      {
        get: () => {
          throw new Error('trap');
        },
      },
    );

    expect([
      outboxValueText(opaque()),
      outboxValueText(throwingToString),
      outboxValueText(hostile),
      outboxValueText(7),
    ]).toEqual(['[object Object]', '[object Object]', '[value cannot be converted to a string]', '7']);
  });

  it('a setting with an unconvertible value gives OutboxConfigError with the field name, not a TypeError', () => {
    const fieldOf = (options: Partial<OutboxOptions>): string => {
      try {
        resolveOutboxConfig({ table: 'outbox', ...options });
        return 'accepted';
      } catch (error) {
        return error instanceof OutboxConfigError ? error.field : `another failure: ${(error as Error).name}`;
      }
    };

    expect([
      fieldOf({ maxAttempts: opaque() as number }),
      fieldOf({ backoffMultiplier: opaque() as number }),
    ]).toEqual(['maxAttempts', 'backoffMultiplier']);
  });

  it('an event with unconvertible maxAttempts, id and deliverAt gives a RangeError with the field name', () => {
    const config = resolveOutboxConfig({ table: 'outbox' });
    const base = { aggregateType: 'a', aggregateId: 'x', eventType: 't', payload: {} };
    const messageOf = (patch: Record<string, unknown>): string => {
      try {
        prepareOutboxMessage(config, { ...base, ...patch } as never, new Date(0), undefined);
        return 'accepted';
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

  it('withPgTransaction: BEGIN failed with a NON-error: the same failure goes outward, the connection is released to the pool as unusable', async () => {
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

    const failure = await withPgTransaction(pool, async () => 'never reached').then(
      () => null,
      (error: unknown) => error,
    );

    expect({ same: failure === thrown, released: released.map((error) => error instanceof Error) }).toEqual({
      same: true,
      released: [true],
    });
  });

  it('OutboxStallWatch: a wait time as an object without a prototype gives a warning and a stall, not a TypeError', async () => {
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
