import { OUTBOX_DEFAULTS } from '../constants/outbox-defaults.constant';
import { OUTBOX_INSERTED_COLUMNS } from '../constants/outbox-inserted-columns.constant';
import { OUTBOX_OPTIONAL_INSERTED_COLUMNS } from '../constants/outbox-optional-inserted-columns.constant';
import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import type { OutboxOptions } from '../types/outbox-options.type';
import { outboxBackoffMs } from './outbox-backoff';
import { resolveOutboxConfig } from './resolve-outbox-config';

const resolve = (options: Partial<OutboxOptions> = {}) =>
  resolveOutboxConfig({ table: 'outbox', ...options });

/** Поле отказа настройки; не отказ — `'принято'`. */
const refusal = (options: Partial<OutboxOptions>): string => {
  try {
    resolve(options);
    return 'принято';
  } catch (error) {
    return error instanceof OutboxConfigError ? error.field : `другой отказ: ${String(error)}`;
  }
};

describe('resolveOutboxConfig', () => {
  describe('окно перехвата против худшего прохода', () => {
    /**
     * Отметки ставятся после всего батча, худший проход — ⌈batch / окно⌉ волн
     * по потолку доставки. Окно меньше прохода — соседняя реплика забирает
     * ещё идущий батч (при 60 с так и было); намного больше — событие умершей
     * реплики ждёт возврата дольше нужного.
     */
    it('по умолчанию — 3 минуты: худший проход 160 с плюс волна на отметки', () => {
      const config = resolve();

      expect({ worstPassMs: config.worstPassMs, reclaimStuckAfterMs: config.reclaimStuckAfterMs }).toEqual({
        worstPassMs: 160_000,
        reclaimStuckAfterMs: 180_000,
      });
    });

    it.each([
      [{}],
      [{ batchSize: 1, dispatchConcurrency: 1, deliveryTimeoutMs: 1 }],
      [{ batchSize: 7, dispatchConcurrency: 3, deliveryTimeoutMs: 45_000 }],
      [{ batchSize: 500, dispatchConcurrency: 1_000, deliveryTimeoutMs: 5_000 }],
    ] as Array<[Partial<OutboxOptions>]>)(
      'выведенное окно — проход плюс запас, не меньше прохода с запасом и не больше двух: %j',
      (options) => {
        const config = resolve(options);
        const worst = Math.ceil(config.batchSize / config.dispatchConcurrency) * config.deliveryTimeoutMs;
        const margin = OUTBOX_DEFAULTS.reclaimMarginMs;

        expect(config.worstPassMs).toBe(worst);
        expect(config.reclaimStuckAfterMs).toBe(worst + Math.max(config.deliveryTimeoutMs, margin));
        expect(config.reclaimStuckAfterMs).toBeGreaterThanOrEqual(worst + margin);
        expect(config.reclaimStuckAfterMs).toBeLessThanOrEqual(2 * worst + margin);
      },
    );

    it('заданное окно: меньше прохода с запасом и больше двух проходов с запасом — отказ; между — принято', () => {
      // Проход 160 с, запас на работу базы 10 с.
      expect({
        equal: refusal({ reclaimStuckAfterMs: 160_000 }),
        belowMargin: refusal({ reclaimStuckAfterMs: 169_999 }),
        withMargin: refusal({ reclaimStuckAfterMs: 170_000 }),
        twice: refusal({ reclaimStuckAfterMs: 330_000 }),
        beyond: refusal({ reclaimStuckAfterMs: 330_001 }),
        oldDefault: refusal({ reclaimStuckAfterMs: 60_000 }),
        ownMargin: refusal({ reclaimMarginMs: 1_000, reclaimStuckAfterMs: 161_000 }),
      }).toEqual({
        equal: 'reclaimStuckAfterMs',
        belowMargin: 'reclaimStuckAfterMs',
        withMargin: 'принято',
        twice: 'принято',
        beyond: 'reclaimStuckAfterMs',
        oldDefault: 'reclaimStuckAfterMs',
        ownMargin: 'принято',
      });
    });

    it('короткий потолок доставки: запас — не одна волна, а reclaimMarginMs', () => {
      const config = resolve({ batchSize: 25, dispatchConcurrency: 25, deliveryTimeoutMs: 500 });

      expect({ worstPassMs: config.worstPassMs, reclaimStuckAfterMs: config.reclaimStuckAfterMs }).toEqual({
        worstPassMs: 500,
        reclaimStuckAfterMs: 500 + OUTBOX_DEFAULTS.reclaimMarginMs,
      });
    });
  });

  it('значения по умолчанию и опции', () => {
    const config = resolve();

    expect(config).toMatchObject({
      ...OUTBOX_DEFAULTS,
      table: 'outbox',
      schema: null,
      rejected: false,
      coalescing: null,
      notifyChannel: null,
      ordering: null,
      fairness: null,
      headers: false,
    });
  });

  it('INSERT по умолчанию — ниже предела параметров протокола; больше предела — отказ', () => {
    // С необязательными колонками (headers, id): худший INSERT — 15 параметров на строку.
    const columns = OUTBOX_INSERTED_COLUMNS.length + OUTBOX_OPTIONAL_INSERTED_COLUMNS.length;
    const ceiling = Math.floor(POSTGRES_LIMIT.maxBindParameters / columns);

    expect(columns).toBe(15);
    expect(OUTBOX_DEFAULTS.insertBatchSize * columns).toBeLessThan(POSTGRES_LIMIT.maxBindParameters);
    expect({
      max: refusal({ insertBatchSize: ceiling }),
      over: refusal({ insertBatchSize: ceiling + 1 }),
    }).toEqual({
      max: 'принято',
      over: 'insertBatchSize',
    });
  });

  it('неверные значения — отказ с именем настройки', () => {
    const cases: Array<[string, Partial<OutboxOptions>]> = [
      ['table', { table: 'Outbox' }],
      ['table', { table: 'out-box' }],
      ['table', { table: 'x'.repeat(64) }],
      ['schema', { schema: 'a b' }],
      ['batchSize', { batchSize: 0 }],
      ['batchSize', { batchSize: 1.5 }],
      ['dispatchConcurrency', { dispatchConcurrency: Number.NaN }],
      ['maxAttempts', { maxAttempts: 0 }],
      ['deadAfterMs', { deadAfterMs: -1 }],
      ['deliveryTimeoutMs', { deliveryTimeoutMs: 2 ** 31 }],
      ['backoffMaxMs', { backoffBaseMs: 10_000, backoffMaxMs: 9_999 }],
      ['backoffMultiplier', { backoffMultiplier: 0.5 }],
      ['backoffMultiplier', { backoffMultiplier: Number.POSITIVE_INFINITY }],
      ['backpressureDelayMs', { backpressureDelayMs: 0 }],
      ['lastErrorMaxLength', { lastErrorMaxLength: 0 }],
      ['drainBudgetMs', { drainBudgetMs: -1 }],
      ['drainBudgetMs', { drainBudgetMs: 1.5 }],
      ['maxPayloadBytes', { maxPayloadBytes: 0 }],
      ['maxPayloadBytes', { maxPayloadBytes: POSTGRES_LIMIT.maxJsonbBytes + 1 }],
      ['reclaimMarginMs', { reclaimMarginMs: 0 }],
      ['notifyChannel', { notifyChannel: 'Wake Up' }],
      ['ordering', { ordering: 'global' as never }],
      ['fairness', { fairness: 'tenant' as never }],
    ];

    expect(cases.map(([, options]) => refusal(options))).toEqual(cases.map(([field]) => field));
    expect(refusal({ deadAfterMs: 0 })).toBe('принято');
    expect(refusal({ drainBudgetMs: 0 })).toBe('принято');
    expect(refusal({ maxPayloadBytes: POSTGRES_LIMIT.maxJsonbBytes })).toBe('принято');
  });

  it('слияние: пустой набор правил, правило без merge, потолок меньше тишины, ключ вне int4 — отказ', () => {
    const merge = (a: unknown): unknown => a;
    const cases: Array<[string, OutboxOptions['coalescing']]> = [
      ['coalescing.rules', { lockNamespace: 1, rules: {} }],
      ['coalescing.rules[t]', { lockNamespace: 1, rules: { t: { quietMs: 1, maxDelayMs: 1 } as never } }],
      [
        'coalescing.rules[t].maxDelayMs',
        { lockNamespace: 1, rules: { t: { quietMs: 10, maxDelayMs: 9, merge } } },
      ],
      [
        'coalescing.rules[t].quietMs',
        { lockNamespace: 1, rules: { t: { quietMs: 0, maxDelayMs: 9, merge } } },
      ],
      [
        'coalescing.lockNamespace',
        { lockNamespace: 2 ** 31, rules: { t: { quietMs: 1, maxDelayMs: 1, merge } } },
      ],
      [
        'coalescing.keySeparator',
        { lockNamespace: 1, rules: { t: { quietMs: 1, maxDelayMs: 1, merge } }, keySeparator: '' },
      ],
    ];

    expect(cases.map(([, coalescing]) => refusal(coalescing === undefined ? {} : { coalescing }))).toEqual(
      cases.map(([field]) => field),
    );
    expect(
      refusal({
        coalescing: {
          lockNamespace: POSTGRES_LIMIT.int4Min,
          rules: { t: { quietMs: 1, maxDelayMs: 1, merge } },
        },
      }),
    ).toBe('принято');
  });
});

describe('outboxBackoffMs', () => {
  const config = { backoffBaseMs: 5_000, backoffMaxMs: 600_000, backoffMultiplier: 2 };

  it('экспонента от базы, крышка до jitter, jitter в [0, база)', () => {
    const pauses = [1, 2, 3, 7, 8, 1_000].map((attempts) => outboxBackoffMs(attempts, config, () => 0));

    expect(pauses).toEqual([5_000, 10_000, 20_000, 320_000, 600_000, 600_000]);
    expect(outboxBackoffMs(1, config, () => 0.999_999)).toBe(5_000 + 4_999);
    expect(outboxBackoffMs(1_000, config, () => 0.5)).toBe(600_000 + 2_500);
  });
});
