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

/** The field of a setting refusal; not a refusal gives `'accepted'`. */
const refusal = (options: Partial<OutboxOptions>): string => {
  try {
    resolve(options);
    return 'accepted';
  } catch (error) {
    return error instanceof OutboxConfigError ? error.field : `another failure: ${String(error)}`;
  }
};

describe('resolveOutboxConfig', () => {
  describe('reclaim window against the worst pass', () => {
    /**
     * Marks are set after the whole batch, the worst pass is ⌈batch / window⌉ waves
     * of the delivery ceiling. A window smaller than a pass means a neighbouring replica takes
     * a batch that is still running (with 60 s that is what happened); a much larger one means an event of a dead
     * replica waits longer than needed to come back.
     */
    it('by default, 3 minutes: the worst pass of 160 s plus a wave for the marks', () => {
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
      'the derived window is a pass plus the margin, not less than a pass with the margin and not more than two: %j',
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

    it('a set window: less than a pass with the margin and more than two passes with the margin is refused; in between is accepted', () => {
      // A pass of 160 s, a margin of 10 s for database work.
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
        withMargin: 'accepted',
        twice: 'accepted',
        beyond: 'reclaimStuckAfterMs',
        oldDefault: 'reclaimStuckAfterMs',
        ownMargin: 'accepted',
      });
    });

    it('short delivery ceiling: the margin is not one wave but reclaimMarginMs', () => {
      const config = resolve({ batchSize: 25, dispatchConcurrency: 25, deliveryTimeoutMs: 500 });

      expect({ worstPassMs: config.worstPassMs, reclaimStuckAfterMs: config.reclaimStuckAfterMs }).toEqual({
        worstPassMs: 500,
        reclaimStuckAfterMs: 500 + OUTBOX_DEFAULTS.reclaimMarginMs,
      });
    });
  });

  it('default values and options', () => {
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

  it('the default INSERT is below the protocol parameter limit; above the limit is refused', () => {
    // With the optional columns (headers, id): the worst INSERT is 15 parameters per row.
    const columns = OUTBOX_INSERTED_COLUMNS.length + OUTBOX_OPTIONAL_INSERTED_COLUMNS.length;
    const ceiling = Math.floor(POSTGRES_LIMIT.maxBindParameters / columns);

    expect(columns).toBe(15);
    expect(OUTBOX_DEFAULTS.insertBatchSize * columns).toBeLessThan(POSTGRES_LIMIT.maxBindParameters);
    expect({
      max: refusal({ insertBatchSize: ceiling }),
      over: refusal({ insertBatchSize: ceiling + 1 }),
    }).toEqual({
      max: 'accepted',
      over: 'insertBatchSize',
    });
  });

  it('invalid values are refused with the setting name', () => {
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
    expect(refusal({ deadAfterMs: 0 })).toBe('accepted');
    expect(refusal({ drainBudgetMs: 0 })).toBe('accepted');
    expect(refusal({ maxPayloadBytes: POSTGRES_LIMIT.maxJsonbBytes })).toBe('accepted');
  });

  it('coalescing: an empty rule set, a rule without merge, a ceiling below the quiet period, a key outside int4 are refused', () => {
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
    ).toBe('accepted');
  });
});

describe('outboxBackoffMs', () => {
  const config = { backoffBaseMs: 5_000, backoffMaxMs: 600_000, backoffMultiplier: 2 };

  it('exponent of the base, cap before jitter, jitter in [0, base)', () => {
    const pauses = [1, 2, 3, 7, 8, 1_000].map((attempts) => outboxBackoffMs(attempts, config, () => 0));

    expect(pauses).toEqual([5_000, 10_000, 20_000, 320_000, 600_000, 600_000]);
    expect(outboxBackoffMs(1, config, () => 0.999_999)).toBe(5_000 + 4_999);
    expect(outboxBackoffMs(1_000, config, () => 0.5)).toBe(600_000 + 2_500);
  });
});
