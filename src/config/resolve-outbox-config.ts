import { OUTBOX_DEFAULTS } from '../constants/outbox-defaults.constant';
import { OUTBOX_FAIRNESS } from '../constants/outbox-fairness.constant';
import { OUTBOX_INSERTED_COLUMNS } from '../constants/outbox-inserted-columns.constant';
import { OUTBOX_OPTIONAL_INSERTED_COLUMNS } from '../constants/outbox-optional-inserted-columns.constant';
import { OUTBOX_ORDERING } from '../constants/outbox-ordering.constant';
import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { TIMER_MAX_DELAY_MS } from '../constants/timer-max-delay.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxValueText } from '../errors/outbox-value-text';
import type { OutboxConfig } from '../types/outbox-config.type';
import type { OutboxOptions } from '../types/outbox-options.type';
import { coalescingOf } from './coalescing-of';
import { identifier } from './config-identifier';
import { integer } from './config-integer';
import { oneOf } from './config-one-of';

/**
 * Проверяет настройки и выводит окно перехвата залипшего захвата.
 *
 * Окно обязано быть БОЛЬШЕ худшего прохода: отметки ставятся после всего
 * батча, а худший проход — ⌈batchSize / dispatchConcurrency⌉ волн по
 * `deliveryTimeoutMs` (8 × 20 с = 160 с по умолчанию). Окно меньше прохода —
 * соседняя реплика забирает ещё идущий батч и доставляет его второй раз (при
 * окне 60 с так и было). Окно намного больше — событие умершей реплики ждёт
 * возврата дольше нужного: размер окна и есть время возврата. Поэтому не
 * заданное окно — худший проход плюс запас на работу базы (снятие зависших,
 * захват, четыре инструкции отметок): большее из одной волны и
 * `reclaimMarginMs` (3 мин по умолчанию). Заданное проверяется в обе стороны:
 * не меньше прохода с запасом и не больше двух проходов с запасом.
 */
export const resolveOutboxConfig = (options: OutboxOptions): OutboxConfig => {
  const value = <K extends keyof typeof OUTBOX_DEFAULTS>(key: K): number =>
    options[key] ?? OUTBOX_DEFAULTS[key];

  const batchSize = integer('batchSize', value('batchSize'), 1, POSTGRES_LIMIT.int4Max);
  const dispatchConcurrency = integer('dispatchConcurrency', value('dispatchConcurrency'));
  const deliveryTimeoutMs = integer('deliveryTimeoutMs', value('deliveryTimeoutMs'), 1, TIMER_MAX_DELAY_MS);
  const backoffBaseMs = integer('backoffBaseMs', value('backoffBaseMs'));
  const backoffMaxMs = integer('backoffMaxMs', value('backoffMaxMs'), backoffBaseMs);
  const backoffMultiplier = value('backoffMultiplier');
  if (!Number.isFinite(backoffMultiplier) || backoffMultiplier < 1) {
    throw new OutboxConfigError(
      'backoffMultiplier',
      `ожидалось число ≥ 1, получено ${outboxValueText(backoffMultiplier)}`,
    );
  }
  const insertBatchSize = integer(
    'insertBatchSize',
    value('insertBatchSize'),
    1,
    Math.floor(
      POSTGRES_LIMIT.maxBindParameters /
        (OUTBOX_INSERTED_COLUMNS.length + OUTBOX_OPTIONAL_INSERTED_COLUMNS.length),
    ),
  );

  const worstPassMs = Math.ceil(batchSize / dispatchConcurrency) * deliveryTimeoutMs;
  const reclaimMarginMs = integer('reclaimMarginMs', value('reclaimMarginMs'), 1, TIMER_MAX_DELAY_MS);
  const reclaimStuckAfterMs =
    options.reclaimStuckAfterMs === undefined
      ? worstPassMs + Math.max(deliveryTimeoutMs, reclaimMarginMs)
      : integer(
          'reclaimStuckAfterMs',
          options.reclaimStuckAfterMs,
          worstPassMs + reclaimMarginMs,
          2 * worstPassMs + reclaimMarginMs,
        );

  return {
    table: identifier('table', options.table),
    schema: options.schema === undefined ? null : identifier('schema', options.schema),
    batchSize,
    drainBudgetMs: integer('drainBudgetMs', value('drainBudgetMs'), 0, TIMER_MAX_DELAY_MS),
    dispatchConcurrency,
    maxAttempts: integer('maxAttempts', value('maxAttempts'), 1, POSTGRES_LIMIT.int4Max),
    deadAfterMs: integer('deadAfterMs', value('deadAfterMs'), 0),
    deliveryTimeoutMs,
    backoffBaseMs,
    backoffMaxMs,
    backoffMultiplier,
    backpressureDelayMs: integer('backpressureDelayMs', value('backpressureDelayMs')),
    worstPassMs,
    reclaimStuckAfterMs,
    publishedRetentionMs: integer('publishedRetentionMs', value('publishedRetentionMs')),
    pruneBatchSize: integer('pruneBatchSize', value('pruneBatchSize'), 1, POSTGRES_LIMIT.int4Max),
    pruneMaxBatchesPerRun: integer('pruneMaxBatchesPerRun', value('pruneMaxBatchesPerRun')),
    insertBatchSize,
    lastErrorMaxLength: integer('lastErrorMaxLength', value('lastErrorMaxLength')),
    // jsonb держит до 255 МБ; потолок выше — не потолок.
    maxPayloadBytes: integer('maxPayloadBytes', value('maxPayloadBytes'), 1, POSTGRES_LIMIT.maxJsonbBytes),
    reclaimMarginMs,
    notifyChannel:
      options.notifyChannel === undefined ? null : identifier('notifyChannel', options.notifyChannel),
    ordering: oneOf('ordering', options.ordering, Object.values(OUTBOX_ORDERING)),
    fairness: oneOf('fairness', options.fairness, Object.values(OUTBOX_FAIRNESS)),
    headers: options.headers ?? false,
    rejected: options.rejected ?? false,
    coalescing: coalescingOf(options.coalescing),
  };
};
