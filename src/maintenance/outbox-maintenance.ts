import { OUTBOX_BACKLOG_STATUS } from '../constants/outbox-backlog-status.constant';
import { TIMER_MAX_DELAY_MS } from '../constants/timer-max-delay.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxErrorText } from '../errors/outbox-error-text';
import { outboxValueText } from '../errors/outbox-value-text';
import { nonThrowingOutboxLogger } from '../ports/non-throwing-outbox-logger';
import { safeOutboxMetrics } from '../ports/safe-outbox-metrics';
import { consoleOutboxLogger } from '../relay/console-outbox-logger';
import type { OutboxStallWatch } from '../stall/outbox-stall-watch';
import type { OutboxStore } from '../store/outbox-store';
import type { OutboxBacklogStats } from '../types/outbox-backlog-stats.type';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';

/** Миллисекунд в секунде: метрики — в секундах. */
const MS_PER_SECOND = 1_000;

/** Зависимости обслуживания. */
export interface OutboxMaintenanceDeps {
  readonly store: OutboxStore;
  readonly metrics?: OutboxMetrics;
  /** Уведомления о застое; его группы получают свой «ждёт с» в метрике. */
  readonly stallWatch?: OutboxStallWatch;
  readonly logger?: OutboxLogger;
  readonly clock?: () => Date;
  /**
   * `ANALYZE` таблицы после всплеска backlog'а: PENDING ≥ `minPending` и в
   * `factor` раз больше, чем при прошлом ANALYZE этого процесса (отсчёт
   * сбрасывается спадом ниже `minPending / factor`). Устаревшая
   * статистика ведёт захват через всю неготовую голову индекса порядка.
   * По умолчанию `{ minPending: 10_000, factor: 10 }`; `false` — выключено.
   * Отказ (нет прав владельца таблицы) — одна запись в журнал, дальше выключено.
   */
  readonly analyzeOnSurge?: { readonly minPending: number; readonly factor: number } | false;
}

/** Периоды таймеров обслуживания. */
export interface OutboxMaintenanceIntervals {
  /** Опрос backlog'а в метрики (как период скрейпа). */
  readonly backlogIntervalMs: number;
  /** Прунинг доставленных старше ретеншна. */
  readonly pruneIntervalMs: number;
}

const interval = (field: string, value: number): number => {
  if (!Number.isInteger(value) || value < 1 || value > TIMER_MAX_DELAY_MS) {
    throw new OutboxConfigError(field, `ожидалось целое от 1 до ${TIMER_MAX_DELAY_MS}`);
  }
  return value;
};

/**
 * Обслуживание outbox отдельно от релея — backlog и прунинг нужны, даже когда
 * доставлять нечего. Идёт на каждой реплике: прунинг ограничен и идемпотентен,
 * у gauge каждой реплики свой ряд.
 */
export class OutboxMaintenance {
  private readonly _logger: OutboxLogger;

  private readonly _clock: () => Date;

  private _timers: NodeJS.Timeout[] = [];

  private _pruning: Promise<number> | null = null;

  private _collecting: Promise<OutboxBacklogStats | null> | null = null;

  /** Порт метрик без бросков: сбор зовётся из таймера, бросок уронил бы процесс. */
  private readonly _metrics: OutboxMetrics | undefined;

  /** PENDING при последнем ANALYZE; `null` — после спада или ещё не было. */
  private _analyzedAtPending: number | null = null;

  /** ANALYZE отказал (права): больше не пробуем, журнал не засоряем. */
  private _analyzeDisabled = false;

  /** Снятие горизонта отказало: одна запись в журнал. */
  private _horizonFailed = false;

  public constructor(private readonly _deps: OutboxMaintenanceDeps) {
    this._logger = nonThrowingOutboxLogger(_deps.logger ?? consoleOutboxLogger);
    this._clock = _deps.clock ?? (() => new Date());
    this._metrics = safeOutboxMetrics(_deps.metrics, this._logger);
    const surge = _deps.analyzeOnSurge;
    if (surge !== undefined && surge !== false) {
      interval('analyzeOnSurge.minPending', surge.minPending);
      if (!Number.isFinite(surge.factor) || surge.factor <= 1) {
        throw new OutboxConfigError(
          'analyzeOnSurge.factor',
          `ожидалось число > 1, получено ${outboxValueText(surge.factor)}`,
        );
      }
    }
  }

  public start(intervals: OutboxMaintenanceIntervals): void {
    const backlogMs = interval('backlogIntervalMs', intervals.backlogIntervalMs);
    const pruneMs = interval('pruneIntervalMs', intervals.pruneIntervalMs);
    if (this._timers.length > 0) {
      throw new Error('outbox: обслуживание уже запущено');
    }
    // Свежесть — с момента старта: сбор, не прошедший ни разу после выкатки, —
    // тот же отказ, что сбор, переставший проходить.
    this._metrics?.collected(this._clock().getTime() / MS_PER_SECOND);
    this._timers = [
      setInterval(() => {
        void this.collect();
      }, backlogMs),
      setInterval(() => {
        void this.prune();
      }, pruneMs),
    ];
    for (const timer of this._timers) {
      timer.unref();
    }
  }

  /**
   * Снять таймеры и дождаться идущих сбора и прунинга. `deadlineMs` — потолок
   * ожидания (как у `OutboxRelay.stop`): зависший запрос (база не отвечает) иначе
   * держал бы остановку процесса без предела. По дедлайну — предупреждение и
   * возврат; идущий запрос доигрывает сам.
   */
  public async stop(options: { readonly deadlineMs?: number } = {}): Promise<void> {
    const { deadlineMs } = options;
    if (
      deadlineMs !== undefined &&
      (!Number.isInteger(deadlineMs) || deadlineMs < 0 || deadlineMs > TIMER_MAX_DELAY_MS)
    ) {
      throw new OutboxConfigError('deadlineMs', `ожидалось целое от 0 до ${TIMER_MAX_DELAY_MS}`);
    }
    for (const timer of this._timers) {
      clearInterval(timer);
    }
    this._timers = [];
    const running = Promise.all([this._pruning, this._collecting]);
    if (deadlineMs === undefined) {
      await running;
      return;
    }
    let timer: NodeJS.Timeout | undefined;
    try {
      const outcome = await Promise.race([
        running.then(() => 'done' as const),
        new Promise<'expired'>((resolve) => {
          timer = setTimeout(() => resolve('expired'), deadlineMs);
        }),
      ]);
      if (outcome === 'expired') {
        this._logger.warn(
          `[outbox] остановка обслуживания: идущие сбор или прунинг не завершились за ${deadlineMs} мс — ` +
            'обслуживание отпущено, запрос доиграет сам',
        );
      }
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Снимок backlog'а → метрики и наблюдение за застоем. Отказ — запись в
   * журнал и `null`; отметка `collected` тогда НЕ ставится, и правило свежести
   * видит, что сбор встал.
   */
  public async collect(): Promise<OutboxBacklogStats | null> {
    // Single-flight: на большом backlog'е count(*) длится дольше периода, и
    // сборы иначе наслаивались бы, выедая пул соединений вместе с релеем.
    if (this._collecting !== null) {
      return await this._collecting;
    }
    this._collecting = this._collect().finally(() => {
      this._collecting = null;
    });
    return await this._collecting;
  }

  private async _collect(): Promise<OutboxBacklogStats | null> {
    const { store, stallWatch } = this._deps;
    const metrics = this._metrics;
    let stats: OutboxBacklogStats;
    try {
      stats = await store.backlogStats(stallWatch?.watchedGroups() ?? {});
    } catch (error) {
      this._logger.error(`[outbox] сбор backlog'а не удался: ${outboxErrorText(error)}`, error);
      return null;
    }
    const now = this._clock().getTime();
    // Нет PENDING — 0; время, которое не определилось (Invalid Date из
    // ±infinity в колонке), — +Inf: «не смогли определить» обязано сработать
    // правилом «старше порога», а не выглядеть свежей очередью.
    const ageSeconds = (at: Date | null): number => {
      if (at === null) {
        return 0;
      }
      const age = (now - at.getTime()) / MS_PER_SECOND;
      return Number.isNaN(age) ? Number.POSITIVE_INFINITY : Math.max(0, age);
    };

    metrics?.backlog(OUTBOX_BACKLOG_STATUS.pending, stats.pending);
    metrics?.backlog(OUTBOX_BACKLOG_STATUS.dead, stats.dead);
    metrics?.oldestPendingAge(ageSeconds(stats.oldestPendingAt));
    for (const [group, at] of Object.entries(stats.oldestPendingAtByGroup)) {
      metrics?.oldestPendingAge(ageSeconds(at), group);
    }
    metrics?.backlog(OUTBOX_BACKLOG_STATUS.dispatching, stats.dispatching);
    metrics?.collected(now / MS_PER_SECOND);
    try {
      await stallWatch?.observe(stats, now);
    } catch (error) {
      // Сбор вызывается из таймера: отклонение здесь уронило бы процесс.
      this._logger.error(`[outbox] наблюдение за застоем не удалось: ${outboxErrorText(error)}`, error);
    }
    await this._observeHorizon(now);
    await this._analyzeOnSurge(stats.pending);
    return stats;
  }

  /** Горизонт очистки — в метрику и наблюдение, если кому-то нужен. Отказ — одна запись в журнал. */
  private async _observeHorizon(now: number): Promise<void> {
    const { store, stallWatch } = this._deps;
    if (this._metrics?.horizon === undefined && stallWatch?.wantsHorizon() !== true) {
      return;
    }
    try {
      const horizon = await store.horizon();
      this._horizonFailed = false;
      this._metrics?.horizon?.(horizon);
      await stallWatch?.observeHorizon(horizon, now);
    } catch (error) {
      if (!this._horizonFailed) {
        this._horizonFailed = true;
        this._logger.warn(`[outbox] снять горизонт очистки не удалось: ${outboxErrorText(error)}`);
      }
    }
  }

  /** ANALYZE после всплеска backlog'а (`analyzeOnSurge`). */
  private async _analyzeOnSurge(pending: number): Promise<void> {
    const surge = this._deps.analyzeOnSurge ?? { minPending: 10_000, factor: 10 };
    if (surge === false || this._analyzeDisabled) {
      return;
    }
    if (pending < surge.minPending) {
      // Гистерезис: отсчёт сбрасывает только СПАД (ниже minPending / factor), а
      // не колебание вокруг порога — иначе каждый переход порога давал ANALYZE.
      if (pending < surge.minPending / surge.factor) {
        this._analyzedAtPending = null;
      }
      return;
    }
    if (this._analyzedAtPending !== null && pending < surge.factor * this._analyzedAtPending) {
      return;
    }
    try {
      await this._deps.store.analyze();
      this._analyzedAtPending = pending;
      this._logger.log(`[outbox] ANALYZE после всплеска backlog'а: PENDING ${pending}`);
    } catch (error) {
      this._analyzeDisabled = true;
      this._logger.warn(
        `[outbox] ANALYZE после всплеска не удался и больше не пробуется: ${outboxErrorText(error)} — ` +
          'нужны права владельца таблицы (или MAINTAIN), иначе статистику обновляет только автовакуум',
      );
    }
  }

  /**
   * Прунинг PUBLISHED и REJECTED старше ретеншна: ограниченными DELETE, не
   * больше `pruneMaxBatchesPerRun` за запуск. Single-flight: запуск, пришедший
   * во время прежнего, получает его итог. Отказ — запись в журнал, итог —
   * сколько успели удалить.
   *
   * Упор в потолок запуска, после которого старше ретеншна ещё что-то есть, —
   * предупреждение и `metrics.pruned(n, true)`: потолок × частота запусков —
   * предел темпа событий (100 тыс. за 6 ч ≈ 4.6 события/с), выше него таблица
   * растёт бесконечно, а журнал раньше писал бодрое «удалено 100000».
   */
  public async prune(): Promise<number> {
    if (this._pruning !== null) {
      return await this._pruning;
    }
    this._pruning = this._prune().finally(() => {
      this._pruning = null;
    });
    return await this._pruning;
  }

  private async _prune(): Promise<number> {
    const { store } = this._deps;
    const cutoff = new Date(this._clock().getTime() - store.config.publishedRetentionMs);
    const { pruneBatchSize, pruneMaxBatchesPerRun } = store.config;
    let total = 0;
    let full = 0;
    let capped = false;
    try {
      for (let i = 0; i < pruneMaxBatchesPerRun; i += 1) {
        const deleted = await store.prune(cutoff);
        total += deleted;
        if (deleted < pruneBatchSize) {
          break;
        }
        full += 1;
      }
      capped = full === pruneMaxBatchesPerRun && (await store.hasPrunable(cutoff));
    } catch (error) {
      this._logger.error(`[outbox] прунинг не удался (удалено ${total}): ${outboxErrorText(error)}`, error);
    }
    if (capped) {
      this._logger.warn(
        `[outbox] прунинг упёрся в потолок запуска: удалено ${total} (pruneBatchSize ${pruneBatchSize} × ` +
          `pruneMaxBatchesPerRun ${pruneMaxBatchesPerRun}), доставленных старше ретеншна ещё больше — ` +
          'таблица растёт; поднять потолок или запускать прунинг чаще',
      );
    } else if (total > 0) {
      this._logger.log(`[outbox] удалено доставленных событий: ${total}`);
    }
    this._metrics?.pruned?.(total, capped);
    return total;
  }
}
