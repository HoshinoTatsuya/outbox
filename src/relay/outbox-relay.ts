import { OUTBOX_COALESCING_STAGE } from '../constants/outbox-coalescing-stage.constant';
import { OUTBOX_DELIVERY_RESULT } from '../constants/outbox-delivery-result.constant';
import { OUTBOX_FAIL_OUTCOME } from '../constants/outbox-fail-outcome.constant';
import { OUTBOX_MARK_OPERATION } from '../constants/outbox-mark-operation.constant';
import { OUTBOX_VERDICT } from '../constants/outbox-verdict.constant';
import { TIMER_MAX_DELAY_MS } from '../constants/timer-max-delay.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { OutboxDeliveryTimeoutError } from '../errors/outbox-delivery-timeout.error';
import { outboxErrorText } from '../errors/outbox-error-text';
import { OutboxRelayStoppingError } from '../errors/outbox-relay-stopping.error';
import { nonThrowingOutboxLogger } from '../ports/non-throwing-outbox-logger';
import { safeOutboxMetrics } from '../ports/safe-outbox-metrics';
import type { OutboxClassifier } from '../types/outbox-classifier.type';
import type { OutboxDelivery } from '../types/outbox-delivery.type';
import type { OutboxDrainReport } from '../types/outbox-drain-report.type';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMarkOperation } from '../types/outbox-mark-operation.type';
import type { OutboxMessage } from '../types/outbox-message.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';
import type { OutboxPassReport } from '../types/outbox-pass-report.type';
import type { OutboxVerdict } from '../types/outbox-verdict.type';
import { allSettledWithConcurrency } from './all-settled-with-concurrency';
import { consoleOutboxLogger } from './console-outbox-logger';
import { defaultOutboxClassifier } from './default-outbox-classifier';
import { groupForDispatch } from './group-for-dispatch';
import type { OutboxRelayDeps } from './outbox-relay-deps.type';
import { withinCeiling } from './within-ceiling';

/** Исход одного запроса доставки. */
interface Outcome {
  readonly verdict: OutboxVerdict;
  readonly reason: string;
  /** Прервано остановкой релея: вернуть в PENDING без попытки и без паузы типа. */
  readonly released?: boolean;
}

/** Состояние прохода: первый отказ backpressure по каждому типу. */
type Deferrals = Map<string, string>;

const EMPTY_REPORT: OutboxPassReport = {
  skipped: true,
  claimed: 0,
  deliveries: 0,
  published: 0,
  failed: 0,
  dead: 0,
  deferred: 0,
  rejected: 0,
  stale: 0,
  markErrors: 0,
  pausedTypes: [],
};

/**
 * At-least-once доставка: проход захватывает батч, доставляет его скользящим
 * окном через порт с потолком на каждый запрос и отмечает исходы — только в
 * своём захвате.
 *
 * Реплики. Релей идёт на каждой реплике, лидер не нужен: захват исключителен
 * сам (`FOR UPDATE SKIP LOCKED`), цена — лишний индексный запрос на реплику раз
 * в опрос. Доставка НЕ дедуплицирована: повтор возможен (отметка не прошла,
 * проход дольше окна перехвата, остановка посреди прохода), получатель обязан
 * быть идемпотентным.
 *
 * Отсрочка (`defer`): первый отказ backpressure в проходе останавливает
 * обращения к получателю ЭТОГО типа — остальные его события откладываются,
 * не отправляясь, — и тип не захватывается до конца паузы. Пауза по типу:
 * перегрузка одного получателя не держит доставку другим.
 *
 * Отказ самого прохода (база недоступна) процесс не роняет: события останутся
 * PENDING/DISPATCHING, их подхватит следующий проход или перехват.
 */
export class OutboxRelay {
  /** Потолок ожидания отметок после прерывания по дедлайну остановки, по умолчанию. */
  private static readonly _STOP_MARKS_TIMEOUT_MS = 5_000;

  private readonly _classify: OutboxClassifier;

  private readonly _logger: OutboxLogger;

  private readonly _clock: () => Date;

  /** Порт метрик без бросков (`safeOutboxMetrics`). */
  private readonly _metrics: OutboxMetrics | undefined;

  /** До какого момента тип не захватывается: его получатель отказал backpressure. */
  private readonly _pausedUntil = new Map<string, number>();

  private _running: Promise<OutboxPassReport> | null = null;

  /** Идущий проход «досуха» (single-flight тика). */
  private _draining: Promise<OutboxDrainReport> | null = null;

  /** Поколение запуска: `stop()` его меняет, и проход «досуха» не начинает следующий проход. */
  private _generation = 0;

  /** Пробуждение пришло во время серии: после неё — ещё одна (событие могло записаться после захвата). */
  private _wakePending = false;

  private _unsubscribe: (() => void) | null = null;

  /** Остановка по дедлайну: прерывает идущие доставки прохода. */
  private _stopping = new AbortController();

  private _timer: NodeJS.Timeout | null = null;

  public constructor(private readonly _deps: OutboxRelayDeps) {
    this._classify = _deps.classify ?? defaultOutboxClassifier;
    this._logger = nonThrowingOutboxLogger(_deps.logger ?? consoleOutboxLogger);
    this._clock = _deps.clock ?? (() => new Date());
    this._metrics = safeOutboxMetrics(_deps.metrics, this._logger);
  }

  /**
   * Опрос раз в `pollIntervalMs`; каждый тик — проход «досуха» (`drain`):
   * полная пачка — следующий захват сразу, в пределах `drainBudgetMs`. Таймер
   * не держит процесс (`unref`).
   */
  public start(pollIntervalMs: number): void {
    if (!Number.isInteger(pollIntervalMs) || pollIntervalMs < 1 || pollIntervalMs > TIMER_MAX_DELAY_MS) {
      throw new OutboxConfigError('pollIntervalMs', `ожидалось целое от 1 до ${TIMER_MAX_DELAY_MS}`);
    }
    if (this._timer !== null) {
      throw new Error('outbox: релей уже запущен');
    }
    if (this._stopping.signal.aborted) {
      this._stopping = new AbortController();
    }
    this._timer = setInterval(() => {
      void this.drain();
    }, pollIntervalMs);
    this._timer.unref();
    this._unsubscribe = this._deps.wakeup?.subscribe(() => this._wake()) ?? null;
  }

  /**
   * Останавливает опрос и ждёт идущий проход: на выключении он доигрывает
   * отметки. `deadlineMs` — потолок ожидания: худший проход длится до
   * `deliveryTimeoutMs` на окно доставок, а grace-период пода — десятки секунд.
   * По дедлайну идущие доставки прерываются, их события возвращаются в PENDING
   * без траты попытки (иначе SIGKILL оставил бы их DISPATCHING до окна
   * перехвата, и каждый деплой давал бы задержку и повторы), проход доигрывает
   * отметки — но не дольше `marksTimeoutMs` (5 с по умолчанию): база,
   * переставшая отвечать, иначе держала бы остановку без предела и пережила бы
   * grace-период. По этому потолку `stop` возвращается, события ещё
   * DISPATCHING вернёт перехват.
   */
  public async stop(
    options: { readonly deadlineMs?: number; readonly marksTimeoutMs?: number } = {},
  ): Promise<void> {
    if (this._timer !== null) {
      clearInterval(this._timer);
      this._timer = null;
    }
    this._unsubscribe?.();
    this._unsubscribe = null;
    this._wakePending = false;
    // Идущий проход «досуха» доигрывает текущий проход и следующего не начинает.
    this._generation += 1;
    const running = this._draining ?? this._running;
    if (running === null) {
      return;
    }
    const { deadlineMs } = options;
    if (deadlineMs === undefined) {
      await running;
      return;
    }
    if (!Number.isInteger(deadlineMs) || deadlineMs < 0 || deadlineMs > TIMER_MAX_DELAY_MS) {
      throw new OutboxConfigError('deadlineMs', `ожидалось целое от 0 до ${TIMER_MAX_DELAY_MS}`);
    }
    const marksTimeoutMs = options.marksTimeoutMs ?? OutboxRelay._STOP_MARKS_TIMEOUT_MS;
    if (!Number.isInteger(marksTimeoutMs) || marksTimeoutMs < 0 || marksTimeoutMs > TIMER_MAX_DELAY_MS) {
      throw new OutboxConfigError('marksTimeoutMs', `ожидалось целое от 0 до ${TIMER_MAX_DELAY_MS}`);
    }
    const timers: NodeJS.Timeout[] = [];
    const after = (ms: number): Promise<'expired'> =>
      new Promise((resolve) => {
        timers.push(setTimeout(() => resolve('expired'), ms));
      });
    try {
      const done = running.then(() => 'done' as const);
      if ((await Promise.race([done, after(deadlineMs)])) === 'done') {
        return;
      }
      this._stopping.abort(new OutboxRelayStoppingError(deadlineMs));
      if ((await Promise.race([done, after(marksTimeoutMs)])) === 'expired') {
        this._logger.warn(
          `[outbox] остановка: отметки прохода не завершились за ${marksTimeoutMs} мс после дедлайна — ` +
            'релей отпущен, события в DISPATCHING вернёт перехват',
        );
      }
    } finally {
      for (const timer of timers) {
        clearTimeout(timer);
      }
    }
  }

  /**
   * Проходы подряд, пока захват приносит ПОЛНУЮ пачку, — «досуха». Один захват
   * на тик ставил потолок `batchSize / pollIntervalMs` на реплику: 100
   * событий/с при batch 200 и тике 2 с, тогда как та же база отдаёт десятки
   * тысяч в секунду (замер в README, «Предел»). Неполная пачка — backlog
   * разобран, ждём тика. Бюджет `drainBudgetMs` ограничивает серию: тик не
   * держит релей бесконечно, остаток разберёт следующий; `0` — один проход на
   * тик. `stop()` прерывает серию между проходами. Single-flight: тик во время
   * идущей серии получает её итог.
   */
  public async drain(): Promise<OutboxDrainReport> {
    if (this._draining !== null) {
      return await this._draining;
    }
    this._draining = this._drain().finally(() => {
      this._draining = null;
      if (this._wakePending && this._timer !== null) {
        this._wakePending = false;
        void this.drain();
      }
    });
    return await this._draining;
  }

  /**
   * Пробуждение: серия сразу; во время серии или одиночного прохода — ещё одна
   * серия после них. Во время одиночного прохода серия сразу получила бы
   * «пропущено» (single-flight) и закончилась бы, а пробуждение — потерялось.
   */
  private _wake(): void {
    if (this._timer === null) {
      return;
    }
    if (this._draining !== null || this._running !== null) {
      this._wakePending = true;
      return;
    }
    void this.drain();
  }

  /**
   * Один проход. Single-flight: пока идёт предыдущий, новый не начинается —
   * иначе события задваивались бы в полёте.
   */
  public async runOnce(): Promise<OutboxPassReport> {
    if (this._running !== null) {
      return EMPTY_REPORT;
    }
    this._running = this._pass().finally(() => {
      this._running = null;
      // Пробуждение во время одиночного прохода (не серии): серия после него.
      if (this._wakePending && this._draining === null && this._timer !== null) {
        this._wakePending = false;
        void this.drain();
      }
    });
    return await this._running;
  }

  private async _drain(): Promise<OutboxDrainReport> {
    const generation = this._generation;
    const { batchSize, drainBudgetMs } = this._deps.store.config;
    const startedAt = this._clock().getTime();
    const total = {
      passes: 0,
      claimed: 0,
      deliveries: 0,
      published: 0,
      failed: 0,
      dead: 0,
      deferred: 0,
      rejected: 0,
      stale: 0,
      markErrors: 0,
      budgetExhausted: false,
    };
    for (;;) {
      const report = await this.runOnce();
      if (report.skipped) {
        break;
      }
      total.passes += 1;
      total.claimed += report.claimed;
      total.deliveries += report.deliveries;
      total.published += report.published;
      total.failed += report.failed;
      total.dead += report.dead;
      total.deferred += report.deferred;
      total.rejected += report.rejected;
      total.stale += report.stale;
      total.markErrors += report.markErrors;
      if (report.claimed < batchSize || generation !== this._generation) {
        break;
      }
      if (this._clock().getTime() - startedAt >= drainBudgetMs) {
        total.budgetExhausted = true;
        break;
      }
    }
    return total;
  }

  private async _pass(): Promise<OutboxPassReport> {
    const { store } = this._deps;
    const config = store.config;
    const report = { ...EMPTY_REPORT, skipped: false, pausedTypes: [] as string[] };

    try {
      const retired = await store.retireStuck(this._clock());
      if (retired.length > 0) {
        report.dead += retired.length;
        this._logger.warn(
          `[outbox] ${retired.length} событий ушли в DEAD без отметки доставки: попытки и срок исчерпаны ` +
            `перехватами (типы: ${[...new Set(retired)].join(', ')})`,
        );
      }
      const batch = await store.claimBatch(config.batchSize, this._clock(), this._pausedTypes());
      report.claimed = batch.length;
      if (batch.length === 0) {
        report.pausedTypes = this._pausedTypes();
        return report;
      }

      const deliveries = groupForDispatch(batch, config.coalescing);
      report.deliveries = deliveries.length;
      if (batch.length > deliveries.length) {
        this._metrics?.coalesced?.(OUTBOX_COALESCING_STAGE.dispatch, batch.length - deliveries.length);
      }

      const deferrals: Deferrals = new Map();
      const settled = await allSettledWithConcurrency(deliveries, config.dispatchConcurrency, (delivery) =>
        this._deliver(delivery, deferrals),
      );

      const published: OutboxMessage[] = [];
      const rejected: Array<{ message: OutboxMessage; reason: string }> = [];
      const deferred: Array<{ message: OutboxMessage; reason: string }> = [];
      const failed: Array<{ message: OutboxMessage; reason: string }> = [];
      const released: Array<{ message: OutboxMessage; reason: string }> = [];
      for (const [i, delivery] of deliveries.entries()) {
        const result = settled[i];
        // `_deliver` не бросает; отказ здесь — дефект самой библиотеки, и он
        // обязан стать повтором, а не доставкой.
        const outcome: Outcome =
          result?.status === 'fulfilled'
            ? result.value
            : { verdict: OUTBOX_VERDICT.retry, reason: outboxErrorText(result?.reason) };
        for (const message of delivery.messages) {
          if (outcome.released === true) {
            released.push({ message, reason: outcome.reason });
          } else {
            this._sort(message, outcome, { published, rejected, deferred, failed });
          }
        }
      }

      const resumeAt = this._clock().getTime() + config.backpressureDelayMs;
      for (const eventType of deferrals.keys()) {
        this._pausedUntil.set(eventType, resumeAt);
      }

      const now = this._clock();
      // Отметка успеха ПЕРВОЙ и каждая отметка изолирована: сбой одной (моргнула
      // база) не отменяет остальные. Несостоявшаяся отметка оставляет событие
      // DISPATCHING — его вернёт перехват.
      const marked = await this._isolated(report, OUTBOX_MARK_OPERATION.published, () =>
        store.markPublished(published, now),
      );
      report.published = marked ?? 0;
      this._stale(report, OUTBOX_MARK_OPERATION.published, marked === null ? 0 : published.length - marked);

      if (rejected.length > 0) {
        const done = await this._isolated(report, OUTBOX_MARK_OPERATION.rejected, () =>
          store.markRejected(rejected, now),
        );
        report.rejected = done ?? 0;
        this._stale(report, OUTBOX_MARK_OPERATION.rejected, done === null ? 0 : rejected.length - done);
        const [first] = rejected;
        if (first !== undefined) {
          this._logger.warn(
            `[outbox] получатель отказал окончательно: ${rejected.length} событий REJECTED; ` +
              `первое ${first.message.id} (${first.message.eventType}): ${first.reason}`,
          );
        }
      }

      // Отсроченные и прерванные остановкой — одной инструкцией. Прерванные —
      // в PENDING сразу (без паузы и без разброса) и без попытки: доставит
      // следующий процесс, а не перехват через окно.
      if (deferred.length + released.length > 0) {
        const done = await this._isolated(report, OUTBOX_MARK_OPERATION.deferred, () =>
          store.markDeferredMany(
            [...deferred, ...released.map((item) => ({ ...item, delayMs: 0, jitter: false }))],
            now,
          ),
        );
        if (done !== null) {
          report.deferred += done.slice(0, deferred.length).filter(Boolean).length;
          this._stale(report, OUTBOX_MARK_OPERATION.deferred, done.filter((marked) => !marked).length);
        }
      }
      if (released.length > 0) {
        this._logger.warn(
          `[outbox] остановка по дедлайну: ${released.length} событий возвращены в PENDING без траты попытки`,
        );
      }

      if (failed.length > 0) {
        const outcomes = await this._isolated(report, OUTBOX_MARK_OPERATION.failed, () =>
          store.markFailedMany(failed, now),
        );
        for (const [i, outcome] of (outcomes ?? []).entries()) {
          const item = failed[i];
          if (outcome === OUTBOX_FAIL_OUTCOME.retry) {
            report.failed += 1;
          } else if (outcome === OUTBOX_FAIL_OUTCOME.dead && item !== undefined) {
            report.dead += 1;
            this._logger.error(
              `[outbox] событие ${item.message.id} (${item.message.eventType}) ушло в DEAD после ` +
                `${item.message.attempts + 1} попыток: ${item.reason}`,
            );
          }
        }
        this._stale(
          report,
          OUTBOX_MARK_OPERATION.failed,
          (outcomes ?? []).filter((outcome) => outcome === OUTBOX_FAIL_OUTCOME.stale).length,
        );
      }

      if (report.deferred > 0) {
        this._logger.warn(
          `[outbox] получатель отказал backpressure: ${report.deferred}/${batch.length} отложены без траты ` +
            `попытки, пауза ${config.backpressureDelayMs} мс (${[...deferrals.keys()].join(', ')})`,
        );
      }
      if (failed.length > 0) {
        const [first] = failed;
        this._logger.warn(
          `[outbox] доставлено ${report.published}/${batch.length}; повтор с backoff — ${report.failed}, ` +
            `DEAD — ${report.dead}; первый отказ ${first?.message.id} (${first?.message.eventType}): ${first?.reason}`,
        );
      }
      if (report.stale > 0) {
        this._logger.warn(
          `[outbox] ${report.stale} отметок не нашли строку в своём захвате: её перехватили (проход дольше ` +
            `окна перехвата ${config.reclaimStuckAfterMs} мс?) или отметили раньше`,
        );
      }
    } catch (error) {
      this._logger.error(`[outbox] проход релея не удался: ${outboxErrorText(error)}`, error);
    }
    report.pausedTypes = this._pausedTypes();
    return report;
  }

  /** Доставка запроса → исход. Не бросает. */
  private async _deliver(delivery: OutboxDelivery, deferrals: Deferrals): Promise<Outcome> {
    const earlier = deferrals.get(delivery.eventType);
    if (earlier !== undefined) {
      return { verdict: OUTBOX_VERDICT.defer, reason: earlier };
    }
    try {
      await this._run(delivery);
      return { verdict: OUTBOX_VERDICT.satisfied, reason: '' };
    } catch (error) {
      const reason = outboxErrorText(error);
      if (error instanceof OutboxRelayStoppingError) {
        return { verdict: OUTBOX_VERDICT.defer, reason, released: true };
      }
      // Молчание получателя — не его приговор: потолок всегда повтор.
      if (error instanceof OutboxDeliveryTimeoutError) {
        return { verdict: OUTBOX_VERDICT.retry, reason };
      }
      let verdict: OutboxVerdict;
      try {
        verdict = this._classify(error, delivery);
      } catch (classifyError) {
        verdict = OUTBOX_VERDICT.retry;
        this._logger.error(
          `[outbox] классификатор отказа бросил: ${outboxErrorText(classifyError)}`,
          classifyError,
        );
      }
      if (verdict === OUTBOX_VERDICT.defer && !deferrals.has(delivery.eventType)) {
        deferrals.set(delivery.eventType, reason);
      }
      return { verdict, reason };
    }
  }

  /**
   * Доставка с потолком, обёрнутая `around`. Исход — исход САМОЙ доставки:
   * обёртка, проглотившая отказ, не превращает его в «доставлено», а не
   * вызвавшая доставку — отказ. Повторный вызов доставки отклоняется без
   * отправки: исход — первого вызова, а бросок обёртки — отказ, как всегда.
   */
  private async _run(delivery: OutboxDelivery): Promise<void> {
    const deliver = (): Promise<void> =>
      withinCeiling(
        this._deps.deliver,
        delivery,
        this._deps.store.config.deliveryTimeoutMs,
        this._stopping.signal,
      );
    const around = this._deps.around;
    if (around === undefined) {
      await deliver();
      return;
    }
    let ran = false;
    let failure: { error: unknown } | null = null;
    // Свой отказ второго вызова: обёртка, пробросившая именно его, не меняет
    // исход — он у первого вызова.
    const repeated = new Error(
      'outbox: обёртка around обязана вызвать доставку ровно один раз; повтор отклонён',
    );
    try {
      await around(delivery, async () => {
        // Второй вызов (повтор внутри обёртки) отправил бы получателю ту же
        // доставку ещё раз в том же проходе: отказ обёртке, исход — первого.
        if (ran) {
          this._logger.error(
            `[outbox] обёртка around вызвала доставку повторно (${delivery.eventType}) — второй вызов отклонён`,
          );
          throw repeated;
        }
        ran = true;
        try {
          await deliver();
        } catch (error) {
          failure = { error };
          throw error;
        }
      });
    } catch (error) {
      if (error !== repeated) {
        failure ??= { error };
      }
    }
    if (failure !== null) {
      throw (failure as { error: unknown }).error;
    }
    if (!ran) {
      throw new Error('outbox: обёртка around не вызвала доставку');
    }
  }

  private _sort(
    message: OutboxMessage,
    outcome: Outcome,
    into: {
      published: OutboxMessage[];
      rejected: Array<{ message: OutboxMessage; reason: string }>;
      deferred: Array<{ message: OutboxMessage; reason: string }>;
      failed: Array<{ message: OutboxMessage; reason: string }>;
    },
  ): void {
    const metrics = this._metrics;
    switch (outcome.verdict) {
      case OUTBOX_VERDICT.satisfied:
        into.published.push(message);
        metrics?.delivered(message.eventType, OUTBOX_DELIVERY_RESULT.published);
        return;
      case OUTBOX_VERDICT.defer:
        into.deferred.push({ message, reason: outcome.reason });
        metrics?.delivered(message.eventType, OUTBOX_DELIVERY_RESULT.deferred);
        return;
      case OUTBOX_VERDICT.reject:
        // Без опции статуса REJECTED нет: окончательный отказ — обычный повтор,
        // событие дойдёт до DEAD и разбора, а не потеряется.
        if (this._deps.store.config.rejected) {
          into.rejected.push({ message, reason: outcome.reason });
          metrics?.delivered(message.eventType, OUTBOX_DELIVERY_RESULT.rejected);
          return;
        }
        break;
      default:
        break;
    }
    into.failed.push({ message, reason: outcome.reason });
    metrics?.delivered(message.eventType, OUTBOX_DELIVERY_RESULT.failed);
  }

  /** Отметка с изоляцией отказа: `null` — отметка упала (событие вернёт перехват). */
  private async _isolated<T>(
    report: { markErrors: number },
    operation: OutboxMarkOperation,
    mark: () => Promise<T>,
  ): Promise<T | null> {
    try {
      return await mark();
    } catch (error) {
      report.markErrors += 1;
      this._logger.error(
        `[outbox] отметка ${operation} не удалась (событие вернёт перехват): ${outboxErrorText(error)}`,
        error,
      );
      return null;
    }
  }

  private _stale(report: { stale: number }, operation: OutboxMarkOperation, count: number): void {
    if (count > 0) {
      report.stale += count;
      this._metrics?.staleMarks?.(operation, count);
    }
  }

  /** Типы, чья пауза ещё не кончилась; истёкшие паузы удаляются (карта не растёт). */
  private _pausedTypes(): string[] {
    const now = this._clock().getTime();
    const paused: string[] = [];
    for (const [eventType, until] of this._pausedUntil) {
      if (now < until) {
        paused.push(eventType);
      } else {
        this._pausedUntil.delete(eventType);
      }
    }
    return paused;
  }
}
