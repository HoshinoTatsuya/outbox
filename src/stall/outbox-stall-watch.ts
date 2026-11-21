import { OUTBOX_STALL_NOTICE } from '../constants/outbox-stall-notice.constant';
import { TIMER_MAX_DELAY_MS } from '../constants/timer-max-delay.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxErrorText } from '../errors/outbox-error-text';
import { outboxValueText } from '../errors/outbox-value-text';
import { consoleOutboxLogger } from '../relay/console-outbox-logger';
import type { OutboxBacklogStats } from '../types/outbox-backlog-stats.type';
import type { OutboxHorizon } from '../types/outbox-horizon.type';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxStallGroup } from '../types/outbox-stall-group.type';
import type { OutboxStallNotice } from '../types/outbox-stall-notice.type';

/** Настройки наблюдения за застоем. */
export interface OutboxStallWatchOptions {
  /** Группы типов со своим порогом; пустой набор групп — отказ. */
  readonly groups: Readonly<Record<string, OutboxStallGroup>>;
  /** Напоминание о том же эпизоде и о росте DEAD — не чаще. */
  readonly repeatMs: number;
  /** Сколько ждать канал уведомлений: отправка без потолка держала бы сбор метрик. */
  readonly sendTimeoutMs: number;
  /** Отправка уведомления; текст и канал — у вызывающего. */
  readonly notify: (notice: OutboxStallNotice) => Promise<unknown>;
  readonly logger?: OutboxLogger;
  /**
   * Наблюдение горизонта очистки (`OutboxStore.horizon`, на каждом сборе
   * backlog'а): держатель горизонта старше `maxXminAgeMs` (или
   * `maxXminAgeXids` транзакций — для чужих ролей время не видно) —
   * `horizon-held`; проход головы индекса захвата дороже
   * `maxClaimHeadBuffers` — `claim-head-bloated`. Один сигнал на эпизод, как у
   * групп. Хотя бы один порог обязателен.
   */
  readonly horizon?: {
    readonly maxXminAgeMs?: number;
    readonly maxXminAgeXids?: number;
    readonly maxClaimHeadBuffers?: number;
  };
}

const positive = (field: string, value: number): void => {
  if (!Number.isInteger(value) || value < 1 || value > TIMER_MAX_DELAY_MS) {
    throw new OutboxConfigError(field, `ожидалось целое от 1 до ${TIMER_MAX_DELAY_MS}`);
  }
};

/**
 * Уведомления о застрявшей доставке — для инсталляций, где людям сообщает сам
 * сервис, а не правила Prometheus. Сигнал — один на эпизод, а не на каждую
 * неудачу:
 *
 *  - старейшее PENDING группы ждёт дольше её `lagMs` — `stalled` (напоминание
 *    не чаще `repeatMs`), разошлось — `recovered`. Группы — по типам: у типов
 *    с разными получателями разная норма (очередь, которая штатно пуста, и
 *    очередь, где отсрочка — норма), и общий порог либо будил бы зря, либо
 *    молчал;
 *  - число DEAD выросло — `dead-letters`. Отсчёт — с первого наблюдения
 *    процесса: старые DEAD после рестарта не пересылаются (их никто не удаляет
 *    сам, и каждый деплой повторял бы одно и то же).
 *
 * Состояние — в памяти процесса: при нескольких репликах уведомит каждая.
 * Отказ и молчание канала наблюдение не роняют — запись в журнал.
 *
 * Эпизод отмечается только после ОТВЕТА канала: не дошедшая отправка
 * (отказ или молчание дольше `sendTimeoutMs`) повторяется на следующем
 * наблюдении, а не через `repeatMs`, и прирост DEAD при этом не теряется.
 * Молчание считается «не отправлено»: уведомление, дошедшее после потолка,
 * даст дубль — он дешевле пропуска.
 */
export class OutboxStallWatch {
  private readonly _logger: OutboxLogger;

  /** Когда писали о застое группы; нет записи — эпизода нет. */
  private readonly _notifiedAt = new Map<string, number>();

  private _deadReported: number | null = null;

  private _deadNotifiedAt: number | null = null;

  /** Эпизоды горизонта: когда писали; нет записи — эпизода нет. */
  private readonly _horizonNotifiedAt = new Map<'horizon' | 'claim-head', number>();

  public constructor(private readonly _options: OutboxStallWatchOptions) {
    const names = Object.keys(_options.groups);
    if (names.length === 0) {
      throw new OutboxConfigError('groups', 'пустой набор групп');
    }
    for (const name of names) {
      const group = _options.groups[name];
      if (group === undefined || group.eventTypes.length === 0) {
        throw new OutboxConfigError(`groups[${name}].eventTypes`, 'пустой список типов');
      }
      positive(`groups[${name}].lagMs`, group.lagMs);
    }
    positive('repeatMs', _options.repeatMs);
    positive('sendTimeoutMs', _options.sendTimeoutMs);
    const horizon = _options.horizon;
    if (horizon !== undefined) {
      const limits = Object.entries(horizon).filter(([, value]) => value !== undefined);
      if (limits.length === 0) {
        throw new OutboxConfigError(
          'horizon',
          'ни одного порога: задайте maxXminAgeMs, maxXminAgeXids или maxClaimHeadBuffers',
        );
      }
      for (const [field, value] of limits) {
        positive(`horizon.${field}`, value as number);
      }
    }
    this._logger = _options.logger ?? consoleOutboxLogger;
  }

  /** Типы групп — аргумент `OutboxStore.backlogStats`. */
  public watchedGroups(): Record<string, readonly string[]> {
    return Object.fromEntries(
      Object.entries(this._options.groups).map(([name, group]) => [name, [...group.eventTypes]]),
    );
  }

  /** Нужен ли этому наблюдению горизонт (`OutboxMaintenance` тогда его снимает). */
  public wantsHorizon(): boolean {
    return this._options.horizon !== undefined;
  }

  /** Горизонт очистки: эпизод «держится» и эпизод «голова индекса дорогая». */
  public async observeHorizon(horizon: OutboxHorizon, now: number): Promise<void> {
    const limits = this._options.horizon;
    if (limits === undefined) {
      return;
    }
    const held =
      (limits.maxXminAgeMs !== undefined &&
        horizon.xminAgeMs !== null &&
        horizon.xminAgeMs >= limits.maxXminAgeMs) ||
      (limits.maxXminAgeXids !== undefined &&
        horizon.xminAgeXids !== null &&
        horizon.xminAgeXids >= limits.maxXminAgeXids);
    await this._episode(
      'horizon',
      held,
      now,
      (repeat) => ({
        kind: OUTBOX_STALL_NOTICE.horizonHeld,
        xminAgeMs: horizon.xminAgeMs,
        xminAgeXids: horizon.xminAgeXids,
        holder: horizon.holder,
        repeat,
      }),
      { kind: OUTBOX_STALL_NOTICE.horizonReleased },
    );
    if (limits.maxClaimHeadBuffers !== undefined) {
      await this._episode(
        'claim-head',
        horizon.claimHeadBuffers >= limits.maxClaimHeadBuffers,
        now,
        (repeat) => ({
          kind: OUTBOX_STALL_NOTICE.claimHeadBloated,
          buffers: horizon.claimHeadBuffers,
          repeat,
        }),
        { kind: OUTBOX_STALL_NOTICE.claimHeadRecovered, buffers: horizon.claimHeadBuffers },
      );
    }
  }

  /** Итог опроса backlog'а: эпизоды групп и рост DEAD. `now` — миллисекунды эпохи. */
  public async observe(stats: OutboxBacklogStats, now: number): Promise<void> {
    // Негодное now (часы вернули Invalid Date) делало бы отставание NaN, и
    // каждый эпизод снимался бы ложным recovered.
    if (!Number.isFinite(now)) {
      throw new RangeError(
        `outbox.stallWatch.observe: now — миллисекунды эпохи, получено ${outboxValueText(now)}`,
      );
    }
    for (const [name, group] of Object.entries(this._options.groups)) {
      await this._observeGroup(name, group, stats, now);
    }
    await this._observeDead(stats.dead, now);
  }

  private async _observeGroup(
    name: string,
    group: OutboxStallGroup,
    stats: OutboxBacklogStats,
    now: number,
  ): Promise<void> {
    const oldest = stats.oldestPendingAtByGroup[name] ?? null;
    const lagMs = oldest === null ? 0 : now - oldest.getTime();
    const notifiedAt = this._notifiedAt.get(name);
    const groupPending = stats.pendingByGroup?.[name] ?? null;
    // Время ожидания не определилось (`±infinity` в колонке — Invalid Date):
    // «не смогли определить» — застой, а не «разошлось»; иначе эпизод снимался
    // бы ложным recovered.
    const unknown = Number.isNaN(lagMs);
    if (unknown) {
      this._logger.warn(
        `[outbox] группа ${name}: время ожидания старейшего PENDING не определилось (${outboxValueText(oldest)}) — ` +
          'считаю застоем; ищите ±infinity в next_attempt_at / created_at',
      );
    }

    if (!unknown && !(lagMs >= group.lagMs)) {
      if (
        notifiedAt !== undefined &&
        (await this._send({
          kind: OUTBOX_STALL_NOTICE.recovered,
          group: name,
          pending: stats.pending,
          groupPending,
        }))
      ) {
        this._notifiedAt.delete(name);
      }
      return;
    }
    if (notifiedAt !== undefined && now - notifiedAt < this._options.repeatMs) {
      return;
    }
    const delivered = await this._send({
      kind: OUTBOX_STALL_NOTICE.stalled,
      group: name,
      lagMs,
      repeat: notifiedAt !== undefined,
      pending: stats.pending,
      groupPending,
    });
    if (delivered) {
      this._notifiedAt.set(name, now);
    }
  }

  /** Эпизод с одним сигналом: начало, напоминание не чаще `repeatMs`, окончание. */
  private async _episode(
    key: 'horizon' | 'claim-head',
    active: boolean,
    now: number,
    started: (repeat: boolean) => OutboxStallNotice,
    ended: OutboxStallNotice,
  ): Promise<void> {
    const notifiedAt = this._horizonNotifiedAt.get(key);
    if (!active) {
      if (notifiedAt !== undefined && (await this._send(ended))) {
        this._horizonNotifiedAt.delete(key);
      }
      return;
    }
    if (notifiedAt !== undefined && now - notifiedAt < this._options.repeatMs) {
      return;
    }
    if (await this._send(started(notifiedAt !== undefined))) {
      this._horizonNotifiedAt.set(key, now);
    }
  }

  private async _observeDead(dead: number, now: number): Promise<void> {
    if (this._deadReported === null || dead < this._deadReported) {
      this._deadReported = dead;
      return;
    }
    if (dead === this._deadReported) {
      return;
    }
    if (this._deadNotifiedAt !== null && now - this._deadNotifiedAt < this._options.repeatMs) {
      return;
    }
    // Точка отсчёта двигается только после ответа канала: иначе прирост
    // не дошедшего уведомления терялся бы навсегда.
    const added = dead - this._deadReported;
    if (await this._send({ kind: OUTBOX_STALL_NOTICE.deadLetters, added, total: dead })) {
      this._deadReported = dead;
      this._deadNotifiedAt = now;
    }
  }

  /** Дошло ли: канал ответил успехом в пределах `sendTimeoutMs`. */
  private async _send(notice: OutboxStallNotice): Promise<boolean> {
    let timer: NodeJS.Timeout | undefined;
    let expired = false;
    const sending = Promise.resolve().then(() => this._options.notify(notice));
    // Отказ, пришедший ПОСЛЕ потолка, гонка уже не видит: без своего
    // обработчика он не попал бы в журнал (и стал бы необработанным отказом).
    sending.catch((error: unknown) => {
      if (expired) {
        this._logger.warn(
          `[outbox] уведомление ${notice.kind} отказало после потолка ${this._options.sendTimeoutMs} мс: ` +
            outboxErrorText(error),
        );
      }
    });
    try {
      // Исход гонки — «канал ответил», а не ошибка: ждать канал без предела нельзя.
      const answered = await Promise.race([
        sending.then(() => true),
        new Promise<boolean>((resolve) => {
          timer = setTimeout(() => resolve(false), this._options.sendTimeoutMs);
          timer.unref();
        }),
      ]);
      if (!answered) {
        expired = true;
        this._logger.warn(
          `[outbox] канал уведомлений не ответил за ${this._options.sendTimeoutMs} мс (${notice.kind})`,
        );
      }
      return answered;
    } catch (error) {
      this._logger.warn(`[outbox] уведомление ${notice.kind} не отправлено: ${outboxErrorText(error)}`);
      return false;
    } finally {
      clearTimeout(timer);
    }
  }
}
