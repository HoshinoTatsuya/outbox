import { identifier } from '../config/config-identifier';
import { TIMER_MAX_DELAY_MS } from '../constants/timer-max-delay.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxErrorText } from '../errors/outbox-error-text';
import { nonThrowingOutboxLogger } from '../ports/non-throwing-outbox-logger';
import { consoleOutboxLogger } from '../relay/console-outbox-logger';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxWakeupSource } from '../types/outbox-wakeup-source.type';
import type { OutboxListenClient } from './outbox-listen-client.type';
import type { OutboxWakeupOptions } from './outbox-wakeup-options.type';

/**
 * Пробуждение релея по `LISTEN`: `enqueue` с опцией `notifyChannel` шлёт
 * `pg_notify` в транзакции вызывающего, уведомление уходит при COMMIT, и
 * релей начинает проход сразу, а не через `pollIntervalMs`. Опрос остаётся
 * страховкой: уведомления не переживают разрыв соединения.
 *
 * Соединение — своё, выделенное (`connect`), открывается при первой подписке
 * и закрывается с последней отпиской. Разрыв (рестарт базы, failover,
 * `pg_terminate_backend`) — переподключение через `reconnectDelayMs` и одно
 * пробуждение после него: всё, записанное, пока подписки не было, иначе
 * ждало бы тика опроса. Обработчик `'error'` ставится сразу: без него разрыв
 * простаивающего соединения уронил бы процесс.
 */
export class OutboxWakeup implements OutboxWakeupSource {
  private readonly _listeners = new Set<() => void>();

  private readonly _logger: OutboxLogger;

  private readonly _channel: string;

  private readonly _reconnectDelayMs: number;

  private readonly _connectTimeoutMs: number;

  private _client: OutboxListenClient | null = null;

  private _reconnect: NodeJS.Timeout | null = null;

  /** Поколение подписки: закрытие делает устаревшими идущее подключение и таймер. */
  private _generation = 0;

  /**
   * Подключение открыто или открывается (с первой подписки до `close`). Не
   * число подписчиков: после `close` при живых подписчиках новая подписка
   * обязана открыть соединение снова, а не молча остаться без пробуждений.
   */
  private _active = false;

  public constructor(private readonly _options: OutboxWakeupOptions) {
    this._channel = identifier('channel', _options.channel);
    this._reconnectDelayMs = _options.reconnectDelayMs ?? 1_000;
    if (
      !Number.isInteger(this._reconnectDelayMs) ||
      this._reconnectDelayMs < 1 ||
      this._reconnectDelayMs > TIMER_MAX_DELAY_MS
    ) {
      throw new OutboxConfigError('reconnectDelayMs', `ожидалось целое от 1 до ${TIMER_MAX_DELAY_MS}`);
    }
    this._connectTimeoutMs = _options.connectTimeoutMs ?? 10_000;
    if (
      !Number.isInteger(this._connectTimeoutMs) ||
      this._connectTimeoutMs < 1 ||
      this._connectTimeoutMs > TIMER_MAX_DELAY_MS
    ) {
      throw new OutboxConfigError('connectTimeoutMs', `ожидалось целое от 1 до ${TIMER_MAX_DELAY_MS}`);
    }
    this._logger = nonThrowingOutboxLogger(_options.logger ?? consoleOutboxLogger);
  }

  /** Исход `work` или `null`, если он не пришёл за `connectTimeoutMs`. */
  private async _withinCeiling<T>(work: Promise<T>): Promise<{ value: T } | null> {
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        work.then((value) => ({ value })),
        new Promise<null>((resolve) => {
          timer = setTimeout(() => resolve(null), this._connectTimeoutMs);
          timer.unref();
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  }

  public subscribe(onWake: () => void): () => void {
    const listener = (): void => onWake();
    this._listeners.add(listener);
    if (!this._active) {
      this._active = true;
      void this._open(this._generation);
    }
    return () => {
      if (this._listeners.delete(listener) && this._listeners.size === 0) {
        void this.close();
      }
    };
  }

  /**
   * Закрыть соединение и снять переподключение. Подписчики остаются без
   * пробуждений до следующей подписки: она открывает соединение снова.
   */
  public async close(): Promise<void> {
    this._generation += 1;
    this._active = false;
    if (this._reconnect !== null) {
      clearTimeout(this._reconnect);
      this._reconnect = null;
    }
    const client = this._client;
    this._client = null;
    await client?.end().catch(() => undefined);
  }

  /** Соединено ли сейчас (для проверок и метрик). */
  public get listening(): boolean {
    return this._client !== null;
  }

  private _emit(): void {
    for (const listener of this._listeners) {
      try {
        listener();
      } catch (error) {
        this._logger.error(`[outbox] подписчик пробуждения бросил: ${outboxErrorText(error)}`, error);
      }
    }
  }

  private async _open(generation: number): Promise<void> {
    let client: OutboxListenClient;
    const connecting = Promise.resolve().then(() => this._options.connect());
    try {
      const connected = await this._withinCeiling(connecting);
      if (connected === null) {
        // Позднее соединение уже никому не нужно: закрыть, когда придёт.
        connecting.then(
          (late) => late.end().catch(() => undefined),
          () => undefined,
        );
        this._logger.warn(
          `[outbox] LISTEN ${this._channel}: подключение не ответило за ${this._connectTimeoutMs} мс, переподключение`,
        );
        this._schedule(generation);
        return;
      }
      client = connected.value;
    } catch (error) {
      this._logger.warn(
        `[outbox] LISTEN ${this._channel}: подключение не удалось: ${outboxErrorText(error)}`,
      );
      this._schedule(generation);
      return;
    }
    if (generation !== this._generation) {
      await client.end().catch(() => undefined);
      return;
    }
    let lost = false;
    const onLost = (reason: string): void => {
      if (lost) {
        return;
      }
      lost = true;
      if (this._client === client) {
        this._client = null;
        this._logger.warn(
          `[outbox] LISTEN ${this._channel}: соединение потеряно (${reason}), переподключение`,
        );
        void client.end().catch(() => undefined);
        this._schedule(generation);
      }
    };
    client.on('error', (error) => onLost(outboxErrorText(error)));
    client.on('end', () => onLost('соединение закрыто'));
    client.on('notification', (message) => {
      // Уведомление, пришедшее между close и концом соединения, — уже не наше.
      if (message.channel === this._channel && generation === this._generation) {
        this._emit();
      }
    });
    this._client = client;
    try {
      const listened = await this._withinCeiling(client.query(`LISTEN "${this._channel}"`));
      if (listened === null) {
        onLost(`LISTEN не ответил за ${this._connectTimeoutMs} мс`);
        return;
      }
    } catch (error) {
      onLost(outboxErrorText(error));
      return;
    }
    // Закрыто, пока шёл LISTEN: пробуждение после close — проход релея, которого
    // никто не ждёт.
    if (generation !== this._generation) {
      return;
    }
    // Записанное, пока подписки не было (старт, разрыв), — сразу, а не по тику.
    this._emit();
  }

  private _schedule(generation: number): void {
    if (generation !== this._generation || this._reconnect !== null) {
      return;
    }
    this._reconnect = setTimeout(() => {
      this._reconnect = null;
      if (generation === this._generation) {
        void this._open(generation);
      }
    }, this._reconnectDelayMs);
    this._reconnect.unref();
  }
}
