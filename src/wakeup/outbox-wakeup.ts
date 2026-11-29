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
 * Waking the relay on `LISTEN`: `enqueue` with the `notifyChannel` option sends
 * `pg_notify` in the caller's transaction, the notification goes out on COMMIT, and
 * the relay starts a pass at once, not after `pollIntervalMs`. Polling stays as a
 * safety net: notifications do not survive a disconnect.
 *
 * The connection is its own, dedicated (`connect`), opened on the first subscription
 * and closed with the last unsubscribe. A disconnect (a database restart, a failover,
 * `pg_terminate_backend`) gives a reconnect after `reconnectDelayMs` and one
 * wakeup after it: everything written while there was no subscription would otherwise
 * wait for the poll tick. The `'error'` handler is set at once: without it a disconnect
 * of an idle connection would crash the process.
 */
export class OutboxWakeup implements OutboxWakeupSource {
  private readonly _listeners = new Set<() => void>();

  private readonly _logger: OutboxLogger;

  private readonly _channel: string;

  private readonly _reconnectDelayMs: number;

  private readonly _connectTimeoutMs: number;

  private _client: OutboxListenClient | null = null;

  private _reconnect: NodeJS.Timeout | null = null;

  /** Subscription generation: closing makes the running connect and the timer stale. */
  private _generation = 0;

  /**
   * The connection is open or opening (from the first subscription until `close`). Not
   * the subscriber count: after `close` with live subscribers a new subscription
   * must open the connection again, not silently stay without wakeups.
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
      throw new OutboxConfigError('reconnectDelayMs', `expected an integer from 1 to ${TIMER_MAX_DELAY_MS}`);
    }
    this._connectTimeoutMs = _options.connectTimeoutMs ?? 10_000;
    if (
      !Number.isInteger(this._connectTimeoutMs) ||
      this._connectTimeoutMs < 1 ||
      this._connectTimeoutMs > TIMER_MAX_DELAY_MS
    ) {
      throw new OutboxConfigError('connectTimeoutMs', `expected an integer from 1 to ${TIMER_MAX_DELAY_MS}`);
    }
    this._logger = nonThrowingOutboxLogger(_options.logger ?? consoleOutboxLogger);
  }

  /** The outcome of `work`, or `null` if it did not come within `connectTimeoutMs`. */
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
   * Close the connection and cancel the reconnect. Subscribers stay without
   * wakeups until the next subscription: it opens the connection again.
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

  /** Whether it is connected now (for checks and metrics). */
  public get listening(): boolean {
    return this._client !== null;
  }

  private _emit(): void {
    for (const listener of this._listeners) {
      try {
        listener();
      } catch (error) {
        this._logger.error(`[outbox] a wakeup subscriber threw: ${outboxErrorText(error)}`, error);
      }
    }
  }

  private async _open(generation: number): Promise<void> {
    let client: OutboxListenClient;
    const connecting = Promise.resolve().then(() => this._options.connect());
    try {
      const connected = await this._withinCeiling(connecting);
      if (connected === null) {
        // Nobody needs the late connection anymore: close it when it comes.
        connecting.then(
          (late) => late.end().catch(() => undefined),
          () => undefined,
        );
        this._logger.warn(
          `[outbox] LISTEN ${this._channel}: connect did not answer within ${this._connectTimeoutMs} ms, reconnecting`,
        );
        this._schedule(generation);
        return;
      }
      client = connected.value;
    } catch (error) {
      this._logger.warn(`[outbox] LISTEN ${this._channel}: connect failed: ${outboxErrorText(error)}`);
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
        this._logger.warn(`[outbox] LISTEN ${this._channel}: connection lost (${reason}), reconnecting`);
        void client.end().catch(() => undefined);
        this._schedule(generation);
      }
    };
    client.on('error', (error) => onLost(outboxErrorText(error)));
    client.on('end', () => onLost('connection closed'));
    client.on('notification', (message) => {
      // A notification that came between close and the end of the connection is no longer ours.
      if (message.channel === this._channel && generation === this._generation) {
        this._emit();
      }
    });
    this._client = client;
    try {
      const listened = await this._withinCeiling(client.query(`LISTEN "${this._channel}"`));
      if (listened === null) {
        onLost(`LISTEN did not answer within ${this._connectTimeoutMs} ms`);
        return;
      }
    } catch (error) {
      onLost(outboxErrorText(error));
      return;
    }
    // Closed while LISTEN was running: a wakeup after close is a relay pass that
    // nobody waits for.
    if (generation !== this._generation) {
      return;
    }
    // What was written while there was no subscription (start, disconnect) goes at once, not on the tick.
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
