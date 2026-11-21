/** Событие для записи (`OutboxStore.enqueue`), до id и служебных полей. */
export interface NewOutboxMessage {
  /** varchar(64). */
  readonly aggregateType: string;
  /** varchar(128); вместе с `eventType` — ключ слияния. */
  readonly aggregateId: string;
  /** varchar(64): по нему доставка выбирает получателя. */
  readonly eventType: string;
  /** Любое JSON-значение; `undefined` и не-JSON — отказ до записи. */
  readonly payload: unknown;
  /** Своё число попыток вместо `maxAttempts` настроек. */
  readonly maxAttempts?: number;
  /**
   * Свой id (uuid) — идемпотентная запись: событие с уже записанным id не
   * пишется второй раз (`duplicates` в итоге), например повтор шага,
   * переигранный после сбоя. Детерминированный id (uuid v5 от ключа шага)
   * делает повтор безопасным. Для типов с правилом слияния — отказ: событие
   * растворяется в окне, и id нечему держать.
   */
  readonly id?: string;
  /**
   * Не доставлять раньше этого момента (напоминание, таймаут шага). Прошлое —
   * сразу. Для типов с правилом слияния — нижняя граница срока окна.
   */
  readonly deliverAt?: Date;
  /**
   * Заголовки события (`traceparent`, `tracestate`, свои метки): строки;
   * пишутся в колонку `headers` и приходят доставке. Только с опцией `headers`.
   */
  readonly headers?: Readonly<Record<string, string>>;
}
