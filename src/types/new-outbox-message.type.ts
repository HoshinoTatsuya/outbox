/** An event to write (`OutboxStore.enqueue`), before the id and service fields. */
export interface NewOutboxMessage {
  /** varchar(64). */
  readonly aggregateType: string;
  /** varchar(128); together with `eventType`, the coalescing key. */
  readonly aggregateId: string;
  /** varchar(64): delivery chooses the receiver by it. */
  readonly eventType: string;
  /** Any JSON value; `undefined` and non-JSON are refused before the write. */
  readonly payload: unknown;
  /** Its own number of attempts instead of the `maxAttempts` setting. */
  readonly maxAttempts?: number;
  /**
   * Its own id (uuid) for an idempotent write: an event with an already written id is not
   * written a second time (`duplicates` in the result), for example a step repeat
   * replayed after a failure. A deterministic id (uuid v5 of the step key)
   * makes a repeat safe. For types with a coalescing rule it is refused: the event
   * dissolves in the window, and there is nothing to hold the id.
   */
  readonly id?: string;
  /**
   * Do not deliver before this moment (a reminder, a step timeout). A past one means
   * at once. For types with a coalescing rule, the lower bound of the window time.
   */
  readonly deliverAt?: Date;
  /**
   * Event headers (`traceparent`, `tracestate`, custom labels): strings;
   * written to the `headers` column and passed to the delivery. Only with the `headers` option.
   */
  readonly headers?: Readonly<Record<string, string>>;
}
