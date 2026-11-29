import { outboxIllFormed } from './outbox-ill-formed';

/**
 * Event headers → JSON for the `headers` column, or `null`. Explicit ones (from the
 * event) are checked strictly: a wrong `traceparent`, a non-string, the ceiling are
 * refused before the write. Headers from the store dependency (`deps.headers`,
 * usually trace context injection) are checked softly: an unusable one is dropped
 * instead of failing the caller's transaction, since observation has no right to break the action.
 * jsonb does not accept NUL and a lone surrogate in a name or value (a failure from inside
 * the INSERT): an explicit one gives a `RangeError` with the header name, one from the context is dropped.
 */
export const outboxHeadersJson = (
  explicit: Readonly<Record<string, string>> | undefined,
  ambient: Readonly<Record<string, unknown>> | undefined,
): string | null => {
  // W3C Trace Context: version (ff is forbidden), trace-id, parent-id, flags; zero ids are not allowed.
  const TRACEPARENT = /^(?!ff)[0-9a-f]{2}-(?!0{32})[0-9a-f]{32}-(?!0{16})[0-9a-f]{16}-[0-9a-f]{2}$/;
  // Headers ceiling in JSON bytes: this is metadata, not a second payload.
  const MAX_HEADERS_BYTES = 8_192;
  const merged: Record<string, string> = {};
  for (const [key, value] of Object.entries(ambient ?? {})) {
    if (
      typeof value === 'string' &&
      key.length > 0 &&
      !outboxIllFormed(key) &&
      !outboxIllFormed(value) &&
      (key !== 'traceparent' || TRACEPARENT.test(value))
    ) {
      merged[key] = value;
    }
  }
  for (const [key, value] of Object.entries(explicit ?? {})) {
    if (typeof value !== 'string' || key.length === 0) {
      throw new TypeError(`outbox: header "${key}" — expected a string with a non-empty name`);
    }
    if (outboxIllFormed(key) || outboxIllFormed(value)) {
      throw new RangeError(
        `outbox: header ${JSON.stringify(key)} — NUL or a lone UTF-16 surrogate in the name or value: ` +
          'jsonb does not accept them',
      );
    }
    if (key === 'traceparent' && !TRACEPARENT.test(value)) {
      throw new RangeError(`outbox: traceparent "${value}" is not in the W3C Trace Context format`);
    }
    merged[key] = value;
  }
  if (Object.keys(merged).length === 0) {
    return null;
  }
  const text = JSON.stringify(merged);
  if (Buffer.byteLength(text, 'utf8') > MAX_HEADERS_BYTES) {
    if (explicit === undefined) {
      return null;
    }
    throw new RangeError(`outbox: event headers are larger than ${MAX_HEADERS_BYTES} bytes`);
  }
  return text;
};
