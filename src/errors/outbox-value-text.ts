/**
 * `String(value)` that does not throw. `String` throws on an object without a
 * prototype (`Object.create(null)`), on a symbol in a template string, on
 * `toString`/`Symbol.toPrimitive` that throw themselves, and on a Proxy. The failure
 * text is built INSIDE failure handling: a throw there would cut off a path that
 * must complete (the event mark, the log, the exit code). The fallback is
 * the object tag, the last one a constant.
 */
export const outboxValueText = (value: unknown): string => {
  try {
    return String(value);
  } catch {
    try {
      return Object.prototype.toString.call(value);
    } catch {
      return '[value cannot be converted to a string]';
    }
  }
};
