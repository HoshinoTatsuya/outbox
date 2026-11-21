import { outboxIllFormed } from './outbox-ill-formed';

/**
 * Заголовки события → JSON для колонки `headers` или `null`. Явные (из
 * события) проверяются строго — неверный `traceparent`, не-строка, потолок —
 * отказ до записи. Заголовки от зависимости хранилища (`deps.headers`,
 * обычно — внедрение контекста трассировки) — мягко: негодное отбрасывается,
 * а не роняет транзакцию вызывающего, — наблюдение не вправе ломать действие.
 * NUL и непарный суррогат в имени или значении jsonb не примет (отказ изнутри
 * INSERT): явный — `RangeError` с именем заголовка, из контекста — отброшен.
 */
export const outboxHeadersJson = (
  explicit: Readonly<Record<string, string>> | undefined,
  ambient: Readonly<Record<string, unknown>> | undefined,
): string | null => {
  // W3C Trace Context: версия (ff запрещена), trace-id, parent-id, флаги; нулевые id недопустимы.
  const TRACEPARENT = /^(?!ff)[0-9a-f]{2}-(?!0{32})[0-9a-f]{32}-(?!0{16})[0-9a-f]{16}-[0-9a-f]{2}$/;
  // Потолок заголовков в байтах JSON: это метаданные, а не второй payload.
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
      throw new TypeError(`outbox: заголовок «${key}» — ожидалась строка с непустым именем`);
    }
    if (outboxIllFormed(key) || outboxIllFormed(value)) {
      throw new RangeError(
        `outbox: заголовок ${JSON.stringify(key)} — NUL или непарный суррогат UTF-16 в имени или значении: ` +
          'jsonb их не принимает',
      );
    }
    if (key === 'traceparent' && !TRACEPARENT.test(value)) {
      throw new RangeError(`outbox: traceparent «${value}» не в формате W3C Trace Context`);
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
    throw new RangeError(`outbox: заголовки события больше ${MAX_HEADERS_BYTES} байт`);
  }
  return text;
};
