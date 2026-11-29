import { outboxJson } from './outbox-json';

/**
 * Payload → JSON for jsonb with checks that would otherwise surface inside the
 * INSERT and roll back the caller's transaction: non-JSON (`outboxJson`), NUL
 * (jsonb does not accept `\u0000`: "unsupported Unicode escape sequence"),
 * a lone surrogate (JSON.stringify writes it as the escape `\ud800`, jsonb
 * rejects it: 22P02 without a field name) and the size ceiling. Serialised ONCE: the result goes into the INSERT.
 */
export const outboxPayloadJson = (payload: unknown, maxBytes: number): string => {
  const text = outboxJson(payload);
  // `\u0000` in JSON is an escaped NUL if it is preceded by an odd number
  // of backslashes: `\\u0000` is the literal "\u0000" in a string, jsonb accepts it.
  if (/(?:^|[^\\])(?:\\\\)*\\u0000/.test(text)) {
    throw new TypeError(
      'outbox: payload contains NUL (\\u0000), which jsonb does not accept; remove the character before the write',
    );
  }
  // JSON.stringify writes a surrogate pair as a character, not as an escape: any surrogate
  // escape after an odd number of backslashes is a lone one.
  if (/(?:^|[^\\])(?:\\\\)*\\ud[89a-f][0-9a-f]{2}/i.test(text)) {
    throw new RangeError(
      'outbox.enqueue: payload — a lone UTF-16 surrogate (a string cut in the middle of an emoji?): ' +
        'jsonb does not accept it; normalise the string (`toWellFormed()`) before the write',
    );
  }
  const bytes = Buffer.byteLength(text, 'utf8');
  if (bytes > maxBytes) {
    throw new RangeError(`outbox: payload of ${bytes} bytes exceeds the maxPayloadBytes ceiling ${maxBytes}`);
  }
  return text;
};
