import { outboxJson } from './outbox-json';

/**
 * Payload → JSON для jsonb с проверками, которые иначе всплыли бы внутри
 * INSERT и откатили транзакцию вызывающего: не-JSON (`outboxJson`), NUL
 * (jsonb не принимает `\u0000` — «unsupported Unicode escape sequence»),
 * непарный суррогат (JSON.stringify пишет его escape-ом `\ud800`, jsonb
 * отвергает: 22P02 без имени поля) и потолок размера. Сериализуется ОДИН раз: результат идёт в INSERT.
 */
export const outboxPayloadJson = (payload: unknown, maxBytes: number): string => {
  const text = outboxJson(payload);
  // `\u0000` в JSON — экранированный NUL, если перед ним нечётное число
  // обратных косых: `\\u0000` — это литерал «\u0000» в строке, его jsonb примет.
  if (/(?:^|[^\\])(?:\\\\)*\\u0000/.test(text)) {
    throw new TypeError(
      'outbox: payload содержит NUL (\\u0000) — jsonb его не принимает; уберите символ до записи',
    );
  }
  // Пару суррогатов JSON.stringify пишет знаком, а не escape-ом: любой escape
  // суррогата после нечётного числа обратных косых — непарный.
  if (/(?:^|[^\\])(?:\\\\)*\\ud[89a-f][0-9a-f]{2}/i.test(text)) {
    throw new RangeError(
      'outbox.enqueue: payload — непарный суррогат UTF-16 (обрезанная посреди эмодзи строка?): ' +
        'jsonb его не принимает; приведите строку (`toWellFormed()`) до записи',
    );
  }
  const bytes = Buffer.byteLength(text, 'utf8');
  if (bytes > maxBytes) {
    throw new RangeError(`outbox: payload ${bytes} байт больше потолка maxPayloadBytes ${maxBytes}`);
  }
  return text;
};
