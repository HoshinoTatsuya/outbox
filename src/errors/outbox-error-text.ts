import { isErrorShaped } from './is-error-shaped';
import { outboxValueText } from './outbox-value-text';

/**
 * Текст отказа для журнала и `last_error`: `message` ошибки, без него — имя;
 * строка — как есть; прочее значение (ответ RPC-клиента, объект с кодом) —
 * JSON: `String(объект)` дал бы «[object Object]», и причина отказа терялась
 * бы вместе со статусом, по которому её потом разбирают. Не сериализуемое
 * (цикл, BigInt) — строкой, а то, что не приводится и к строке (объект без
 * прототипа, бросающий Proxy), — тегом или константой. Не бросает: текст
 * строится внутри обработки отказа.
 */
export const outboxErrorText = (error: unknown): string => {
  try {
    if (isErrorShaped(error)) {
      const { message, name } = error;
      if (typeof message === 'string' && message !== '') {
        return message;
      }
      return outboxValueText(name);
    }
    if (typeof error === 'string') {
      return error;
    }
    if (error !== null && typeof error === 'object') {
      try {
        const json = JSON.stringify(error);
        if (json !== undefined) {
          return json;
        }
      } catch {
        // Цикл, BigInt, бросающий toJSON — ниже, строкой.
      }
    }
    return outboxValueText(error);
  } catch {
    // Proxy, бросающий на проверке формы или чтении полей.
    return '[значение не приводится к строке]';
  }
};
