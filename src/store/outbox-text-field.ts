import { outboxIllFormed } from './outbox-ill-formed';

/**
 * Строковое поле для колонки `varchar(maxLength)`: строка, не длиннее колонки
 * в ЗНАКАХ (как считает varchar: `'😀'` — один знак, хотя в JS `length` 2), без
 * NUL (его Postgres в text не принимает) и без непарного суррогата (драйвер
 * молча заменил бы его на U+FFFD, и хранимый ключ разошёлся бы с ключом в JS). Отказ — до запроса и с именем поля:
 * изнутри INSERT отказ откатывал бы транзакцию вызывающего с причиной
 * «value too long for type character varying», не называющей поле. `minLength`
 * — 1 для ключей, где пустая строка не ключ.
 */
export const outboxTextField = (
  method: string,
  field: string,
  value: unknown,
  maxLength: number,
  minLength = 0,
): string => {
  if (typeof value !== 'string') {
    throw new RangeError(`${method}: ${field} — строка, получено ${typeof value}`);
  }
  let length = 0;
  for (const _char of value) {
    length += 1;
    if (length > maxLength) {
      break;
    }
  }
  if (length > maxLength || length < minLength || outboxIllFormed(value)) {
    throw new RangeError(
      `${method}: ${field} — ${minLength > 0 ? 'непустая ' : ''}строка до ${maxLength} знаков без NUL ` +
        'и непарных суррогатов, ' +
        `получено «${value.slice(0, 80)}${value.length > 80 ? '…' : ''}»`,
    );
  }
  return value;
};
