import { outboxIllFormed } from './outbox-ill-formed';

/**
 * A string field for a `varchar(maxLength)` column: a string no longer than the column
 * in CHARACTERS (as varchar counts: `'😀'` is one character, although its JS `length` is 2), without
 * NUL (Postgres does not accept it in text) and without a lone surrogate (the driver
 * would silently replace it with U+FFFD, and the stored key would diverge from the key in JS). Refused before the query and with the field name:
 * from inside the INSERT the failure would roll back the caller's transaction with the reason
 * "value too long for type character varying", which does not name the field. `minLength`
 * is 1 for keys where an empty string is not a key.
 */
export const outboxTextField = (
  method: string,
  field: string,
  value: unknown,
  maxLength: number,
  minLength = 0,
): string => {
  if (typeof value !== 'string') {
    throw new RangeError(`${method}: ${field} — expected a string, got ${typeof value}`);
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
      `${method}: ${field} — expected a ${minLength > 0 ? 'non-empty ' : ''}string of up to ${maxLength} characters without NUL ` +
        'and lone surrogates, ' +
        `got "${value.slice(0, 80)}${value.length > 80 ? '…' : ''}"`,
    );
  }
  return value;
};
