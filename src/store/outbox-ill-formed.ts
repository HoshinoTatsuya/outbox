/**
 * Whether a string has NUL or a lone UTF-16 surrogate. Postgres does not accept
 * either form in jsonb (22P05 and 22P02 from inside the INSERT: the caller's transaction
 * fails), and the driver silently replaces a lone surrogate in text/varchar with U+FFFD:
 * the stored key diverges from the key in JS. In `u` mode a lone surrogate is
 * a separate code point of category Cs, a pair is one character.
 */
export const outboxIllFormed = (value: string): boolean => value.includes('\u0000') || /\p{Cs}/u.test(value);
