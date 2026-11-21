import { deepFreeze } from '../deep-freeze';

/** Умолчания опции `coalescing`. */
export const OUTBOX_COALESCING_DEFAULTS = {
  /** Разделитель ключа слияния: в varchar типа события нулевого символа не бывает. */
  keySeparator: '\u0000',
} as const;

deepFreeze(OUTBOX_COALESCING_DEFAULTS);
