import { deepFreeze } from '../deep-freeze';

/** Defaults of the `coalescing` option. */
export const OUTBOX_COALESCING_DEFAULTS = {
  /** Coalescing key separator: an event type varchar never contains the NUL character. */
  keySeparator: '\u0000',
} as const;

deepFreeze(OUTBOX_COALESCING_DEFAULTS);
