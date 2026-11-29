import { coalescingKey } from './coalescing-key';

/**
 * Coalescing key for merging in MEMORY: always through NUL, not through the
 * configurable `keySeparator`: NUL is forbidden in the fields (refused before the write), and
 * the keys (a, "b:c") and ("a:b", c) do not glue together. The separator remains only
 * in the advisory lock id, where a match is harmless.
 */
export const coalescingMemoryKey = (eventType: string, aggregateId: string): string =>
  coalescingKey(eventType, aggregateId, '\u0000');
