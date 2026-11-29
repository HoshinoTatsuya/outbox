import { createHash } from 'node:crypto';

/**
 * The second int4 of the coalescing advisory lock key. A hash, not a counter: the key
 * must match in all processes without shared state. A collision is harmless:
 * two different keys just wait for each other.
 */
export const coalescingLockId = (key: string): number =>
  createHash('sha1').update(key).digest().readInt32BE(0);
