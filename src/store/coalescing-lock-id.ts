import { createHash } from 'node:crypto';

/**
 * Второй int4 ключа advisory-блокировки слияния. Хэш, а не счётчик: ключ
 * обязан совпадать у всех процессов без общего состояния. Коллизия безвредна —
 * два разных ключа просто подождут друг друга.
 */
export const coalescingLockId = (key: string): number =>
  createHash('sha1').update(key).digest().readInt32BE(0);
