import { coalescingKey } from './coalescing-key';

/**
 * Ключ слияния для сведения в ПАМЯТИ — всегда через NUL, а не через
 * настраиваемый `keySeparator`: NUL в полях запрещён (отказ до записи), и
 * ключи (a, «b:c») и («a:b», c) не склеиваются. Разделитель остаётся только
 * в id advisory-блокировки, где совпадение безвредно.
 */
export const coalescingMemoryKey = (eventType: string, aggregateId: string): string =>
  coalescingKey(eventType, aggregateId, '\u0000');
