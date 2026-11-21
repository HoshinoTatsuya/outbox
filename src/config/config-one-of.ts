import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxValueText } from '../errors/outbox-value-text';

/** Значение из словаря или не задано (`null`); прочее — отказ. */
export const oneOf = <T extends string>(
  field: string,
  value: T | undefined,
  allowed: readonly T[],
): T | null => {
  if (value === undefined) {
    return null;
  }
  if (!allowed.includes(value)) {
    throw new OutboxConfigError(
      field,
      `ожидалось одно из ${allowed.join(', ')}, получено ${outboxValueText(value)}`,
    );
  }
  return value;
};
