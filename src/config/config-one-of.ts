import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxValueText } from '../errors/outbox-value-text';

/** A value from the dictionary or not set (`null`); anything else is refused. */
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
      `expected one of ${allowed.join(', ')}, got ${outboxValueText(value)}`,
    );
  }
  return value;
};
