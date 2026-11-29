import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxValueText } from '../errors/outbox-value-text';

/** An integer ≥ `min` (≥ 1 by default). */
export const integer = (field: string, value: number, min = 1, max = Number.MAX_SAFE_INTEGER): number => {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new OutboxConfigError(
      field,
      `expected an integer from ${min} to ${max}, got ${outboxValueText(value)}`,
    );
  }
  return value;
};
