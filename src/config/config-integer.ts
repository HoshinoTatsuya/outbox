import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxValueText } from '../errors/outbox-value-text';

/** Целое ≥ `min` (по умолчанию ≥ 1). */
export const integer = (field: string, value: number, min = 1, max = Number.MAX_SAFE_INTEGER): number => {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new OutboxConfigError(
      field,
      `ожидалось целое от ${min} до ${max}, получено ${outboxValueText(value)}`,
    );
  }
  return value;
};
