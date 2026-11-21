import type { OutboxConfig } from '../types/outbox-config.type';

/**
 * Пауза до следующей попытки после `attempts` потраченных: экспонента от базы
 * с крышкой `backoffMaxMs` плюс jitter `[0, backoffBaseMs)` — чтобы события,
 * упавшие вместе, не повторялись в ногу. Крышка — до jitter: пауза не
 * превышает `backoffMaxMs + backoffBaseMs`.
 */
export const outboxBackoffMs = (
  attempts: number,
  config: Pick<OutboxConfig, 'backoffBaseMs' | 'backoffMaxMs' | 'backoffMultiplier'>,
  random: () => number,
): number => {
  const exponent = Math.max(0, attempts - 1);
  const backoff = Math.min(config.backoffBaseMs * config.backoffMultiplier ** exponent, config.backoffMaxMs);
  return backoff + Math.floor(random() * config.backoffBaseMs);
};
