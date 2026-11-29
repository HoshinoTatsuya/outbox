import type { OutboxConfig } from '../types/outbox-config.type';

/**
 * The pause before the next attempt after `attempts` spent: an exponent of the base
 * capped at `backoffMaxMs` plus jitter `[0, backoffBaseMs)`, so that events
 * that failed together do not retry in lockstep. The cap applies before jitter: the pause does not
 * exceed `backoffMaxMs + backoffBaseMs`.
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
