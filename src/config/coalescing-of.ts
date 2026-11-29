import { OUTBOX_COALESCING_DEFAULTS } from '../constants/outbox-coalescing-defaults.constant';
import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import type { OutboxCoalescingOptions } from '../types/outbox-coalescing-options.type';
import { integer } from './config-integer';

/** The coalescing option: checked, or `null`. */
export const coalescingOf = (
  options: OutboxCoalescingOptions | undefined,
): OutboxCoalescingOptions | null => {
  if (options === undefined) {
    return null;
  }
  integer('coalescing.lockNamespace', options.lockNamespace, POSTGRES_LIMIT.int4Min, POSTGRES_LIMIT.int4Max);
  const types = Object.keys(options.rules);
  if (types.length === 0) {
    // An option without rules coalesces nothing: that is a configuration mistake, not "off".
    throw new OutboxConfigError('coalescing.rules', 'empty rule set');
  }
  for (const eventType of types) {
    const rule = options.rules[eventType];
    const field = `coalescing.rules[${eventType}]`;
    if (rule === undefined || typeof rule.merge !== 'function') {
      throw new OutboxConfigError(field, 'no merge');
    }
    integer(`${field}.quietMs`, rule.quietMs);
    integer(`${field}.maxDelayMs`, rule.maxDelayMs, rule.quietMs);
  }
  const keySeparator = options.keySeparator ?? OUTBOX_COALESCING_DEFAULTS.keySeparator;
  if (typeof keySeparator !== 'string' || keySeparator.length === 0) {
    // An empty separator would glue "ab"+"c" and "a"+"bc" into one key.
    throw new OutboxConfigError('coalescing.keySeparator', 'empty string');
  }
  return { lockNamespace: options.lockNamespace, rules: { ...options.rules }, keySeparator };
};
