import { OUTBOX_COALESCING_DEFAULTS } from '../constants/outbox-coalescing-defaults.constant';
import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import type { OutboxCoalescingOptions } from '../types/outbox-coalescing-options.type';
import { integer } from './config-integer';

/** Опция слияния: проверенная или `null`. */
export const coalescingOf = (
  options: OutboxCoalescingOptions | undefined,
): OutboxCoalescingOptions | null => {
  if (options === undefined) {
    return null;
  }
  integer('coalescing.lockNamespace', options.lockNamespace, POSTGRES_LIMIT.int4Min, POSTGRES_LIMIT.int4Max);
  const types = Object.keys(options.rules);
  if (types.length === 0) {
    // Опция без правил ничего не сливает — это ошибка настройки, а не «выключено».
    throw new OutboxConfigError('coalescing.rules', 'пустой набор правил');
  }
  for (const eventType of types) {
    const rule = options.rules[eventType];
    const field = `coalescing.rules[${eventType}]`;
    if (rule === undefined || typeof rule.merge !== 'function') {
      throw new OutboxConfigError(field, 'нет merge');
    }
    integer(`${field}.quietMs`, rule.quietMs);
    integer(`${field}.maxDelayMs`, rule.maxDelayMs, rule.quietMs);
  }
  const keySeparator = options.keySeparator ?? OUTBOX_COALESCING_DEFAULTS.keySeparator;
  if (typeof keySeparator !== 'string' || keySeparator.length === 0) {
    // Пустой разделитель склеил бы «ab»+«c» и «a»+«bc» в один ключ.
    throw new OutboxConfigError('coalescing.keySeparator', 'пустая строка');
  }
  return { lockNamespace: options.lockNamespace, rules: { ...options.rules }, keySeparator };
};
