import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';
import { safeOutboxMetrics } from './safe-outbox-metrics';

describe('safeOutboxMetrics: бросок метрики не выходит из обёртки', () => {
  const throwing = (value: unknown): OutboxMetrics => ({
    delivered: () => {
      throw value;
    },
    backlog: () => undefined,
    oldestPendingAge: () => undefined,
    collected: () => undefined,
  });

  it.each([
    ['Object.create(null)', () => Object.create(null), '{}'],
    ['ошибка', () => new Error('метка не зарегистрирована'), 'метка не зарегистрирована'],
    ['строка', () => 'отказ строкой', 'отказ строкой'],
  ])('метрика бросила %s — вызов не бросает, одна строка в журнал с причиной', (_label, make, reason) => {
    const warn = jest.fn();
    const logger = { log: jest.fn(), warn, error: jest.fn() } as unknown as OutboxLogger;
    const metrics = safeOutboxMetrics(throwing(make()), logger) as OutboxMetrics;

    expect(() => metrics.delivered('t', 'published')).not.toThrow();
    expect(() => metrics.delivered('t', 'published')).not.toThrow();
    expect(warn.mock.calls.map(([line]) => String(line))).toEqual([
      `[outbox] метрика delivered бросила: ${reason} — доставка не меняется; следующие отказы этой метрики не печатаются`,
    ]);
  });
});
