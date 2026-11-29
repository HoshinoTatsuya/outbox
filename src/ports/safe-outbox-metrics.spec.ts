import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';
import { safeOutboxMetrics } from './safe-outbox-metrics';

describe('safeOutboxMetrics: a metric throw does not escape the wrapper', () => {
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
    ['an error', () => new Error('label not registered'), 'label not registered'],
    ['a string', () => 'failure as a string', 'failure as a string'],
  ])('the metric threw %s: the call does not throw, one log line with the reason', (_label, make, reason) => {
    const warn = jest.fn();
    const logger = { log: jest.fn(), warn, error: jest.fn() } as unknown as OutboxLogger;
    const metrics = safeOutboxMetrics(throwing(make()), logger) as OutboxMetrics;

    expect(() => metrics.delivered('t', 'published')).not.toThrow();
    expect(() => metrics.delivered('t', 'published')).not.toThrow();
    expect(warn.mock.calls.map(([line]) => String(line))).toEqual([
      `[outbox] metric delivered threw: ${reason}; delivery is not affected; further failures of this metric are not printed`,
    ]);
  });
});
