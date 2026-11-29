import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import type { OutboxDelivery } from '../types/outbox-delivery.type';
import { OutboxHandlers } from './outbox-handlers';

const delivery = (eventType: string, payload: unknown): OutboxDelivery => ({
  eventType,
  aggregateType: 'agg',
  aggregateId: 'a',
  payload,
  messages: [
    {
      id: '1',
      aggregateType: 'agg',
      aggregateId: 'a',
      eventType,
      payload,
      status: OUTBOX_STATUS.dispatching,
      attempts: 0,
      maxAttempts: 10,
      nextAttemptAt: new Date(0),
      claimedAt: new Date(0),
      claimedBy: 't',
      publishedAt: null,
      lastError: null,
      createdAt: new Date(0),
      headers: null,
    },
  ],
  headers: {},
  traceparent: null,
});

describe('OutboxHandlers', () => {
  it('a delivery goes to the handler of its type with the payload, the request and the signal', async () => {
    const seen: unknown[] = [];
    const handlers = new OutboxHandlers()
      .register('a', async (payload, d, context) => {
        seen.push(['a', payload, d.eventType, context.signal.aborted]);
      })
      .register('b', async () => {
        seen.push(['b']);
      });

    await handlers.deliver(delivery('a', { n: 1 }), { signal: new AbortController().signal });

    expect(seen).toEqual([['a', { n: 1 }, 'a', false]]);
    expect({ a: handlers.has('a'), z: handlers.has('z') }).toEqual({ a: true, z: false });
  });

  it('a second handler of the same type is an exception, the first one stays', async () => {
    const first = jest.fn(async () => undefined);
    const handlers = new OutboxHandlers().register('a', first);

    expect(() => handlers.register('a', async () => undefined)).toThrow('is already registered');
    await handlers.deliver(delivery('a', {}), { signal: new AbortController().signal });
    expect(first).toHaveBeenCalledTimes(1);
  });

  it('a type without a handler is a delivery failure with a reason (a retry, not a loss)', async () => {
    await expect(
      new OutboxHandlers().deliver(delivery('nobody', {}), { signal: new AbortController().signal }),
    ).rejects.toThrow('outbox: no handler for event nobody');
  });
});
