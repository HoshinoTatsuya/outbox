import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import type { OutboxMessage } from '../types/outbox-message.type';
import { groupForDispatch } from './group-for-dispatch';

const message = (id: string, eventType: string, aggregateId: string, payload: unknown): OutboxMessage => ({
  id,
  aggregateType: 'agg',
  aggregateId,
  eventType,
  payload,
  status: OUTBOX_STATUS.dispatching,
  attempts: 0,
  maxAttempts: 10,
  nextAttemptAt: new Date(0),
  claimedAt: new Date(0),
  claimedBy: 'token',
  publishedAt: null,
  lastError: null,
  createdAt: new Date(0),
  headers: null,
});

const merge = (a: unknown, b: unknown): unknown => [...(a as string[]), ...(b as string[])];

describe('groupForDispatch', () => {
  const batch = [
    message('1', 'm', 'k', ['a']),
    message('2', 'plain', 'k', ['p']),
    message('3', 'm', 'other', ['o']),
    message('4', 'm', 'k', ['b']),
    message('5', 'plain', 'k', ['q']),
  ];

  it('events of one key of a type with a rule give one request with the merged payload; others one by one; the order follows the first event', () => {
    const deliveries = groupForDispatch(batch, {
      lockNamespace: 1,
      rules: { m: { quietMs: 1, maxDelayMs: 1, merge } },
    });

    expect(
      deliveries.map((d) => ({
        type: d.eventType,
        key: d.aggregateId,
        payload: d.payload,
        ids: d.messages.map((m) => m.id),
      })),
    ).toEqual([
      { type: 'm', key: 'k', payload: ['a', 'b'], ids: ['1', '4'] },
      { type: 'plain', key: 'k', payload: ['p'], ids: ['2'] },
      { type: 'm', key: 'other', payload: ['o'], ids: ['3'] },
      { type: 'plain', key: 'k', payload: ['q'], ids: ['5'] },
    ]);
  });

  it('without the coalescing option, a request per event', () => {
    expect(groupForDispatch(batch, null).map((d) => d.messages.map((m) => m.id))).toEqual([
      ['1'],
      ['2'],
      ['3'],
      ['4'],
      ['5'],
    ]);
  });
});
