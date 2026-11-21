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

  it('события одного ключа типа с правилом — один запрос со слитым payload; прочие — по одному; порядок — по первому событию', () => {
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

  it('без опции слияния — запрос на каждое событие', () => {
    expect(groupForDispatch(batch, null).map((d) => d.messages.map((m) => m.id))).toEqual([
      ['1'],
      ['2'],
      ['3'],
      ['4'],
      ['5'],
    ]);
  });
});
