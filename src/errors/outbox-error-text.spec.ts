import { runInNewContext } from 'node:vm';

import { outboxErrorText } from './outbox-error-text';

describe('outboxErrorText', () => {
  it.each([
    ['an error with a text', new Error('failure'), 'failure'],
    [
      'an error without a text gives the name',
      Object.assign(new Error(''), { name: 'TimeoutError' }),
      'TimeoutError',
    ],
    ['a string as is', 'failure as a string', 'failure as a string'],
    [
      'an RPC answer object as JSON, not [object Object]',
      { message: 'internal', status: 400 },
      '{"message":"internal","status":400}',
    ],
    ['an array as JSON', [1, 'a'], '[1,"a"]'],
    ['a number', 42, '42'],
    ['null', null, 'null'],
    ['undefined', undefined, 'undefined'],
  ])('%s', (_label, error, text) => {
    expect(outboxErrorText(error)).toBe(text);
  });

  it('a non-serialisable object (a cycle) as a string, not an exception', () => {
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    expect(outboxErrorText(cyclic)).toBe('[object Object]');
  });

  it.each([
    ['without a prototype', () => Object.create(null), '{}'],
    [
      'without a prototype with a cycle gives the object tag, not a TypeError',
      () => {
        const value = Object.create(null) as Record<string, unknown>;
        value.self = value;
        return value;
      },
      '[object Object]',
    ],
    [
      'without a prototype with BigInt gives the object tag, not a TypeError',
      () => Object.assign(Object.create(null) as object, { n: 1n }),
      '[object Object]',
    ],
    ['BigInt', () => 7n, '7'],
    ['a symbol', () => Symbol('s'), 'Symbol(s)'],
    [
      'a Proxy that throws on any access gives a constant, not an exception',
      () =>
        new Proxy(
          {},
          {
            get: () => {
              throw new Error('trap');
            },
            getPrototypeOf: () => {
              throw new Error('trap');
            },
            ownKeys: () => {
              throw new Error('trap');
            },
          },
        ),
      '[value cannot be converted to a string]',
    ],
  ])('%s', (_label, make, text) => {
    expect(outboxErrorText(make())).toBe(text);
  });

  it('an Error from another context (vm) by shape: message, not "{}"', () => {
    const foreign = runInNewContext("new Error('failure from vm')") as unknown;

    expect({ sameRealm: foreign instanceof Error, text: outboxErrorText(foreign) }).toEqual({
      sameRealm: false,
      text: 'failure from vm',
    });
  });
});
