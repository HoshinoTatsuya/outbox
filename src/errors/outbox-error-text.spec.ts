import { runInNewContext } from 'node:vm';

import { outboxErrorText } from './outbox-error-text';

describe('outboxErrorText', () => {
  it.each([
    ['ошибка с текстом', new Error('отказ'), 'отказ'],
    ['ошибка без текста — имя', Object.assign(new Error(''), { name: 'TimeoutError' }), 'TimeoutError'],
    ['строка — как есть', 'отказ строкой', 'отказ строкой'],
    [
      'объект ответа RPC — JSON, а не [object Object]',
      { message: 'служебный', status: 400 },
      '{"message":"служебный","status":400}',
    ],
    ['массив — JSON', [1, 'a'], '[1,"a"]'],
    ['число', 42, '42'],
    ['null', null, 'null'],
    ['undefined', undefined, 'undefined'],
  ])('%s', (_label, error, text) => {
    expect(outboxErrorText(error)).toBe(text);
  });

  it('не сериализуемый объект (цикл) — строкой, а не исключение', () => {
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    expect(outboxErrorText(cyclic)).toBe('[object Object]');
  });

  it.each([
    ['без прототипа', () => Object.create(null), '{}'],
    [
      'без прототипа с циклом — тег объекта, а не TypeError',
      () => {
        const value = Object.create(null) as Record<string, unknown>;
        value.self = value;
        return value;
      },
      '[object Object]',
    ],
    [
      'без прототипа с BigInt — тег объекта, а не TypeError',
      () => Object.assign(Object.create(null) as object, { n: 1n }),
      '[object Object]',
    ],
    ['BigInt', () => 7n, '7'],
    ['символ', () => Symbol('s'), 'Symbol(s)'],
    [
      'Proxy, бросающий на любом обращении — константа, а не исключение',
      () =>
        new Proxy(
          {},
          {
            get: () => {
              throw new Error('ловушка');
            },
            getPrototypeOf: () => {
              throw new Error('ловушка');
            },
            ownKeys: () => {
              throw new Error('ловушка');
            },
          },
        ),
      '[значение не приводится к строке]',
    ],
  ])('%s', (_label, make, text) => {
    expect(outboxErrorText(make())).toBe(text);
  });

  it('Error из другого контекста (vm) — по форме: message, а не «{}»', () => {
    const foreign = runInNewContext("new Error('отказ из vm')") as unknown;

    expect({ sameRealm: foreign instanceof Error, text: outboxErrorText(foreign) }).toEqual({
      sameRealm: false,
      text: 'отказ из vm',
    });
  });
});
