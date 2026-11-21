import { OUTBOX_VERDICT } from '../constants/outbox-verdict.constant';
import { OutboxDeliveryDeferredError } from '../errors/outbox-delivery-deferred.error';
import { OutboxDeliveryRejectedError } from '../errors/outbox-delivery-rejected.error';
import { defaultOutboxClassifier } from './default-outbox-classifier';

/** Вторая копия модуля ошибок — как пакет outbox другой версии у порта доставки. */
const foreignCopy = <T extends object>(path: string): T => {
  let loaded: T | undefined;
  jest.isolateModules(() => {
    loaded = jest.requireActual<T>(path);
  });
  return loaded as T;
};

describe('defaultOutboxClassifier: распознавание по метке, а не instanceof', () => {
  it('отсрочка и отказ из ДРУГОЙ копии пакета — defer и reject, а не retry', () => {
    const { OutboxDeliveryDeferredError: ForeignDeferred } = foreignCopy<{
      OutboxDeliveryDeferredError: typeof OutboxDeliveryDeferredError;
    }>('../errors/outbox-delivery-deferred.error');
    const { OutboxDeliveryRejectedError: ForeignRejected } = foreignCopy<{
      OutboxDeliveryRejectedError: typeof OutboxDeliveryRejectedError;
    }>('../errors/outbox-delivery-rejected.error');
    const deferred = new ForeignDeferred('очередь полна');
    const rejected = new ForeignRejected('неверный payload');

    expect({
      // Контроль фикстуры: копия действительно другая.
      foreign: [
        ForeignDeferred !== OutboxDeliveryDeferredError,
        ForeignRejected !== OutboxDeliveryRejectedError,
      ],
      instanceOf: [
        deferred instanceof OutboxDeliveryDeferredError,
        rejected instanceof OutboxDeliveryRejectedError,
      ],
      verdicts: [defaultOutboxClassifier(deferred), defaultOutboxClassifier(rejected)],
    }).toEqual({
      foreign: [true, true],
      instanceOf: [false, false],
      verdicts: [OUTBOX_VERDICT.defer, OUTBOX_VERDICT.reject],
    });
  });

  it('свои классы — как раньше; прочее, null, Object.create(null) и бросающий Proxy — retry', () => {
    const hostile = new Proxy(
      {},
      {
        get: () => {
          throw new Error('ловушка');
        },
      },
    );

    expect([
      defaultOutboxClassifier(new OutboxDeliveryDeferredError('x')),
      defaultOutboxClassifier(new OutboxDeliveryRejectedError('x')),
      defaultOutboxClassifier(new Error('x')),
      defaultOutboxClassifier(null),
      defaultOutboxClassifier(Object.create(null)),
      defaultOutboxClassifier(hostile),
      // Имя без метки — не признак: совпадение имени у чужого класса не делает его отказом.
      defaultOutboxClassifier(Object.assign(new Error('x'), { name: 'OutboxDeliveryRejectedError' })),
    ]).toEqual([
      OUTBOX_VERDICT.defer,
      OUTBOX_VERDICT.reject,
      OUTBOX_VERDICT.retry,
      OUTBOX_VERDICT.retry,
      OUTBOX_VERDICT.retry,
      OUTBOX_VERDICT.retry,
      OUTBOX_VERDICT.retry,
    ]);
  });
});
