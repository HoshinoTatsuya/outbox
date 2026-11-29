import { OUTBOX_VERDICT } from '../constants/outbox-verdict.constant';
import { OutboxDeliveryDeferredError } from '../errors/outbox-delivery-deferred.error';
import { OutboxDeliveryRejectedError } from '../errors/outbox-delivery-rejected.error';
import { defaultOutboxClassifier } from './default-outbox-classifier';

/** A second copy of the errors module, like an outbox package of another version at the delivery port. */
const foreignCopy = <T extends object>(path: string): T => {
  let loaded: T | undefined;
  jest.isolateModules(() => {
    loaded = jest.requireActual<T>(path);
  });
  return loaded as T;
};

describe('defaultOutboxClassifier: recognition by the mark, not instanceof', () => {
  it('a deferral and a refusal from ANOTHER copy of the package give defer and reject, not retry', () => {
    const { OutboxDeliveryDeferredError: ForeignDeferred } = foreignCopy<{
      OutboxDeliveryDeferredError: typeof OutboxDeliveryDeferredError;
    }>('../errors/outbox-delivery-deferred.error');
    const { OutboxDeliveryRejectedError: ForeignRejected } = foreignCopy<{
      OutboxDeliveryRejectedError: typeof OutboxDeliveryRejectedError;
    }>('../errors/outbox-delivery-rejected.error');
    const deferred = new ForeignDeferred('queue full');
    const rejected = new ForeignRejected('invalid payload');

    expect({
      // Fixture control: the copy really is different.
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

  it('own classes as before; anything else, null, Object.create(null) and a throwing Proxy give retry', () => {
    const hostile = new Proxy(
      {},
      {
        get: () => {
          throw new Error('trap');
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
      // A name without the mark is not a sign: a matching name on a foreign class does not make it a refusal.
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
