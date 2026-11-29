import type { OutboxDelivery } from './outbox-delivery.type';

/**
 * A delivery wrapper (`OutboxRelayDeps.around`): continue the event's trace
 * (`delivery.traceparent` is the parent), set the logger context and so on.
 * It must call `deliver` exactly once and return its outcome: a swallowed
 * failure is still counted as a failure by the relay, and an uncalled delivery is a failure.
 */
export type OutboxAroundDelivery = (delivery: OutboxDelivery, deliver: () => Promise<void>) => Promise<void>;
