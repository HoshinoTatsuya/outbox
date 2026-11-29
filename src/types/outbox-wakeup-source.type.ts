/**
 * A source of relay wakeups (`OutboxRelayDeps.wakeup`): `OutboxWakeup` on
 * `LISTEN` or a custom one (a bus, a test). The callback is called on every wakeup;
 * subscribing returns an unsubscribe.
 */
export interface OutboxWakeupSource {
  subscribe(onWake: () => void): () => void;
}
