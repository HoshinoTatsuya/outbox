/**
 * Источник пробуждений релея (`OutboxRelayDeps.wakeup`): `OutboxWakeup` на
 * `LISTEN` или свой (шина, тест). Колбэк зовётся на каждое пробуждение;
 * подписка возвращает отписку.
 */
export interface OutboxWakeupSource {
  subscribe(onWake: () => void): () => void;
}
