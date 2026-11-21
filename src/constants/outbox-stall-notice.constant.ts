import { deepFreeze } from '../deep-freeze';

/** Вид уведомления о застрявшей доставке (`OutboxStallWatch`). */
export const OUTBOX_STALL_NOTICE = {
  /** Старейшее событие группы ждёт дольше порога (повтор — не чаще `repeatMs`). */
  stalled: 'stalled',
  /** Доставка группы возобновилась после `stalled`. */
  recovered: 'recovered',
  /** Число DEAD выросло с прошлого уведомления. */
  deadLetters: 'dead-letters',
  /**
   * Горизонт очистки базы держится дольше порога (`horizon`): длинная
   * транзакция любого клиента — мёртвые версии в голове индекса захвата не
   * убираются, каждый захват дорожает.
   */
  horizonHeld: 'horizon-held',
  /** Горизонт снова двигается после `horizon-held`. */
  horizonReleased: 'horizon-released',
  /** Проход головы индекса захвата дороже порога буферов. */
  claimHeadBloated: 'claim-head-bloated',
  /** Голова индекса снова дешёвая после `claim-head-bloated`. */
  claimHeadRecovered: 'claim-head-recovered',
} as const;

deepFreeze(OUTBOX_STALL_NOTICE);
