import { deepFreeze } from '../deep-freeze';

/** Kind of a stalled delivery notice (`OutboxStallWatch`). */
export const OUTBOX_STALL_NOTICE = {
  /** The oldest event of a group waits longer than the threshold (repeated at most every `repeatMs`). */
  stalled: 'stalled',
  /** Delivery of the group resumed after `stalled`. */
  recovered: 'recovered',
  /** The DEAD count grew since the previous notice. */
  deadLetters: 'dead-letters',
  /**
   * The database cleanup horizon is held longer than the threshold (`horizon`): a long
   * transaction of any client; dead versions in the head of the claim index are not
   * removed, every claim gets more expensive.
   */
  horizonHeld: 'horizon-held',
  /** The horizon moves again after `horizon-held`. */
  horizonReleased: 'horizon-released',
  /** A pass over the claim index head costs more than the buffer threshold. */
  claimHeadBloated: 'claim-head-bloated',
  /** The index head is cheap again after `claim-head-bloated`. */
  claimHeadRecovered: 'claim-head-recovered',
} as const;

deepFreeze(OUTBOX_STALL_NOTICE);
