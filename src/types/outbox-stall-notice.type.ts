import type { OUTBOX_STALL_NOTICE } from '../constants/outbox-stall-notice.constant';
import type { OutboxHorizon } from './outbox-horizon.type';

/** An `OutboxStallWatch` notice: the text and the channel belong to the caller. */
export type OutboxStallNotice =
  | {
      readonly kind: typeof OUTBOX_STALL_NOTICE.stalled;
      readonly group: string;
      /**
       * How long the oldest event of the group has been waiting; `NaN` means the wait time could not
       * be determined (`±infinity` in a time column): that is a stall too.
       */
      readonly lagMs: number;
      /** A reminder about the same episode. */
      readonly repeat: boolean;
      /** PENDING of the whole table. */
      readonly pending: number;
      /** PENDING of this group; `null` means a snapshot without `pendingByGroup` (assembled by hand). */
      readonly groupPending: number | null;
    }
  | {
      readonly kind: typeof OUTBOX_STALL_NOTICE.recovered;
      readonly group: string;
      /** PENDING of the whole table. */
      readonly pending: number;
      /** PENDING of this group; `null` means a snapshot without `pendingByGroup`. */
      readonly groupPending: number | null;
    }
  | { readonly kind: typeof OUTBOX_STALL_NOTICE.deadLetters; readonly added: number; readonly total: number }
  | {
      readonly kind: typeof OUTBOX_STALL_NOTICE.horizonHeld;
      readonly xminAgeMs: number | null;
      readonly xminAgeXids: number | null;
      readonly holder: OutboxHorizon['holder'];
      readonly repeat: boolean;
    }
  | { readonly kind: typeof OUTBOX_STALL_NOTICE.horizonReleased }
  | {
      readonly kind: typeof OUTBOX_STALL_NOTICE.claimHeadBloated;
      readonly buffers: number;
      readonly repeat: boolean;
    }
  | { readonly kind: typeof OUTBOX_STALL_NOTICE.claimHeadRecovered; readonly buffers: number };
