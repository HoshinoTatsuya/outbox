import type { OUTBOX_STALL_NOTICE } from '../constants/outbox-stall-notice.constant';
import type { OutboxHorizon } from './outbox-horizon.type';

/** Уведомление `OutboxStallWatch`: текст и канал — у вызывающего. */
export type OutboxStallNotice =
  | {
      readonly kind: typeof OUTBOX_STALL_NOTICE.stalled;
      readonly group: string;
      /**
       * Сколько ждёт старейшее событие группы; `NaN` — время ожидания не
       * определилось (`±infinity` в колонке времени): это тоже застой.
       */
      readonly lagMs: number;
      /** Напоминание о том же эпизоде. */
      readonly repeat: boolean;
      /** PENDING всей таблицы. */
      readonly pending: number;
      /** PENDING этой группы; `null` — снимок без `pendingByGroup` (собран вручную). */
      readonly groupPending: number | null;
    }
  | {
      readonly kind: typeof OUTBOX_STALL_NOTICE.recovered;
      readonly group: string;
      /** PENDING всей таблицы. */
      readonly pending: number;
      /** PENDING этой группы; `null` — снимок без `pendingByGroup`. */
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
