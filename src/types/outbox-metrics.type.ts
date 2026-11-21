import type { OutboxBacklogStatus } from './outbox-backlog-status.type';
import type { OutboxCoalescingStage } from './outbox-coalescing-stage.type';
import type { OutboxDeliveryResult } from './outbox-delivery-result.type';
import type { OutboxHorizon } from './outbox-horizon.type';
import type { OutboxMarkOperation } from './outbox-mark-operation.type';

/**
 * Порт метрик. Адаптер (prom-client и т. п.) пишет вызывающий: имена рядов —
 * его. Методы опций необязательны.
 */
export interface OutboxMetrics {
  /** Исход доставки одного события. */
  delivered(eventType: string, result: OutboxDeliveryResult): void;
  /** Число событий в статусе. */
  backlog(status: OutboxBacklogStatus, count: number): void;
  /** Сколько ждёт старейшее PENDING, секунды; `group` — группа типов (`OutboxStallWatch`). */
  oldestPendingAge(seconds: number, group?: string): void;
  /**
   * Сбор backlog'а прошёл (unix, секунды); до первого — момент старта. Без
   * отметки отказ сбора оставлял бы ряды выше на последнем значении, и
   * правила застоя читали бы застывшую цифру.
   */
  collected(unixSeconds: number): void;
  /** События слились (опция `coalescing`). */
  coalesced?(stage: OutboxCoalescingStage, count: number): void;
  /**
   * Отметки прохода, не нашедшие строку в своём захвате: строку перехватили
   * (проход длиннее окна перехвата) или отметили раньше. Ненулевой ряд —
   * повод проверить окно перехвата.
   */
  staleMarks?(operation: OutboxMarkOperation, count: number): void;
  /**
   * Итог запуска прунинга: удалено и упёрся ли запуск в потолок
   * (`pruneBatchSize × pruneMaxBatchesPerRun`), оставив доставленные старше
   * ретеншна. Упор раз за разом — прунинг не успевает, таблица растёт.
   */
  pruned?(deleted: number, capped: boolean): void;
  /**
   * Горизонт очистки базы и цена головы индекса захвата — на каждом сборе
   * backlog'а, если метод задан (или задан `horizon` у наблюдения за застоем).
   */
  horizon?(horizon: OutboxHorizon): void;
}
