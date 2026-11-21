/** Группа типов, за доставкой которых следят (`OutboxStallWatch`). */
export interface OutboxStallGroup {
  /** Типы группы; пустой список — отказ (группа молчала бы всегда). */
  readonly eventTypes: readonly string[];
  /** Ждёт дольше — уведомление `stalled`. */
  readonly lagMs: number;
}
