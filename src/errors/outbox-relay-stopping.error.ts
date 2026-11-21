/**
 * Релей останавливается и дедлайн остановки истёк: доставка прервана. Событие
 * возвращается в PENDING БЕЗ траты попытки и без паузы типа — его доставит
 * следующий процесс, а не перехват через окно.
 */
export class OutboxRelayStoppingError extends Error {
  public constructor(deadlineMs: number) {
    super(`релей останавливается: дедлайн остановки ${deadlineMs} мс истёк, доставка прервана`);
    this.name = OutboxRelayStoppingError.name;
  }
}
