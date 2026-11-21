/**
 * Настройка outbox недопустима. Бросается при сборке (`resolveOutboxConfig`),
 * а не на первом проходе: неверное окно перехвата иначе проявилось бы только
 * двойной доставкой под нагрузкой.
 */
export class OutboxConfigError extends Error {
  public constructor(
    /** Имя настройки. */
    public readonly field: string,
    message: string,
  ) {
    super(`outbox: ${field}: ${message}`);
    this.name = OutboxConfigError.name;
  }
}
