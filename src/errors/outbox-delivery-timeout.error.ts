/**
 * Доставка не уложилась в `deliveryTimeoutMs`. Всегда вердикт `retry`, мимо
 * классификатора вызывающего: молчание получателя — не его приговор.
 */
export class OutboxDeliveryTimeoutError extends Error {
  public constructor(
    public readonly eventType: string,
    public readonly timeoutMs: number,
  ) {
    super(`получатель события ${eventType} не ответил за ${timeoutMs} мс`);
    this.name = OutboxDeliveryTimeoutError.name;
  }
}
