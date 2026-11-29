/**
 * Delivery did not fit into `deliveryTimeoutMs`. Always the `retry` verdict, bypassing the
 * caller's classifier: the receiver's silence is not its verdict.
 */
export class OutboxDeliveryTimeoutError extends Error {
  public constructor(
    public readonly eventType: string,
    public readonly timeoutMs: number,
  ) {
    super(`the receiver of event ${eventType} did not answer within ${timeoutMs} ms`);
    this.name = OutboxDeliveryTimeoutError.name;
  }
}
