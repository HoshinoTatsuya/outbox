/** What the delivery gets as the second argument. */
export interface OutboxDeliveryContext {
  /**
   * Fires at the `deliveryTimeoutMs` ceiling: the request should be aborted. The relay
   * does NOT wait for the delivery after the ceiling, so an ignored signal does not hold
   * the pass; it only leaves the request hanging at the receiver.
   */
  readonly signal: AbortSignal;
}
