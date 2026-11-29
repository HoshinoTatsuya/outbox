/**
 * The relay is stopping and the stop deadline expired: delivery interrupted. The event
 * goes back to PENDING WITHOUT spending an attempt and without a type pause: the next
 * process delivers it, not a reclaim through the window.
 */
export class OutboxRelayStoppingError extends Error {
  public constructor(deadlineMs: number) {
    super(`relay stopping: stop deadline of ${deadlineMs} ms expired, delivery interrupted`);
    this.name = OutboxRelayStoppingError.name;
  }
}
