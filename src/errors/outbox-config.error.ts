/**
 * An outbox setting is not allowed. Thrown at assembly (`resolveOutboxConfig`),
 * not on the first pass: a wrong reclaim window would otherwise show up only as
 * double delivery under load.
 */
export class OutboxConfigError extends Error {
  public constructor(
    /** Setting name. */
    public readonly field: string,
    message: string,
  ) {
    super(`outbox: ${field}: ${message}`);
    this.name = OutboxConfigError.name;
  }
}
