/** A `fetch` answer: what the port needs from it. */
export interface OutboxWebhookResponse {
  readonly status: number;
  readonly headers: { get(name: string): string | null };
  /**
   * The body as a stream (for `fetch`, a `ReadableStream`): if present, it is read up to the ceiling
   * and cut off; if not, `text()` as a whole.
   */
  readonly body?: ReadableStream<Uint8Array> | null;
  text(): Promise<string>;
}
