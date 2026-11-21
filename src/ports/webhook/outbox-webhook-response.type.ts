/** Ответ `fetch` — то, что порту нужно от него. */
export interface OutboxWebhookResponse {
  readonly status: number;
  readonly headers: { get(name: string): string | null };
  /**
   * Тело потоком (у `fetch` — `ReadableStream`): есть — читается до потолка
   * и обрывается, нет — `text()` целиком.
   */
  readonly body?: ReadableStream<Uint8Array> | null;
  text(): Promise<string>;
}
