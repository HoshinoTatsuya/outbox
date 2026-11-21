/**
 * Соединение для `LISTEN` — структурно, как `Client` из pg: выделенное
 * (не из пула: пул отдаёт соединение другим запросам, и подписка ушла бы с
 * ним), уже подключённое.
 */
export interface OutboxListenClient {
  query(text: string): Promise<unknown>;
  on(event: 'notification', listener: (message: { readonly channel: string }) => void): unknown;
  on(event: 'error', listener: (error: Error) => void): unknown;
  on(event: 'end', listener: () => void): unknown;
  end(): Promise<void>;
}
