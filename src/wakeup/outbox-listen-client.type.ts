/**
 * A connection for `LISTEN`, structurally like `Client` from pg: a dedicated one
 * (not from a pool: a pool hands the connection to other queries, and the subscription would go away with
 * it), already connected.
 */
export interface OutboxListenClient {
  query(text: string): Promise<unknown>;
  on(event: 'notification', listener: (message: { readonly channel: string }) => void): unknown;
  on(event: 'error', listener: (error: Error) => void): unknown;
  on(event: 'end', listener: () => void): unknown;
  end(): Promise<void>;
}
