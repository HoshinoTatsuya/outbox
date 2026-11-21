/**
 * Очередь BullMQ — структурно (`Queue#add`): пакет не зависит от bullmq, очередь
 * и её соединение — у вызывающего.
 */
export interface OutboxBullmqQueue {
  add(
    name: string,
    data: unknown,
    options?: { readonly jobId?: string } & Record<string, unknown>,
  ): Promise<unknown>;
}
