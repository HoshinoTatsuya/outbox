/**
 * A BullMQ queue, structurally (`Queue#add`): the package does not depend on bullmq, the queue
 * and its connection belong to the caller.
 */
export interface OutboxBullmqQueue {
  add(
    name: string,
    data: unknown,
    options?: { readonly jobId?: string } & Record<string, unknown>,
  ): Promise<unknown>;
}
