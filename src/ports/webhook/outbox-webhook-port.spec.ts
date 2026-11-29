import { createServer, type IncomingHttpHeaders, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';

import { OUTBOX_STATUS } from '../../constants/outbox-status.constant';
import { OutboxDeliveryDeferredError } from '../../errors/outbox-delivery-deferred.error';
import { OutboxDeliveryRejectedError } from '../../errors/outbox-delivery-rejected.error';
import type { OutboxDelivery } from '../../types/outbox-delivery.type';
import { outboxWebhookPort } from './outbox-webhook-port';

const TRACEPARENT = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01';
const delivery: OutboxDelivery = {
  eventType: 'order.created',
  aggregateType: 'order',
  aggregateId: '42',
  payload: { n: 1 },
  messages: [
    {
      id: 'e-1',
      aggregateType: 'order',
      aggregateId: '42',
      eventType: 'order.created',
      payload: { n: 1 },
      status: OUTBOX_STATUS.dispatching,
      attempts: 0,
      maxAttempts: 10,
      nextAttemptAt: new Date(0),
      claimedAt: new Date(0),
      claimedBy: 't',
      publishedAt: null,
      lastError: null,
      createdAt: new Date(0),
      headers: { traceparent: TRACEPARENT },
    },
  ],
  headers: { traceparent: TRACEPARENT },
  traceparent: TRACEPARENT,
};

/** The webhook against a real HTTP server on loopback and the global fetch. */
describe('outboxWebhookPort', () => {
  let server: Server;
  let url: string;
  let reply: { status: number; body: string };
  let received: Array<{ headers: IncomingHttpHeaders; body: string }>;

  beforeAll(async () => {
    server = createServer((request, response) => {
      let body = '';
      request.on('data', (chunk: Buffer) => {
        body += chunk.toString('utf8');
      });
      request.on('end', () => {
        received.push({ headers: request.headers, body });
        response.writeHead(reply.status, { 'content-type': 'text/plain' });
        response.end(reply.body);
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/hook`;
  });

  afterAll(async () => {
    await new Promise((resolve) => server.close(resolve));
  });

  beforeEach(() => {
    received = [];
    reply = { status: 204, body: '' };
  });

  const deliver = (options: Partial<Parameters<typeof outboxWebhookPort>[0]> = {}) =>
    outboxWebhookPort({ fetch, url, ...options })(delivery, { signal: new AbortController().signal });

  it('2xx: POST JSON with Idempotency-Key = the event id and traceparent; custom headers see the body', async () => {
    await deliver({ headers: (_delivery, body) => ({ 'x-signature': `len-${body.length}` }) });

    const [request] = received;
    expect(JSON.parse(request?.body ?? '')).toEqual({
      id: 'e-1',
      eventType: 'order.created',
      aggregateType: 'order',
      aggregateId: '42',
      payload: { n: 1 },
    });
    expect(request?.headers).toMatchObject({
      'content-type': 'application/json',
      'idempotency-key': 'e-1',
      traceparent: TRACEPARENT,
      'x-signature': `len-${request?.body.length}`,
    });
  });

  it.each([
    [429, OutboxDeliveryDeferredError],
    [503, OutboxDeliveryDeferredError],
    [400, OutboxDeliveryRejectedError],
    [404, OutboxDeliveryRejectedError],
    [409, OutboxDeliveryRejectedError],
    [408, Error],
    [425, Error],
    [500, Error],
  ])('answer %i gives %p with the status code and the body in the reason', async (status, kind) => {
    reply = { status, body: 'details'.repeat(50) };

    const error = await deliver().then(
      () => null,
      (failure: unknown) => failure,
    );

    expect(error).toBeInstanceOf(kind);
    expect((error as Error).constructor).toBe(kind);
    expect((error as Error).message).toBe(
      `webhook answered ${status}: ${'details'.repeat(50).slice(0, 200)}`,
    );
  });

  it('409 with conflictIsDelivered is delivered', async () => {
    reply = { status: 409, body: 'already' };

    await expect(deliver({ conflictIsDelivered: true })).resolves.toBeUndefined();
  });

  it('custom headers in another case replace the defaults instead of being joined with them ("k, mine")', async () => {
    await deliver({
      headers: () => ({ 'Idempotency-Key': 'mine', 'Content-Type': 'application/cloudevents+json' }),
    });

    expect({
      key: received[0]?.headers['idempotency-key'],
      type: received[0]?.headers['content-type'],
    }).toEqual({ key: 'mine', type: 'application/cloudevents+json' });
  });

  it('the answer body is read up to the ceiling: a huge answer is not held in memory entirely, the reason is the start of the body', async () => {
    const chunk = new TextEncoder().encode('x'.repeat(1_024));
    let pulled = 0;
    let cancelled = false;
    const huge = new ReadableStream<Uint8Array>({
      pull: (controller) => {
        pulled += 1;
        controller.enqueue(chunk);
      },
      cancel: () => {
        cancelled = true;
      },
    });
    const port = outboxWebhookPort({
      url,
      fetch: async () => ({
        status: 500,
        headers: { get: () => null },
        body: huge,
        text: async () => {
          throw new Error('text() must not be called for a streamed body');
        },
      }),
    });

    const error = await port(delivery, { signal: new AbortController().signal }).then(
      () => null,
      (failure: unknown) => failure,
    );

    expect({
      message: (error as Error).message,
      cancelled,
      boundedReads: pulled < 64,
    }).toEqual({ message: `webhook answered 500: ${'x'.repeat(200)}`, cancelled: true, boundedReads: true });
  });
});
