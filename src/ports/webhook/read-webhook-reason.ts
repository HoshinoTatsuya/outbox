import type { OutboxWebhookResponse } from './outbox-webhook-response.type';

/**
 * The start of the webhook answer body for the failure reason, at most `maxBytes`. The stream
 * is read up to the ceiling and cut off (`cancel` frees the agent's connection):
 * `text()` would hold an answer of any size in memory for the sake of 200 characters of reason.
 * Without a stream, `text()`. A read failure gives an empty string: the reason is the status code.
 */
export const readWebhookReason = async (
  response: OutboxWebhookResponse,
  maxBytes: number,
): Promise<string> => {
  const stream = response.body;
  if (stream === undefined || stream === null) {
    return await response.text().catch(() => '');
  }
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    while (size < maxBytes) {
      const { done, value } = await reader.read();
      if (done) {
        break;
      }
      chunks.push(value);
      size += value.byteLength;
    }
  } catch {
    // Cut off in the middle of the body: the reason is what was read so far.
  } finally {
    await reader.cancel().catch(() => undefined);
  }
  const bytes = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(bytes.subarray(0, maxBytes));
};
