import type { OutboxWebhookResponse } from './outbox-webhook-response.type';

/**
 * Начало тела ответа вебхука для причины отказа — не больше `maxBytes`. Поток
 * читается до потолка и обрывается (`cancel` освобождает соединение агента):
 * `text()` держал бы в памяти ответ любого размера ради 200 знаков причины.
 * Без потока — `text()`. Отказ чтения — пустая строка: причина — код.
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
    // Обрыв посреди тела: причина — то, что успели прочитать.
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
