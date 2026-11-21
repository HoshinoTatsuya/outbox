/** JSON для jsonb-параметра: `undefined`, функция, BigInt, цикл — отказ, а не NULL в NOT NULL. */
export function outboxJson(payload: unknown): string {
  let text: string | undefined;
  try {
    text = JSON.stringify(payload);
  } catch (error) {
    throw new TypeError(`outbox: payload не сериализуется в JSON: ${(error as Error).message}`);
  }
  if (text === undefined) {
    throw new TypeError('outbox: payload не сериализуется в JSON');
  }
  return text;
}
