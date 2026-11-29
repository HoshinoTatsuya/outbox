/** JSON for a jsonb parameter: `undefined`, a function, BigInt, a cycle are refused, not NULL into NOT NULL. */
export function outboxJson(payload: unknown): string {
  let text: string | undefined;
  try {
    text = JSON.stringify(payload);
  } catch (error) {
    throw new TypeError(`outbox: payload cannot be serialised to JSON: ${(error as Error).message}`);
  }
  if (text === undefined) {
    throw new TypeError('outbox: payload cannot be serialised to JSON');
  }
  return text;
}
