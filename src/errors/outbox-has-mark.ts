/** Whether the value carries the `mark` mark (`true`). Does not throw: a Proxy with a throwing trap means "no". */
export const outboxHasMark = (value: unknown, mark: symbol): boolean => {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  try {
    return (value as Record<symbol, unknown>)[mark] === true;
  } catch {
    return false;
  }
};
