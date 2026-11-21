/** Несёт ли значение метку `mark` (`true`). Не бросает: Proxy с бросающей ловушкой — «нет». */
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
