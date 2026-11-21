/**
 * Ошибка по ФОРМЕ, а не `instanceof Error`: ошибка из другого контекста (vm,
 * загрузчик тестов, worker) не наследует `Error` этого контекста, а внутренний
 * слот у неё тот же — `Object.prototype.toString` даёт `[object Error]`.
 * Может бросить (Proxy с бросающей ловушкой) — вызывающий ловит.
 */
export const isErrorShaped = (
  value: unknown,
): value is { readonly message: unknown; readonly name: unknown } =>
  value instanceof Error || Object.prototype.toString.call(value) === '[object Error]';
