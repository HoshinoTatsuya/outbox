/**
 * An error by SHAPE, not `instanceof Error`: an error from another context (vm,
 * a test loader, a worker) does not inherit this context's `Error`, but its internal
 * slot is the same: `Object.prototype.toString` gives `[object Error]`.
 * May throw (a Proxy with a throwing trap): the caller catches.
 */
export const isErrorShaped = (
  value: unknown,
): value is { readonly message: unknown; readonly name: unknown } =>
  value instanceof Error || Object.prototype.toString.call(value) === '[object Error]';
