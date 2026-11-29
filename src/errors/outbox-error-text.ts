import { isErrorShaped } from './is-error-shaped';
import { outboxValueText } from './outbox-value-text';

/**
 * Failure text for the log and `last_error`: the error `message`, without it the name;
 * a string as is; any other value (an RPC client answer, an object with a code) as
 * JSON: `String(object)` would give "[object Object]", and the failure reason would be lost
 * together with the status it is later triaged by. What cannot be serialised
 * (a cycle, BigInt) goes as a string, and what cannot even be turned into a string (an object without a
 * prototype, a throwing Proxy) as a tag or a constant. Does not throw: the text
 * is built inside failure handling.
 */
export const outboxErrorText = (error: unknown): string => {
  try {
    if (isErrorShaped(error)) {
      const { message, name } = error;
      if (typeof message === 'string' && message !== '') {
        return message;
      }
      return outboxValueText(name);
    }
    if (typeof error === 'string') {
      return error;
    }
    if (error !== null && typeof error === 'object') {
      try {
        const json = JSON.stringify(error);
        if (json !== undefined) {
          return json;
        }
      } catch {
        // A cycle, BigInt, a throwing toJSON: below, as a string.
      }
    }
    return outboxValueText(error);
  } catch {
    // A Proxy that throws on the shape check or on reading fields.
    return '[value cannot be converted to a string]';
  }
};
