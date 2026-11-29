import { outboxErrorText } from '../errors/outbox-error-text';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';

/**
 * A metrics port whose throw does not change the fate of an event. The prom-client adapter throws
 * on an unregistered label; a call inside a pass would cut it off before the
 * marks, and the batch would go to the receiver again through the reclaim window, and so
 * on in a loop (livelock); in maintenance called from a timer it would crash the process.
 * The failure of each method is printed once: a metric broken on every
 * call would otherwise drown the log. The failure text is `outboxErrorText`, which
 * does not throw: a throw of a NON-error (`Object.create(null)`) would otherwise escape from
 * the wrapper itself.
 */
export function safeOutboxMetrics(
  metrics: OutboxMetrics | undefined,
  logger: OutboxLogger,
): OutboxMetrics | undefined {
  if (metrics === undefined) {
    return undefined;
  }
  const reported = new Set<string>();
  const guard =
    <A extends unknown[]>(name: string, call: (...args: A) => void) =>
    (...args: A): void => {
      try {
        call(...args);
      } catch (error) {
        if (!reported.has(name)) {
          reported.add(name);
          logger.warn(
            `[outbox] metric ${name} threw: ${outboxErrorText(error)}; ` +
              'delivery is not affected; further failures of this metric are not printed',
          );
        }
      }
    };
  const { coalesced, staleMarks, pruned, horizon } = metrics;
  // bind keeps the signatures, while a call through ...args keeps the argument count.
  return {
    delivered: guard('delivered', metrics.delivered.bind(metrics)),
    backlog: guard('backlog', metrics.backlog.bind(metrics)),
    oldestPendingAge: guard('oldestPendingAge', metrics.oldestPendingAge.bind(metrics)),
    collected: guard('collected', metrics.collected.bind(metrics)),
    ...(coalesced === undefined ? {} : { coalesced: guard('coalesced', coalesced.bind(metrics)) }),
    ...(staleMarks === undefined ? {} : { staleMarks: guard('staleMarks', staleMarks.bind(metrics)) }),
    ...(pruned === undefined ? {} : { pruned: guard('pruned', pruned.bind(metrics)) }),
    ...(horizon === undefined ? {} : { horizon: guard('horizon', horizon.bind(metrics)) }),
  };
}
