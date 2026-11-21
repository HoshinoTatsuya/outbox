import { outboxErrorText } from '../errors/outbox-error-text';
import type { OutboxLogger } from '../types/outbox-logger.type';
import type { OutboxMetrics } from '../types/outbox-metrics.type';

/**
 * Порт метрик, чей бросок не меняет судьбу события. Адаптер prom-client бросает
 * на незарегистрированной метке; вызов внутри прохода оборвал бы его до
 * отметок — пачка ушла бы получателю повторно через окно перехвата, и так по
 * кругу (livelock), а в обслуживании, вызванном из таймера, — уронил бы процесс.
 * Отказ каждого метода печатается один раз: метрика, сломанная на каждом
 * вызове, иначе утопила бы журнал. Текст отказа — `outboxErrorText`, который
 * не бросает: бросок НЕ ошибки (`Object.create(null)`) иначе вылетал бы из
 * самой обёртки.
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
            `[outbox] метрика ${name} бросила: ${outboxErrorText(error)} — ` +
              'доставка не меняется; следующие отказы этой метрики не печатаются',
          );
        }
      }
    };
  const { coalesced, staleMarks, pruned, horizon } = metrics;
  // bind сохраняет сигнатуры, а вызов через ...args — число аргументов.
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
