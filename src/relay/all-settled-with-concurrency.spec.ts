import { allSettledWithConcurrency } from './all-settled-with-concurrency';

describe('allSettledWithConcurrency', () => {
  it('исходы — в порядке входа; отказ не останавливает остальные', async () => {
    const results = await allSettledWithConcurrency([3, 1, 2, 0], 2, async (n) => {
      await new Promise((resolve) => setTimeout(resolve, n * 5));
      if (n === 2) {
        throw new Error('два');
      }
      return n * 10;
    });

    expect(results.map((r) => (r.status === 'fulfilled' ? r.value : (r.reason as Error).message))).toEqual([
      30,
      10,
      'два',
      0,
    ]);
  });

  it('скользящее окно: в полёте не больше limit, место освобождается сразу (медленная задача не держит остальные)', async () => {
    let inFlight = 0;
    let peak = 0;
    const finished: number[] = [];
    let releaseSlow: () => void = () => undefined;
    const slow = new Promise<void>((resolve) => {
      releaseSlow = resolve;
    });

    const run = allSettledWithConcurrency([0, 1, 2, 3, 4], 2, async (n) => {
      inFlight += 1;
      peak = Math.max(peak, inFlight);
      if (n === 0) {
        await slow;
      } else {
        await new Promise((resolve) => setImmediate(resolve));
      }
      inFlight -= 1;
      finished.push(n);
    });
    for (let i = 0; i < 20; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const beforeSlow = [...finished];
    releaseSlow();
    await run;

    expect({ peak, beforeSlow }).toEqual({ peak: 2, beforeSlow: [1, 2, 3, 4] });
  });

  it('пустой вход — без вызовов', async () => {
    const fn = jest.fn(async () => 1);

    await expect(allSettledWithConcurrency([], 5, fn)).resolves.toEqual([]);
    expect(fn).not.toHaveBeenCalled();
  });
});
