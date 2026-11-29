import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

/**
 * Code in the README is only quotes of `examples/*.ts` files, and those pass typecheck
 * against the real API (`tsconfig.examples.json`, part of `pnpm typecheck`).
 * A ```ts block without the `<!-- example: examples/<file>.ts -->` marker before it is a violation:
 * nobody compiles it, and it will be the first to drift from the API.
 */
const ROOT = join(__dirname, '..');
const EXAMPLES = readdirSync(join(ROOT, 'examples'))
  .filter((name) => name.endsWith('.ts'))
  .map((name) => `examples/${name}`)
  .sort();

describe.each(['README.md', 'README.ru.md'])('code examples in %s', (readme) => {
  const text = readFileSync(join(ROOT, readme), 'utf8');
  const blocks = [...text.matchAll(/(?:<!-- example: (examples\/[\w.-]+\.ts) -->\n)?```ts\n([\s\S]*?)```/g)];

  it('the sample did not degenerate: examples exist and the README quotes them', () => {
    expect(EXAMPLES.length).toBeGreaterThanOrEqual(3);
    expect(blocks.length).toBeGreaterThanOrEqual(EXAMPLES.length);
  });

  it('every ```ts block is a quote of a file from examples/', () => {
    expect(blocks.filter((block) => block[1] === undefined).map((block) => block[2]?.slice(0, 80))).toEqual(
      [],
    );
  });

  it('every file in examples/ is quoted', () => {
    expect([...new Set(blocks.map((block) => block[1]))].sort()).toEqual(EXAMPLES);
  });

  it('the quote matches the file character for character', () => {
    for (const [, file, code] of blocks) {
      expect({ file, code }).toEqual({ file, code: readFileSync(join(ROOT, file as string), 'utf8') });
    }
  });
});
