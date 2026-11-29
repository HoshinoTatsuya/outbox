/**
 * Jest resolver of the drizzle-orm 1.0 run (jest.drizzle-1.config.js): `drizzle-orm` and its subpaths
 * are resolved from this workspace package, everything else as usual. A root pnpm alias would not do:
 * a peer of a package under an alias resolves to the root copy.
 *
 * Requests from inside drizzle-orm are relative (or `pg`, which resolves next to it), so the whole
 * graph the code under test loads is drizzle 1.0; `src/drizzle-line.spec.ts` asserts it.
 */
const DRIZZLE = /^drizzle-orm(\/.*)?$/;

module.exports = (request, options) =>
  DRIZZLE.test(request)
    ? options.defaultResolver(request, { ...options, basedir: __dirname })
    : options.defaultResolver(request, options);
