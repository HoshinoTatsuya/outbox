# Security policy

outbox delivers events written in a transaction. A vulnerability is an event delivered although its
transaction did not commit, a message that the inbox treats as processed when it was not (or as
new when it was), an option or name that reaches SQL as text, or a payload that leaks into logs or
error messages.

## Reporting

Please report vulnerabilities privately through GitHub: the **Security** tab of this repository,
**Report a vulnerability** (a private security advisory). Do not open a public issue or pull request
for a delivery, deduplication or SQL problem.

A useful report says which version, which entry point (store, relay, inbox, coalescing, dead
letters), the drizzle-orm or pg version, the Postgres version, and the smallest scenario that shows
it. A failing spec against a real Postgres (`scripts/with-postgres.sh`) is the fastest way to show
it.

## What to expect

- An acknowledgement within 7 days.
- A fix, or an explanation of why the behaviour is intended, within 30 days of the acknowledgement;
  a limit the README documents is not a vulnerability unless the report shows the documentation is
  wrong.
- A release with a CHANGELOG entry that credits the reporter, unless they ask not to be named, and a
  published advisory once the fixed version is on npm.

## Supported versions

Only the latest release on npm gets fixes. The package is pre-1.0, so a fix may come in a minor
version that changes the API; such a version has a **Migration** section in the CHANGELOG.
