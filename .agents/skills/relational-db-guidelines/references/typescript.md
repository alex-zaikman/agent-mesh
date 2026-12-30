# TypeScript flavor (Prisma, Drizzle, Kysely)

Read with the shared rules in [SKILL.md](../SKILL.md). Use the tool the project
already has. With none, ask before adding one.

## All three

- `BIGINT` and `NUMERIC` do not fit a JavaScript `number`. Keep ids as
  `bigint` or string and money as a decimal type or string end to end; never
  pass either through `Number()` or `parseFloat()`. `JSON.stringify` throws on
  a `bigint`, so serialize ids as strings at the API boundary.
- UUIDv7 comes from Prisma's `@default(uuid(7))`, from a `uuidv7()` column
  default on PostgreSQL 18 or later, or from a UUID library the project
  already has (ask before adding one). Never from a hand-written function.
- SQLite auto-increments only an `INTEGER PRIMARY KEY`; a `BIGINT` key there
  gets no generated ids.
- The `sql` and `$queryRaw` tagged templates turn interpolated values into
  bound parameters. Their `raw`/`unsafe` variants do not: never pass
  request input to one.

## Prisma

- Schema changes go through `prisma migrate dev` locally, and the generated
  SQL is committed. Deploys run `prisma migrate deploy`. `prisma db push` and
  `prisma migrate reset` are for a local database only.
- The schema language has no `CHECK` constraint. Create the migration with
  `prisma migrate dev --create-only`, add the `CHECK` to the SQL by hand, then
  apply it.
- Types: `BigInt @id @default(autoincrement())`; `Decimal @db.Decimal(p, s)`
  for money; on PostgreSQL `DateTime @db.Timestamptz(3)`, because a plain
  `DateTime` maps to a timestamp without time zone.
- Set `onDelete: Restrict` (or `Cascade`) on the `@relation`.
- Avoid N+1 with `include` or a nested `select`; project with `select` rather
  than loading whole rows.
- Paginate with `cursor` + `skip: 1` + `take`, ordered by a unique field, and
  cap `take`. The cursor row is included unless it is skipped.
- Bulk writes: `createMany`, `updateMany`, `deleteMany`.
- Multi-statement writes: `prisma.$transaction(async (tx) => { ... })`, using
  `tx` for every query inside. No network calls inside it.
- Raw SQL: `prisma.$queryRaw` and `prisma.$executeRaw` as tagged templates.
  Not `$queryRawUnsafe` or `$executeRawUnsafe` with any dynamic value.
- Create one `PrismaClient` per process. Pool size: through Prisma 6, the
  URL's `connection_limit`; from Prisma 7, the driver adapter's own pool
  options (`max` for `pg`).

## Drizzle

- Schema changes: edit the schema file, run `drizzle-kit generate`, read the
  SQL it wrote, and apply with `drizzle-kit migrate`. `drizzle-kit push` applies
  a diff with no reviewed migration file. Against anything but a local
  database it is an ask-first step, even where push is the project's deploy
  flow.
- Types (PostgreSQL): `bigint({ mode: "bigint" }).primaryKey().generatedAlwaysAsIdentity()`;
  `timestamp({ withTimezone: true })`; `numeric({ precision, scale })`, which
  reads back as a string.
- Declare `check(...)`, `unique(...)`, and `index(...)` in the table's third
  argument, and `{ onDelete: "restrict" }` on `.references()`.
- Load related rows with the relational query API
  (`db.query.<table>.findMany({ with: { ... } })`) or an explicit join, not a
  query per parent row.
- Bulk insert: `db.insert(table).values([...])`. Paginate with the keyset
  query in [examples.md](examples.md); Drizzle has no cursor helper.
- `db.transaction(async (tx) => { ... })`; row lock with `.for("update")`.
- The `sql` template binds its interpolated values. `sql.raw()` does not.

## Kysely

- Kysely is a typed query builder, not an ORM: it has no models and no schema
  diffing. Keep the `Database` interface in step with the migrations,
  generated from the database where the project already does so.
- Migrations are written by hand with the schema builder and run through
  Kysely's `Migrator`.
- Bulk insert: `insertInto(table).values([...])`. Paginate with the keyset
  query in [examples.md](examples.md).
- `db.transaction().execute(async (trx) => { ... })`; row lock with
  `.forUpdate()`; large reads with `.stream()`, which on PostgreSQL needs
  the `pg-cursor` constructor passed as `cursor` in the dialect config.
- The `sql` template binds its interpolated values. `sql.raw()`, `sql.lit()`,
  and `sql.ref()` with request input do not: they are injection points.

## Connections

Drizzle and Kysely use the driver's pool. With node-postgres (`pg`):

- One `Pool` per process, built from the runtime URL, with `max` set from the
  connection budget and `idleTimeoutMillis` below the proxy idle timeout.
- `pg` has no check-on-borrow option. Attach an `error` listener to the pool
  so a dropped idle connection does not crash the process, and let the pool
  replace it.
- By default `pg` returns `BIGINT` and `NUMERIC` columns as strings. Keep
  that; do not install a type parser that converts them to `number`.

## Tests

Run database tests against the real engine, started by the project's existing
container or test-database setup. Build its schema with the same migrations
that deploy (`prisma migrate deploy`, `drizzle-kit migrate`, Kysely's
`Migrator`), not with `push`.
