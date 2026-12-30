# Rust flavor (SQLx, SeaORM, Diesel)

Read with the shared rules in [SKILL.md](../SKILL.md). Use the crate the
project already has. With none, ask before adding one.

## All three

- Rust types for column types:

  | Column | Rust type |
  |---|---|
  | `BIGINT` | `i64` |
  | Timezone-aware timestamp | `chrono::DateTime<Utc>` or `time::OffsetDateTime` |
  | Exact decimal | `rust_decimal::Decimal` or `bigdecimal::BigDecimal` |
  | UUID | `uuid::Uuid`; UUIDv7 from `Uuid::now_v7()` (`uuid` feature `v7`) |

  Each needs the matching feature flag on the database crate. Use the time
  and decimal crates the project already depends on.
- Where the project wraps ids in newtypes, use them for new tables too. Where
  it does not, keep `i64` and do not introduce them unasked.
- SQLite auto-increments only an `INTEGER PRIMARY KEY`; `id BIGINT PRIMARY KEY`
  there stores `NULL` ids. The Rust type stays `i64`.
- A transaction that is dropped without a commit rolls back. Return errors
  with `?` and commit once, at the boundary.

## SQLx

- Prefer the checked macros `query!` and `query_as!`. They verify SQL against
  the schema at compile time, from `DATABASE_URL` or from the offline data
  written by `cargo sqlx prepare`. Commit the `.sqlx` directory and regenerate
  it when a query or the schema changes.
- Every value is a bind parameter (`$1` on PostgreSQL, `?` on MySQL and
  SQLite). For dynamic SQL use `QueryBuilder` with `push_bind`; never
  `format!` a value into the query string.
- Migrations: `sqlx migrate add <name>` creates the file,
  `sqlx::migrate!()` embeds them, and `.run(&pool)` applies them. Never edit
  a migration that has been applied: SQLx rejects one whose content changed.
  Keep the `build.rs` from `sqlx migrate build-script`, or a build after
  adding only a `.sql` file embeds the old set.
- Pool: `PgPoolOptions::new().max_connections(n).max_lifetime(..).idle_timeout(..).acquire_timeout(..)`.
  `test_before_acquire` is the liveness check and is on by default; leave it
  on.
- Transactions: `let mut tx = pool.begin().await?; ...; tx.commit().await?;`.
  Helpers take `&mut PgConnection` (or a generic executor) so they run inside
  the caller's transaction.
- Large reads: `.fetch(...)` returns a stream; `.fetch_all(...)` loads every
  row. Bulk insert: `QueryBuilder::push_values`, or `UNNEST` with array binds
  on PostgreSQL.

## SeaORM

- SeaORM runs on SQLx. Configure the pool through `ConnectOptions`
  (`max_connections`, `idle_timeout`, `max_lifetime`, `acquire_timeout`).
- Migrations live in the project's `migration` crate (`sea-orm-migration`).
  Follow whichever direction the project uses: entities generated from the
  database with `sea-orm-cli generate entity`, or written by hand. Do not
  hand-edit generated entity files.
- Related rows: `find_also_related` / `find_with_related`, or the loader
  (`load_one`, `load_many`) for a batch of parents. Not a query per parent.
- Pagination: `cursor_by(...)` is keyset; `paginate(...)` is `OFFSET`. Use the
  cursor for large tables.
- Bulk: `Entity::insert_many(...)`, `update_many()`, and `delete_many()` with
  a filter.
- Transactions: `db.begin()` then `commit()`, or the `db.transaction(...)`
  closure. Functions take `&impl ConnectionTrait` so they work with either a
  connection or a transaction.
- Row lock: `.lock_exclusive()` on the select.
- Raw SQL: `Statement::from_sql_and_values(backend, sql, values)`. Not
  `Statement::from_string` with a formatted value.

## Diesel

- `schema.rs` is generated: `diesel migration run` rewrites it when
  `diesel.toml` sets `[print_schema] file`, and `diesel print-schema` prints
  it. Do not edit it by hand. Migrations are `up.sql`/`down.sql` pairs from
  `diesel migration generate <name>`; embed them with
  `diesel_migrations::embed_migrations!` when the binary applies them.
- The DSL binds every value. Raw SQL goes through
  `diesel::sql_query("...").bind::<SqlType, _>(value)`.
- Insert structs derive `Insertable`, query structs derive `Queryable` and
  `Selectable`; select with `Model::as_select()` so column order cannot drift.
- Related rows: load the parents, then `Child::belonging_to(&parents)` and
  `.grouped_by(&parents)`. Two queries, not one per parent.
- Bulk insert: `insert_into(table).values(&rows)` with a slice or `Vec`.
- Transactions: `conn.transaction(|conn| { ... })`; row lock with
  `.for_update()` (PostgreSQL and MySQL).
- Pool: `diesel::r2d2::Pool::builder().max_size(n).max_lifetime(..).idle_timeout(..)`.
  `test_on_check_out` is the liveness check and is on by default. With
  `diesel-async`, use the pool the project already has (`bb8`, `deadpool`,
  or `mobc`).

## Tests

Run database tests against the real engine, started by the project's existing
container or test-database setup. With SQLx, `#[sqlx::test]` gives each test
its own database and applies the crate's `migrations` folder to it.
