# Python flavor (SQLAlchemy 2.x, Alembic)

Read with the shared rules in [SKILL.md](../SKILL.md). Where the project pins
an older SQLAlchemy or uses another ORM, follow the project.

## Models

- Use the 2.x typed declarative style: a `DeclarativeBase` subclass,
  `Mapped[...]` annotations, and `mapped_column()`. Do not add legacy
  `Column(...)` attributes or `session.query()` to a 2.x codebase.
- Set the constraint-naming convention once, on the base's
  `MetaData(naming_convention=...)`. Alembic needs stable names to drop or
  alter a constraint later.
- Column types:

  | Need | Type |
  |---|---|
  | Primary key | `BigInteger` with `Identity()` |
  | Public or client-generated id | `Uuid`, value from `uuid.uuid7()` |
  | Timestamp | `DateTime(timezone=True)` |
  | Money | `Numeric(precision, scale)`, mapped to `Decimal` |
  | Enumerated value | `String(n)` plus a `CheckConstraint` |

- `uuid.uuid7()` needs Python 3.14. Below that, use a UUIDv7 library the
  project already has, or ask before adding one. Never hand-write the
  generator.
- `DateTime(timezone=True)` is honoured only by engines with a timezone-aware
  type, such as PostgreSQL. SQLite and MySQL `DATETIME` drop the offset
  without converting and return naive values: there, convert to UTC before
  writing and re-attach UTC on read in one `TypeDecorator`.
- SQLite stores `Numeric` as a float. Where SQLite holds money, use integer
  minor units.
- SQLite auto-increments only an `INTEGER PRIMARY KEY`. When the same models
  must also run on SQLite, declare the key as
  `BigInteger().with_variant(Integer, "sqlite")`.
- Give `created_at` a `server_default=func.now()` so rows written outside the
  ORM get a value too. Event and business times get no default.
- Set `ondelete="RESTRICT"` (or `"CASCADE"`) on the `ForeignKey` itself. An
  ORM `cascade=` setting does not create the database rule.

## Engine and sessions

- Build one engine per process from the runtime URL:
  `create_engine(url, pool_pre_ping=True, pool_recycle=<seconds>, pool_size=..., max_overflow=...)`.
  A process can open `pool_size + max_overflow` connections; budget with that
  sum, not `pool_size` alone.
- Log the URL only through `url.render_as_string(hide_password=True)`.
- Scope a session to the request or job and let the boundary own the
  transaction: `with Session(engine) as session, session.begin(): ...`.
  Helpers take the session as an argument and never commit.
- Async: `create_async_engine` and `async_sessionmaker(expire_on_commit=False)`.
  Implicit lazy loading does not work under asyncio; every relationship a
  caller touches must be eager-loaded.

## Queries

- Build statements with `select()`, `insert()`, `update()`, `delete()` and run
  them with `session.execute()` or `session.scalars()`.
- Raw SQL goes through `text("... WHERE id = :id")` with bound parameters.
  Never build SQL with an f-string, `%`, or `.format()`.
- Loading relationships: `selectinload()` for collections, `joinedload()` for
  many-to-one. Set `lazy="raise"` on a relationship, or `raiseload("*")` on a
  query, to turn an accidental lazy load into an error.
- Existence: `session.scalar(select(exists().where(...)))`, not a fetched row
  or a `count()`.
- Bulk insert: `session.execute(insert(Model), [row_dict, ...])`. Bulk update
  or delete: one `update()`/`delete()` statement with a `WHERE`, not a loop
  over loaded objects.
- Streaming: `session.scalars(stmt.execution_options(yield_per=1000))`; in
  async code, `await session.stream_scalars(stmt)`. `yield_per` cannot be
  combined with `joinedload()` of a collection; use `selectinload()`.
- Row lock: `select(...).with_for_update()`. Optimistic versioning:
  `__mapper_args__ = {"version_id_col": version}`, which raises
  `StaleDataError` on a lost update. The check covers objects the session
  flushes, not bulk `update()`/`delete()` statements: put the version in
  their `WHERE` yourself.

## Migrations (Alembic)

- `alembic revision --autogenerate -m "<what changes>"`, then read the file.
  Autogenerate sees a renamed table or column as a drop plus an add, which
  loses the data: rewrite it by hand as `op.alter_column(..., new_column_name=...)`
  or `op.rename_table(...)`.
- `env.py` points `target_metadata` at the models' metadata and takes the URL
  from the same runtime configuration as the application.
- Required column on a table with rows:
  `op.add_column("t", sa.Column("c", sa.String(32), nullable=False, server_default="..."))`,
  or add it nullable, `op.execute()` the backfill, then
  `op.alter_column("t", "c", existing_type=sa.String(32), nullable=False)`.
  MySQL needs `existing_type` on every alter, and accepts no literal default
  on a `TEXT` column.
- SQLite cannot alter most constraints in place. Where SQLite is a supported
  engine, set `render_as_batch=True` in `env.py`.
- `Base.metadata.create_all()` is for tests and throwaway local databases
  only. A database that holds data changes through migrations.

## Tests

Run database tests against the real engine, started by the project's existing
fixture or container setup. An in-memory SQLite database is a valid target
only when SQLite is what the project ships.
