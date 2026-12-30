---
name: relational-db-guidelines
description: Use when adding or changing tables, columns, constraints, indexes, ORM models, or migrations; writing non-trivial queries, pagination, or bulk reads/writes; configuring DB connections or pools; or choosing an ORM/driver. Covers SQLAlchemy/Alembic, Prisma, Drizzle, Kysely, SeaORM, SQLx, Diesel, and raw SQL. Not for one-line query fixes.
---

# Relational DB & ORM Guidelines

## Scope
Decide which kind of project this is before applying anything:
- **Deployed service** (runs in a container/server against an external DB): every section applies.
- **Library, CLI, local tool, or embedded store** (e.g. a SQLite file the code owns): only Simplicity, Schema, Queries, Indexes, and Transactions apply. Skip Connections, Dialect, and Trace context; SQLite and engine-specific SQL are fine.

Then read the reference file for the project's language: `references/python.md`, `references/typescript.md`, or `references/rust.md`. Read `references/examples.md` when modelling attributes, paginating, or adding a composite index.

## Precedence
1. Explicit user instruction.
2. Existing codebase conventions (ORM, migration tool, naming, dialect usage). Inspect models, config, and migrations first; follow what exists without asking.
3. The defaults below.

**Floor (convention never overrides these):** parameterized SQL only; no credentials in code or committed config; confirmation before destructive DDL. If existing code violates one, do not copy the pattern; write the new code correctly and flag the existing violation.

## Ask first (only these cases)
- Adding a DB dependency, or choosing the ORM/migration tool when the project has none. Python is exempt: use SQLAlchemy + Alembic.
- Using an engine-specific feature when portability is required (see Dialect).
- Destructive or breaking changes: drop/rename column or table, type narrowing, `create_all`/`sync`/`push` against a non-local DB.
- A schema change where a deployed DB with data may exist and no migration tool is present.

Otherwise proceed and state the assumption.

**Nobody to ask** (background or CI run): take the reversible option (portable construct, additive change, no new dependency), do not run the destructive step, and report the open question in the final output.

## Simplicity
- No backward-compat shims, multi-phase migrations, dual writes, outbox, soft-delete, audit/history tables, or repository layers unless a concrete requirement exists. Each one is permanent maintenance cost for a need that usually never arrives.
- Use the ecosystem's standard ORM, pooler, and migration tool; never hand-roll them. Thin query helpers on top of the ORM are fine.
- Greenfield with no data: edit models directly. Migration tool present: add a plain migration in the existing style and read generated output before keeping it.
- Adding a required column to a table that has rows: give it a server default, or add it nullable, backfill, then set `NOT NULL` in the same migration. A bare `NOT NULL` add fails on existing rows.

## Connections
- Take connectivity from one runtime-supplied URL (`DATABASE_URL`) or secret config. No bundled DB and no volume-mounted DB files: the container must stay replaceable. Redact the URL in logs.
- Enable a pool liveness check, recycle connections below the proxy/load-balancer idle timeout, and bound pool size so `replicas × pool_size` stays under the server's connection limit.

## Dialect
Portability is a project fact, not a per-task guess. Resolve it once, in this order:
1. Declared in project instructions (`DB portability: required` or `not required`): use that.
2. Not declared, and models or migrations already use engine-specific types, operators, or index kinds, or project docs name a single supported engine: **not required**.
3. Otherwise: **required**.

- Not required: use the engine's features freely (JSONB operators, partial/GIN indexes, `DISTINCT ON`, native partitioning).
- Required: portable types and constructs only. If an engine feature is clearly better, state the feature, what the portable version costs, and the lock-in, then ask.
- Test on the real engine. Portability required: every supported engine in CI. SQLite does not validate Postgres or MySQL behavior.

## Schema
- Naming (greenfield): snake_case, plural table names, `id` primary key, `<singular>_id` foreign keys. Use the project's constraint-naming convention; set one if none exists.
- Anything used in `WHERE`/`JOIN`/`GROUP BY`/`ORDER BY`, as a key, or in domain logic is a typed column or child table. JSON only for opaque payloads never queried by content (a raw webhook body next to its extracted typed columns, display-only metadata). JSON has no types, constraints, or foreign keys, and filtering on it needs engine-specific operators and indexes.
- Files and large documents go to object storage; the row stores `storage_uri`, `content_type`, `byte_size`, and optionally a checksum. BLOBs bloat backups, replication, and the buffer cache. Binary columns only for small values that need transactional atomicity (keys, certificates).
- Enforce invariants in the DB: `NOT NULL`, foreign keys, `UNIQUE`, `CHECK`.
- Foreign keys: `ON DELETE RESTRICT` by default; `CASCADE` only for children that have no meaning without the parent.
- Deletes are hard deletes. Soft-delete columns leak into every query and every unique constraint.
- Enumerated values: a string column with a `CHECK` constraint. Use a lookup table when values carry attributes or change at runtime. Native `ENUM` types are engine-specific: Dialect rules apply.
- Primary keys: `BIGINT` identity by default. UUIDv7 through the ORM's UUID type when ids are exposed publicly or generated outside the DB; note that UUIDv7 reveals creation time. Not random UUIDv4 on high-write tables: it fragments the index.
- Money: exact decimal or integer minor units, never float.
- Timestamps: timezone-aware column type, values in UTC. Never a naive datetime column.
- One representation for absent text: `NULL`, not `""`.

## Queries
- ORM for CRUD and relationships. Drop to the query builder or parameterized SQL for window functions, complex aggregations, and bulk operations.
- No lazy loads inside loops or serializers; eager-load or project the columns needed.
- Never load an unbounded result into memory: API and UI lists are paginated with a capped page size; exports and batch jobs stream or iterate in chunks.
- Filter, aggregate, check existence, and batch-write in SQL, not in application loops.
- Large tables: bounded time predicates (`>=` / `<`), no functions wrapped around indexed columns in predicates, keyset pagination instead of deep `OFFSET`.

## Indexes
- Always index foreign key columns, and the recency column (`created_at`/`occurred_at`) on high-growth tables queried by time. Beyond those, add an index only for a query that exists.
- Composite order: equality columns first, then the range or sort column, e.g. `(account_id, created_at)`.
- Check the plan with `EXPLAIN` on realistic volumes before claiming an index helps.

## Transactions
- Multi-statement writes share one transaction. Commit at the request/job boundary, not inside helpers (standalone scripts excepted).
- No external network I/O inside an open transaction.
- Contended rows: a version column or a narrow row lock; never a bare read-then-write.

## Trace context
Only when the runtime already provides the ids. Never fabricate them or add tracing plumbing for this.
- `trace_id`: one request/trace. Fixed-length string of 32 lowercase hex characters (W3C trace id).
- `correlation_id`: one business flow across requests, retries, and jobs. String, max 64.
- Store both as nullable columns on append-only or high-value records (audit logs, job runs, ledger entries, webhook receipts). Not on mutable entities unless mutation debugging is a stated need.
- Do not index them unless someone actually searches by them.
