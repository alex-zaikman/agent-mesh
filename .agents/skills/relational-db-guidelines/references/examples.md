# Examples

Read with the shared rules in [SKILL.md](../SKILL.md). The SQL is PostgreSQL
flavored. The shapes hold on every engine; the syntax does not (SQLite, for
one, spells the identity key `INTEGER PRIMARY KEY`).

## Modelling attributes

A request like "orders need a status, a shipping address, tags, and whatever
the payment provider sends back".

Wrong: one JSON column holds everything.

```sql
CREATE TABLE orders (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    attributes JSON NOT NULL  -- status, address, tags, provider payload
);
```

Nothing stops a missing status or a misspelled one, "orders by status" needs
an engine-specific operator and index, and a tag cannot reference anything.

Right: sort each attribute by how it is used.

```sql
CREATE TABLE orders (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id       BIGINT NOT NULL REFERENCES accounts (id) ON DELETE RESTRICT,
    -- Filtered and used in domain logic: typed column with a CHECK.
    status           VARCHAR(16) NOT NULL
                     CONSTRAINT ck_orders_status
                     CHECK (status IN ('pending', 'paid', 'shipped', 'cancelled')),
    -- Money: integer minor units plus the currency.
    total_minor      BIGINT NOT NULL CONSTRAINT ck_orders_total_minor CHECK (total_minor >= 0),
    currency         CHAR(3) NOT NULL,
    -- Fixed set of fields, one per order: typed columns.
    shipping_city    VARCHAR(128),
    shipping_country CHAR(2),
    -- Opaque, display-only, never filtered on: JSON is fine.
    provider_payload JSON,
    created_at       TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Many per order, and queried ("orders tagged X"): child table.
CREATE TABLE order_tags (
    order_id BIGINT NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    tag      VARCHAR(64) NOT NULL,
    PRIMARY KEY (order_id, tag)
);
CREATE INDEX ix_order_tags_tag ON order_tags (tag);
```

`order_tags` cascades because a tag has no meaning without its order.
`orders.account_id` restricts because an order must not vanish with its
account.

The test for each attribute: will anything filter, join, sort, or branch on
it? Yes means a column or a child table. No, and no code reads inside it,
means it may stay in JSON.

## Keyset pagination

Wrong: `OFFSET` makes the database read and discard every skipped row, and
rows shift between pages when new ones arrive.

```sql
SELECT id, status, created_at
FROM orders
WHERE account_id = :account_id
ORDER BY created_at DESC
LIMIT 50 OFFSET 100000;
```

Right: continue from the last row of the previous page. The sort key ends in
`id`, so it is unique and no row is skipped or repeated when timestamps tie.

```sql
SELECT id, status, created_at
FROM orders
WHERE account_id = :account_id
  AND (created_at, id) < (:last_created_at, :last_id)
ORDER BY created_at DESC, id DESC
LIMIT :page_size;  -- capped by the server, e.g. at 100
```

- The first page omits the cursor predicate.
- Return the last row's `(created_at, id)` to the client as an opaque cursor;
  the client sends it back unchanged.
- Build the cursor from the stored value at full precision. A timestamp that
  lost its microseconds in a JavaScript `Date` no longer equals the row it
  came from, and rows are skipped. Carry it as a string, or declare the column
  at the precision the client keeps.
- The row-value comparison is what lets PostgreSQL and SQLite seek straight to
  the cursor in the index. MySQL does not optimize it here, and SQL Server
  does not support it; on those write the expanded form:
  `created_at < :last_created_at OR (created_at = :last_created_at AND id < :last_id)`.
  On PostgreSQL the expanded form is only a filter over the account's rows.
- Keyset pagination gives next and previous, not "jump to page 400". If the
  product needs page numbers on a large table, that is a requirement to raise,
  not a reason to use deep `OFFSET` quietly.

## Composite index

The pagination query above filters by equality on `account_id`, then ranges
and sorts on `created_at, id`. The index lists the columns in that order:

```sql
CREATE INDEX ix_orders_account_id_created_at_id
    ON orders (account_id, created_at, id);
```

- Equality columns first: the index narrows to one account's rows, which are
  already stored in `created_at, id` order, so the query reads one contiguous
  range and does no sort.
- `(created_at, account_id)` is the wrong order for this query: it would scan
  every account's rows in the time range and filter afterwards.
- This index also serves queries on `account_id` alone, so a separate index on
  the `account_id` foreign key is redundant. It does not serve a query on
  `created_at` alone.
- Confirm with `EXPLAIN` on a realistic row count that the cursor columns are
  part of the index condition, not a filter applied afterwards, and that there
  is no separate sort step. A plan checked on an empty table proves nothing.
