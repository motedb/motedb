# Column Index

An ordered index over a column's values — a B+-Tree from value to row ids. It
is what `query_by_column` and `query_by_column_range` read, and the planner
answers a `COUNT(*)` with an equality predicate from it.

## When to Use

- `query_by_column` / `query_by_column_range` need an index on the column
- `SELECT COUNT(*) FROM t WHERE col = ?` is answered from it
- Fetching rows by a predicate — equality, a range, `IN`, a second column, a
  join, `GROUP BY` — is a scan of the table's columnar storage. On a table of
  one million rows that takes as long with an index as without (the numbers
  are below), so no index is needed for those.

## Creating an Index

### Using SQL

```sql
CREATE INDEX users_email ON users(email);
```

### Using the API

```rust
use motedb::Database;

let db = Database::create("data.mote")?;
db.create_column_index("users", "email")?;
```

The API names the index `users.email`; the statement takes any name. Either
way `SHOW INDEXES FROM users` lists it, and `DROP TABLE` removes it with the
table. To drop it by name, write the name as it is listed — the dotted name
of an API-made index in quotes:

```sql
DROP INDEX users_email ON users;
DROP INDEX "users.email";
```

Both remove the index together with its files. Calling
`create_column_index` for a column that already has a column index does
nothing. Before 0.18.7 the API did not register the index: `SHOW INDEXES`
did not list it, `DROP INDEX` could not remove it, and a table dropped and
created again under the same name went on being answered from the old index.
Opening such a database with 0.18.7
registers it and rebuilds it from the table once.

## Query Examples

```rust
use motedb::types::Value;

// Equality: the row ids whose email is the given one
let row_ids = db.query_by_column(
    "users",
    "email",
    &Value::Text("alice@example.com".into()),
)?;

// Range, 20 <= age <= 30 — the column needs an index too
db.create_column_index("users", "age")?;
let range_ids = db.query_by_column_range(
    "users",
    "age",
    &Value::Integer(20),
    &Value::Integer(30),
)?;
```

Both return row ids and read the index directly: without an index on the
column they return an error, and they do not see a transaction's uncommitted
writes.

## What the Index Changes — Measured

A table of one million rows (`cat TEXT` with 1,000 distinct values, `n INT`,
`f FLOAT`), release build on an Apple M4, best of 5 runs. "With index" is
after `CREATE INDEX` on `cat` and on `n`.

| Query | Rows | Without index | With index |
|---|---|---|---|
| `SELECT COUNT(*) … WHERE cat = 'c500'` | 1 | 0.95 ms | 1.04 ms — answered from the index |
| `SELECT id … WHERE cat = 'c500'` | 1,000 | 5.2 ms | 4.6 ms |
| `SELECT id … WHERE n BETWEEN 500 AND 510` | 11,033 | 5.8 ms | 5.7 ms |
| `SELECT id … WHERE cat IN ('c1', 'c2', 'c3')` | 3,000 | 13.7 ms | 14.2 ms |
| `SELECT id … WHERE cat = 'c500' AND n = 3` | 1 | 5.1 ms | 9.1 ms |
| `SELECT COUNT(*) … JOIN dim ON big.cat = dim.c` | 1 | 146 ms | 144 ms |
| `SELECT cat, COUNT(*) … GROUP BY cat` | 1,000 | 8.5 ms | 8.3 ms |
| `query_by_column("big", "cat", "c500")` | 1,000 ids | — | 0.003 ms |

The two calls that read the index directly are the ones that gain from it;
the statements scan the columnar storage either way, in a few milliseconds.
`EXPLAIN SELECT …` says which of the two answered a query
(`column_index(… on …)` or `col_segment full scan`).

## Bulk Write Strategy

1. Large import: insert first, then `CREATE INDEX` — one build over the table
   instead of an update per row
2. An index created before the rows is kept current as rows are written
3. The index is derived from the table: after a crash it is rebuilt when the
   database is opened

## Troubleshooting

| Symptom | Resolution |
|---|---|
| `query_by_column` fails with "Column index '…' not found" | Create an index on that column first |
| `SHOW INDEXES` does not list an index made with `create_column_index` | The database was last written by a release before 0.18.7; opening it registers the index |
| Queries are slow | `EXPLAIN SELECT ...` shows how a query is answered; a scan of a columnar table takes a few milliseconds per million rows — look at joins and `GROUP BY` first |

---

- Previous: [06 Index Overview](./06-indexes-overview.md)
- Next: [08 Vector Index](./08-vector-index.md)
