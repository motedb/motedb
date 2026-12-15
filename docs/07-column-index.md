# Column Index

An ordered index over a column's values — a B+-Tree from value to row ids. It
is what `query_by_column` and `query_by_column_range` read, the planner
answers a `COUNT(*)` with an equality predicate from it, and it narrows
`WHERE col = ?` to the rows that match.

## When to Use

- `query_by_column` / `query_by_column_range` need an index on the column
- `SELECT COUNT(*) FROM t WHERE col = ?` is answered from it
- `WHERE col = ?` goes through the index when the value occurs in few rows.
  Before choosing, the planner looks the value up in the index, so it knows
  how many rows match; on a columnar table of one million rows the cut-off is
  near eight hundred rows. The exact shape `SELECT … FROM t WHERE col = ?`
  with nothing else in the statement skips the parser altogether and applies
  the same rule
- `WHERE a = ? AND b = ?` with an index on each column: both indexes are
  looked up and the row ids intersected, and only rows matching both are
  fetched. With more than two equality predicates, or nested `AND`s, every
  pair is a candidate and the planner picks the cheapest; every predicate is
  applied to the rows it fetches
- An indexed equality plus other predicates (`WHERE a = ? AND b > ?`): the
  index fetches the rows matching `a = ?`, the rest of the `WHERE` filters
  them, and `LIMIT` stops the fetching after one page
- Ranges, `IN`, joins, `GROUP BY` and predicates on columns without an index
  are a scan of the table's columnar storage — a few milliseconds per million
  rows, with or without an index
- A lookup that matches nothing scans the table. An empty answer from an
  index is not trusted while the background index builder is running, which
  is the whole time the database is open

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

Release build on an Apple M4, best of 41 runs, with other applications using
the machine — differences under 10% between the two columns are noise. "With
index" is after `CREATE INDEX` on the columns named.

First a table of one million rows (`cat TEXT` with 1,000 distinct values,
`n INT` with 5,000, `f FLOAT`; index on `cat` and on `n`):

| Query | Rows | Without index | With index |
|---|---|---|---|
| `SELECT COUNT(*) … WHERE cat = 'c500'` | 1 | 1.10 ms | 1.07 ms — answered from the index |
| `SELECT id … WHERE n = 3` | 200 | 4.1 ms | 1.1 ms — through the index |
| `SELECT id … WHERE n = 3 AND cat <> 'c0'` | 200 | 4.3 ms | 1.1 ms — through the index; the other predicate filters the fetched rows |
| `SELECT id … WHERE n = 3 AND cat <> 'c0' LIMIT 10` | 10 | 0.19 ms | 0.06 ms — one page |
| `SELECT id … WHERE cat = 'c500'` | 1,000 | 5.6 ms | 5.8 ms — the scan: a thousand rows is past the cut-off |
| `SELECT id … WHERE cat = 'c500' AND n > 0` | 1,000 | 5.6 ms | 5.3 ms — the scan |
| `SELECT id … WHERE n BETWEEN 500 AND 510` | 2,200 | 7.0 ms | 7.0 ms |
| `SELECT id … WHERE cat IN ('c1', 'c2', 'c3')` | 3,000 | 15.4 ms | 15.0 ms |
| `SELECT id … WHERE cat = 'c500' AND n = 3` | 0 | 5.9 ms | 5.6 ms — no row matches both, and an empty intersection is not trusted, so the table is scanned |
| `SELECT COUNT(*) … JOIN dim ON big.cat = dim.c` | 1 | 154 ms | 157 ms |
| `SELECT cat, COUNT(*) … GROUP BY cat` | 1,000 | 7.2 ms | 7.0 ms |
| `query_by_column("big", "cat", "c500")` | 1,000 ids | — | 0.005 ms |

Then a table of 300,000 rows, where the equality predicates are more
selective (`cat` with 1,000 values, 300 rows each; `n` with 30,000 values,
10 rows each; index on `cat` and on `n`):

| Query | Rows | Without index | With index |
|---|---|---|---|
| `SELECT id … WHERE n = 500` | 10 | 1.28 ms | 0.05 ms |
| `SELECT id … WHERE n = 500 AND cat <> 'c0'` | 10 | 1.25 ms | 0.06 ms |
| `SELECT id … WHERE cat = 'c500' AND n = 500` | 10 | 1.72 ms | 0.06 ms — both indexes, intersected |
| `SELECT * … WHERE cat = 'c500' AND n = 500` | 10 | 1.59 ms | 0.06 ms |
| `SELECT id … WHERE cat = 'c500'` | 300 | 1.68 ms | 1.66 ms — the scan: 300 rows is past the cut-off |
| `SELECT id … WHERE cat = 'c500' AND n > 0` | 300 | 1.67 ms | 1.67 ms — the scan |
| `SELECT id … WHERE f = 64.67` | 307 | 1.37 ms | 1.36 ms — `f` has no index |

Two more tables show the rule at its edges. In the first, a million rows
whose `g` has 20 values, so every lookup matches 50,000 rows; in the second,
300,000 rows whose `g1` and `g2` hold the same 40 values and whose `k` has
333:

| Table | Query | Rows | Without index | With index |
|---|---|---|---|---|
| million rows, 20 values | `SELECT id FROM wide WHERE g = 'g3'` | 50,000 | 7.9 ms | 8.3 ms — the scan |
| million rows, 20 values | `SELECT * FROM wide WHERE g = 'g3'` | 50,000 | 8.6 ms | 8.5 ms — the scan |
| 300,000 rows, correlated | `SELECT id FROM corr WHERE g1 = 7 AND g2 = 7` | 7,500 | 1.67 ms | 1.63 ms — the scan: the intersection is as large as either side |
| 300,000 rows, correlated | `SELECT id FROM corr WHERE g1 = 7 AND k = 3` | 22 | 1.36 ms | 0.15 ms — both indexes, intersected |
| 300,000 rows, correlated | `SELECT id FROM corr WHERE g1 = 7 AND g2 = 7 AND k = 3` | 22 | 1.39 ms | 0.19 ms — every pair is a candidate; `g1` with `k` is chosen |

Fetching a row by its id costs about 5 µs on a columnar table, against about
5 ns for meeting it in a scan — and more on a busy machine, which is why an
index plan is taken only when its estimated cost, times 1.5, is still below
the scan's. That is why an index pays off only when few rows match, and why
a predicate matching more than about 0.08% of the table is left to the scan
— about 240 rows in 300,000, 790 in a million. One query pays for planning: `g1 = 7 AND g2 = 7 LIMIT 10` takes 0.03 ms with the
indexes against 0.01 ms without, because the planner counts the intersection
before choosing the scan.

Before 0.18.7 the planner estimated the matching rows from the number of
entries in the index instead of the number of distinct values, which came out
as zero: every equality predicate on an indexed column went through the
index. `cat = 'c500' AND n = 3` fetched a thousand rows one by one on the
million-row table — 9 to 11 ms, against 5 ms for the scan without an index.
Two more costs sat on the same path:

- An indexed equality with another predicate fetched its rows twice, and with
  `LIMIT` it fetched every candidate before keeping a page: on the million-row
  table `n = 3 AND cat <> 'c0'` took twice the time it takes now, and `… LIMIT 10`
  took 3.4 ms where the scan without an index took 0.35 ms (both builds run
  back to back in one session)
- `SELECT … WHERE g = 'g3'` on the 20-value table matched 50,000 rows, and
  the statement was answered without the parser by a row-by-row filter: 33.5 ms
  with the index, 8.8 ms without. `SELECT *`: 38.2 ms against 9.5 ms

`EXPLAIN SELECT …` replays the statement on the row-by-row execution path
and reports what that path does — for the queries above,
`col_segment full scan (multi-segment merge)`. `execute()` streams the same
statement and may answer it from an index without `EXPLAIN` showing it; to
tell which one answered a query, compare its time with and without the
index.

## Bulk Write Strategy

1. Large import: insert first, then `CREATE INDEX` — one build over the table
   instead of an update per row
2. An index created before the rows is kept current as rows are written
3. The index is derived from the table: after a crash it is rebuilt when the
   database is opened — after an unclean shutdown always, and whatever the
   table's size; an index file that is shorter than its page table is
   rebuilt as well (see "How an index file is rewritten" in
   [Transactions & Checkpoints](./05-transactions.md#how-an-index-file-is-rewritten))

## Troubleshooting

| Symptom | Resolution |
|---|---|
| `query_by_column` fails with "Column index '…' not found" | Create an index on that column first |
| `SHOW INDEXES` does not list an index made with `create_column_index` | The database was last written by a release before 0.18.7; opening it registers the index |
| Queries are slow | A scan of a columnar table takes a few milliseconds per million rows — look at joins and `GROUP BY` first. `EXPLAIN SELECT ...` describes the row-by-row path only (see above) |

---

- Previous: [06 Index Overview](./06-indexes-overview.md)
- Next: [08 Vector Index](./08-vector-index.md)
