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
- A range on an indexed column — `n BETWEEN ? AND ?`, `n > ?`, `n < ?`, with
  bounds of either sign — goes through the index when the range holds few
  rows. The planner reads the range from the index before choosing, with the
  same cut-off as for equality; a wider range is left to the scan, which is
  the cheaper plan for it. Before 0.18.7 a range never used the index on a
  columnar table, `BETWEEN` and negative bounds had no range plan at all, and
  reading a range cost as much as everything from its start to the end of the
  index
- `IN`, joins, `GROUP BY` and predicates on columns without an index are a
  scan of the table's columnar storage — a few milliseconds per million rows,
  with or without an index
- A lookup that matches nothing is answered from the index in microseconds.
  Before 0.18.7 an empty answer was not trusted while the background index
  builder was running — which is the whole time the database is open — so
  every such lookup scanned the table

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

## The index of a primary key

A table whose `PRIMARY KEY` is not an `INT` column comes with a column index
on the key column, named `<table>.<column>` (v0.18.8). The key is checked
through it — every write asks it for the key when the in-memory key cache
does not know the key — so the key holds after a reopen, and a lookup by the
key is a point read. Before 0.18.8 no such index existed: a duplicate key
went in after every reopen, and a lookup by the key scanned the table.

```sql
DROP INDEX "users.name";   -- refused: name is the PRIMARY KEY of users
```

Another index on the same column can be dropped; the key's own index is built
in its place, so that the key is never without one. Opening a database made
before 0.18.8 builds the index once for every such table it finds without
one. `SHOW INDEXES` lists it with the others.

A column index can be built on `INT`, `FLOAT`, `BOOL`, `TIMESTAMP`, `DATE`
and `TEXT` columns. On a `BLOB` or `VECTOR(n)` column the statement fails
with "a column index cannot be built on …", and on a table or column that
does not exist with "not found"; in both cases nothing is left behind — no
index, no file. A `GEOMETRY` column is not refused: the statement builds the
spatial index that column type calls for, whatever the clause says. (Before
0.18.7 a `BOOL`, `TIMESTAMP` or `DATE` column got an index that stayed empty,
and the Rust API returned `Ok` for a missing table or column.)

The key of a row is its value as the column stores it. `'2026-03-15'` and the
`DATE` it becomes are one key, so `query_by_column` finds the row whichever
way the value is spelled; so are `0.0` and `-0.0` in a `FLOAT` column.

The keys have the order of the values: `-1` comes just before `0`, a day
before 1970 before 1970, so `query_by_column_range(-5, 5)` returns every row
in between. Before 0.18.7 numbers below zero sorted after all the
non-negative ones in the index, and a range across zero returned nothing from
`query_by_column_range` — on twenty-one rows from -10 to 10, the bounds -5 and
5 gave 0 row ids — nor did a range on timestamps or dates before 1970. SQL
gave the right rows, because its ranges did not use the index. An index file
written by 0.18.6 is rebuilt once when it is first opened with 0.18.7.

## What Keeps the Index Current

Every write updates the indexes on the table as it stores the row — single
rows and batches alike, by `execute`, `insert_rows` or the Rust API's
`insert_row` / `update_row` / `delete_row`. A row whose value in the indexed
column is `NULL` is simply not in the index.

A deleted row has to leave the index too, and the tree drops an entry by
rewriting the leaf page that holds it (the page is appended to the index
file, which is rewritten compactly when the index is flushed — at
`CHECKPOINT`, on `close()`). A statement that deletes many rows — a `DELETE`
with thousands of matches, the purge of a TTL table, the commit of a
transactional `DELETE` — hands each leaf its entries in one pass and writes
the page once, however many rows go; a single-row `DELETE` rewrites the one
page of its entry. Before 0.18.8 every row rewrote its page: deleting 10,000
rows of a 150,000-row table took 11.6 s with a column index on `device`
(0.12 s without it) and grew the index file by 39 MB; the TTL purge of
50,000 rows took 65 s. Now the same `DELETE` takes as long as the one
without the index, and the purge of 50,000 rows 0.6 s.

A write into an index can fail — most plainly when the disk is full. The row
itself is stored either way, so from that moment the index and the table
disagree, and an index that misses rows cannot tell a query so. Therefore a
failed write takes the index out of service at once: `query_by_column`
returns "Column index '…' not found" and SQL statements scan the table. The
next `CHECKPOINT` (or `close()`, or opening the database) rebuilds the index
from the table with writers held off, and puts it back. One that cannot be
rebuilt — a full disk, still — stays out of service and is tried again at
the next checkpoint; queries are right the whole time, just slower.

Before 0.18.7 a failed update only wrote a log line and the index went on
answering queries with rows missing. Two ways to get there needed no disk
problem at all: a batch with a `NULL` in the indexed column left its whole
batch out of the index, and small batches (`insert_rows` with a handful of
rows) were skipped altogether. On a table of 16,000 rows that made
`SELECT id FROM t WHERE tag = 'a'` return 2,000 rows — while
`SELECT COUNT(*) …` on the same condition said 16,000.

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

## Long text values

The key of a `TEXT` value is its first 64 bytes (with the row id). Values
that share those bytes sit under one key, ordered by row id — URLs, paths
and JSON documents often do. For `=` the index still holds every candidate;
it just cannot tell them apart, so the database reads each candidate and
checks the value. For `>` and `<` the candidates are not even complete — one
key stands for values on both sides of the search value — so a comparison
with a text of 64 bytes or more scans the table instead of using the index.
A text shorter than 64 bytes, and every other type, is keyed whole: for those
`=`, `>` and `<` all come from the index.

```sql
CREATE TABLE pages (id INT PRIMARY KEY, url TEXT, hits INT);
CREATE INDEX url_idx ON pages(url);

-- Checked against each row: paths under the same 64-byte prefix are not counted
SELECT 'top' AS tag, COUNT(*) FROM pages WHERE url = 'https://example.com/a/very/long/path/to/a/page.html';

-- A scan: the index cannot answer it
SELECT id FROM pages WHERE url > 'https://example.com/a/very/long/path/to/a/page.html';
```

The same holds for every shape of query: an aggregate on its own, an
aggregate beside a constant or an expression, a derived table, a join.
Before 0.18.8 the paths that answer an aggregate did not check the value
when a constant or an expression stood beside the aggregate in the select
list — `SELECT 'x', COUNT(*) … WHERE url = …` counted every row whose text
began like the search value, and `MAX`, `MIN`, `SUM` and `AVG` beside a
constant were wrong in the same way. Queries that list rows, an aggregate on
its own and `GROUP BY` were right.

## What the Index Changes — Measured

Release build on an Apple M4, best of 15 runs, with other applications using
the machine — differences under 10% between the two columns are noise. "With
index" is after `CREATE INDEX` on the columns named.

First a table of one million rows (`cat TEXT` with 1,000 distinct values,
`n INT` with 5,000, `f FLOAT`; index on `cat` and on `n`):

| Query | Rows | Without index | With index |
|---|---|---|---|
| `SELECT COUNT(*) … WHERE cat = 'c500'` | 1 | 0.96 ms | 1.04 ms — answered from the index |
| `SELECT id … WHERE n = 3` | 200 | 4.5 ms | 0.62 ms — through the index |
| `SELECT id … WHERE n = 3 AND cat <> 'c0'` | 200 | 4.3 ms | 0.64 ms — through the index; the other predicate filters the fetched rows |
| `SELECT id … WHERE n = 3 AND cat <> 'c0' LIMIT 10` | 10 | 0.19 ms | 0.03 ms — one page |
| `SELECT id … WHERE n BETWEEN 3 AND 5` | 600 | 6.7 ms | 1.3 ms — through the index: a narrow range |
| `SELECT id … WHERE n BETWEEN 500 AND 510` | 2,200 | 7.0 ms | 6.3 ms — the scan: 2,200 rows is past the cut-off |
| `SELECT * … WHERE n BETWEEN 500 AND 510` | 2,200 | 7.0 ms | 7.0 ms — the scan |
| `SELECT id … WHERE n >= 500 AND n <= 510` | 2,200 | 7.0 ms | 6.3 ms — the scan |
| `SELECT id … WHERE n < 4000` | 800,000 | 17.2 ms | 17.7 ms — the scan |
| `SELECT id … WHERE cat = 'c500'` | 1,000 | 5.2 ms | 5.0 ms — the scan: a thousand rows is past the cut-off |
| `SELECT id … WHERE cat = 'c500' AND n > 0` | 1,000 | 4.95 ms | 5.1 ms — the scan |
| `SELECT id … WHERE cat IN ('c1', 'c2', 'c3')` | 3,000 | 14.8 ms | 14.1 ms — `IN` is a scan |
| `SELECT id … WHERE cat = 'c500' AND n = 3` | 0 | 5.1 ms | 0.006 ms — no row matches both; the empty intersection comes from the two indexes |
| `SELECT id … WHERE cat = 'nobody'` | 0 | 5.0 ms | 0.002 ms — the index says there is no such value |
| `SELECT id … WHERE n = -1` | 0 | 4.4 ms | 0.002 ms |
| `SELECT id … WHERE n BETWEEN -5 AND -1` | 0 | 6.4 ms | 0.002 ms |
| `SELECT id … WHERE cat = 'c500' AND n = -1` | 0 | 5.2 ms | 0.004 ms |
| `SELECT COUNT(*) … WHERE cat = 'nobody'` | 1 | 0.97 ms | 0.99 ms — the aggregate path scans |
| `SELECT COUNT(*) … JOIN dim ON big.cat = dim.c` | 1 | 142 ms | 142 ms |
| `SELECT cat, COUNT(*) … GROUP BY cat` | 1,000 | 8.4 ms | 8.2 ms |
| `query_by_column("big", "cat", "c500")` | 1,000 ids | — | under 0.01 ms |

Then a table of 300,000 rows, where the equality predicates are more
selective (`cat` with 1,000 values, 300 rows each; `n` with 30,000 values,
10 rows each; index on `cat` and on `n`):

| Query | Rows | Without index | With index |
|---|---|---|---|
| `SELECT id … WHERE n = 500` | 10 | 1.42 ms | 0.030 ms |
| `SELECT id … WHERE n = 500 AND cat <> 'c0'` | 10 | 1.28 ms | 0.033 ms |
| `SELECT id … WHERE cat = 'c500' AND n = 500` | 10 | 1.45 ms | 0.035 ms — both indexes, intersected |
| `SELECT * … WHERE cat = 'c500' AND n = 500` | 10 | 1.48 ms | 0.035 ms |
| `SELECT id … WHERE n BETWEEN 5000 AND 5010` | 110 | 2.0 ms | 0.19 ms — through the index: a narrow range |
| `SELECT * … WHERE n BETWEEN 5000 AND 5010` | 110 | 2.0 ms | 0.18 ms |
| `SELECT id … WHERE n >= 5000 AND n <= 5010` | 110 | 1.9 ms | 0.21 ms |
| `SELECT id … WHERE n BETWEEN 5000 AND 5010 AND f > 255` | 11 | 1.9 ms | 0.20 ms — the other predicate filters the fetched rows |
| `SELECT id … WHERE n > 29990` | 90 | 1.2 ms | 0.16 ms |
| `SELECT id … WHERE n < 5` | 50 | 1.2 ms | 0.09 ms |
| `SELECT id … WHERE cat >= 'c500' AND cat < 'c501'` | 300 | 2.3 ms | 2.3 ms — the scan: 300 rows is past the cut-off |
| `SELECT id … WHERE cat = 'c500'` | 300 | 1.54 ms | 1.66 ms — the scan: 300 rows is past the cut-off |
| `SELECT id … WHERE cat = 'c500' AND n > 0` | 300 | 1.56 ms | 1.67 ms — the scan |
| `SELECT id … WHERE cat = 'nobody'` | 0 | 1.5 ms | 0.003 ms |
| `SELECT * … WHERE cat = 'nobody'` | 0 | 1.4 ms | 0.003 ms |
| `SELECT id … WHERE n = -1` | 0 | 1.2 ms | 0.003 ms |
| `SELECT id … WHERE n BETWEEN -5 AND -1` | 0 | 2.0 ms | 0.002 ms |
| `SELECT id … WHERE cat = 'c500' AND n = -1` | 0 | 1.6 ms | 0.004 ms |
| `SELECT COUNT(*) … WHERE cat = 'nobody'` | 1 | 0.35 ms | 0.33 ms — the aggregate path scans |
| `SELECT COUNT(*) … WHERE n BETWEEN 5000 AND 5010` | 1 | 0.39 ms | 0.38 ms — the aggregate path scans |
| `SELECT id … WHERE f = 64.67` | 307 | 1.26 ms | 1.25 ms — `f` has no index |

Two more tables show the rule at its edges. In the first, a million rows
whose `g` has 20 values, so every lookup matches 50,000 rows; in the second,
300,000 rows whose `g1` and `g2` hold the same 40 values and whose `k` has
333:

| Table | Query | Rows | Without index | With index |
|---|---|---|---|---|
| million rows, 20 values | `SELECT id FROM wide WHERE g = 'g3'` | 50,000 | 6.6 ms | 6.5 ms — the scan |
| million rows, 20 values | `SELECT * FROM wide WHERE g = 'g3'` | 50,000 | 7.1 ms | 7.1 ms — the scan |
| 300,000 rows, correlated | `SELECT id FROM corr WHERE g1 = 7 AND g2 = 7` | 7,500 | 1.26 ms | 1.39 ms — the scan: the intersection is as large as either side |
| 300,000 rows, correlated | `SELECT id FROM corr WHERE g1 = 7 AND k = 3` | 22 | 1.23 ms | 0.10 ms — both indexes, intersected |
| 300,000 rows, correlated | `SELECT id FROM corr WHERE g1 = 7 AND g2 = 7 AND k = 3` | 22 | 1.25 ms | 0.15 ms — every pair is a candidate; `g1` with `k` is chosen |

Fetching a row by its id costs about 4 µs from a large segment on a columnar
table (0.7 µs when the segments are small enough to sit in memory), against
about 5 ns for meeting it in a scan — and more on a busy machine, which is why
an index plan is taken only when its estimated cost, times 1.5, is still below
the scan's. That is why an index pays off only when few rows match, and why a
predicate matching more than about 0.08% of the table is left to the scan —
about 240 rows in 300,000, 790 in a million. A range is held to the same line:
the planner reads the range from the index, up to that many rows and one more,
and a range that reaches the limit is left to the scan. One query pays for
planning: `g1 = 7 AND g2 = 7 LIMIT 10` takes 0.035 ms with the indexes against
0.005 ms without, because the planner counts the intersection before choosing
the scan. The tables above were taken with the two builds (0.18.6 and this
one) run back to back in one session; on 0.18.6 the same statements with the
same indexes took:

- `cat = 'c500' AND n = 3` on the million-row table fetched a thousand rows
  one by one although no row matches both: 8.8 ms, against 5.1 ms for the
  scan without an index
- every lookup that matched nothing scanned the table — 1.3 to 2.5 ms on the
  300,000-row table, 4.8 to 8.8 ms on the million-row one
- a range never used the index on a columnar table, and reading a range from
  the index cost as much as everything from its start to the end of the index
- `g1 = 7 AND g2 = 7` on the correlated table, with its three indexes, took
  50 ms for each of the four statements: every equality predicate went through
  an index and fetched its rows one by one
- `SELECT … WHERE g = 'g3'` on the 20-value table was answered without the
  parser by a row-by-row filter: 28.0 ms with the index, 6.6 ms without.
  `SELECT *`: 31.5 ms against 7.1 ms

A point read of a large segment (over 8 MiB, not held in memory) used to read
the file three times per value — the column's flag byte, the row's null bit,
the value itself. The first two are the same bytes for every row of a column,
so since 0.18.7 they are read once per column and kept with the segment (one
bit per row; counted against the column cache budget, and dropped with it):
an integer value costs one read, a text value two. The rows above that fetch
by id were re-taken with the build before that change run back to back —
`n BETWEEN 5000 AND 5010` on the 300,000-row table 0.41 → 0.19 ms, `n < 5`
0.20 → 0.09 ms, `n > 29990` 0.34 → 0.16 ms; `n = 3` on the million-row table
1.02 → 0.62 ms, `n BETWEEN 3 AND 5` 2.6 → 1.3 ms — while the scans stayed
within 7% of each other. The planner's estimate of a fetch (5 µs a row) and
the cut-off it gives were not changed: the index path got faster, the line
where the scan takes over did not move.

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
3. The index is derived from the table. After a clean close its file is used
   as it is — checked against the table's number of values in the column —
   and `close()` writes nothing unless the index changed. After a crash, a
   WAL replay or a failed write into the index it is rebuilt when the
   database is opened, whatever the table's size; an index file that is
   shorter than its page table is rebuilt as well (see "What happens to an
   index at open" in
   [Transactions & Checkpoints](./05-transactions.md#what-happens-to-an-index-at-open))

## Troubleshooting

| Symptom | Resolution |
|---|---|
| `query_by_column` fails with "Column index '…' not found" | Create an index on that column first |
| `query_by_column` fails with "Column index '…' not found" although the index exists | A write into the index failed and it was taken out of service; the log names the index and the error. `CHECKPOINT` rebuilds it — if the disk is full, free space first |
| `CREATE INDEX … USING COLUMN` fails with "a column index cannot be built on …" | The column is a `BLOB` or `VECTOR(n)`; a column index holds `INT`, `FLOAT`, `BOOL`, `TIMESTAMP`, `DATE` and `TEXT` |
| `SHOW INDEXES` does not list an index made with `create_column_index` | The database was last written by a release before 0.18.7; opening it registers the index |
| `query_by_column_range` returned nothing for a range across zero, or SQL and the API disagreed | A file from a release before 0.18.7, whose index sorted negative numbers after all the others. Opening the database with 0.18.7 rebuilds every such index once |
| A range on an indexed column is as slow as without the index | The range holds more rows than the index plan may fetch — about 0.08% of the table, the same cut-off as for equality; the scan is the cheaper plan for it. Narrow the range or accept the scan |
| The first `open()` after upgrading takes longer than usual | Every column index written before 0.18.7 is rebuilt from its table once; the next open checks the entry count and uses the file |
| `VACUUM` fails with "the merge was stopped and the old segments were kept" | A segment holds a value that cannot be read. Nothing was rewritten; the table still answers queries. See "A value that cannot be read" in [Transactions & Checkpoints](./05-transactions.md#a-value-that-cannot-be-read) |
| `MATCH` or `ST_KNN_3D` fails with "the … column '…' of table '…' cannot be read" | The same, on a `TEXT` or `GEOMETRY` column without an index on it: the scan that answers the query refuses to skip the damaged segment. Restore the segment files from a backup |
| Queries are slow | A scan of a columnar table takes a few milliseconds per million rows — look at joins and `GROUP BY` first. `EXPLAIN SELECT ...` describes the row-by-row path only (see above) |
| `COUNT(*)` / `SUM` / `MAX` beside a constant is too large, or is `NULL`, on an indexed `TEXT` column | Before 0.18.8 the aggregate took the rows of every value with the same first 64 bytes as the search value. Since 0.18.8 the value is checked; see "Long text values" above |
| `>` / `<` on a long `TEXT` column is as slow as without the index | A text of 64 bytes or more is not keyed whole, so the index cannot answer the comparison and the table is scanned; see "Long text values" above |

---

- Previous: [06 Index Overview](./06-indexes-overview.md)
- Next: [08 Vector Index](./08-vector-index.md)
