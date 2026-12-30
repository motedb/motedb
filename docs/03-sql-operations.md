# SQL Operations

MoteDB provides full SQL support, including DDL, DML, queries, aggregation, JOINs, and more.

## Core API

```rust
// Execute SQL (INSERT/UPDATE/DELETE/CREATE/DROP)
db.execute(sql: &str) -> Result<QueryResult>

// Query SQL (SELECT)
db.query(sql: &str) -> Result<QueryResult>
```

Both are aliases for the same function and can execute any SQL statement.

## DDL (Data Definition Language)

### CREATE TABLE

```rust
// Basic table
db.execute("CREATE TABLE users (
    id INT,
    name TEXT,
    email TEXT,
    age INT,
    salary FLOAT,
    is_active BOOL
)")?;

// With vector field
db.execute("CREATE TABLE documents (
    id INT,
    title TEXT,
    content TEXT,
    embedding VECTOR(128),
    created_at TIMESTAMP
)")?;

// With a spatial column: points, written as POINT3D(x, y, z)
db.execute("CREATE TABLE locations (
    id INT,
    name TEXT,
    coords GEOMETRY,
    category TEXT
)")?;

// With a primary key: stored under the key, or with ids from the table
db.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")?;
db.execute("CREATE TABLE events (id INT PRIMARY KEY AUTO_INCREMENT, at TIMESTAMP)")?;
```

#### Primary keys

- A row of a table with an `INT PRIMARY KEY` is stored under its key: a
  lookup, an `UPDATE` or a `DELETE` by key is a point read.
- **A table has 2^32 keys** (v0.18.8). `INT` is 64 bits wide, but the key a row
  is stored under is 32: a non-negative primary key must be below
  4294967296, a negative one at least -2147483648. Any other integer is
  refused before anything is written — by every write path, inside a
  transaction too — naming the table and the key. Before 0.18.8 such a row
  went in under the low 32 bits of its key, and 4294967296 was the same row
  as 0.
- A negative key and the non-negative key from 2147483648 up with the same low
  bits are kept in one place (`-1` and `4294967295`, `-2147483648` and
  `2147483648`): a table holds one of the two, and the second one is refused
  naming the row it would displace.
- A lookup by key counts only a row whose primary key is that key. A row an
  earlier release stored under the low bits of a key beyond the range is not
  found by it; the deep check of `doctor` lists such rows (see the
  [API reference](./14-api-reference.md#doctor)). The check reads the key
  column beside the answer when the lookup does not select it — on a table of
  an earlier release. A table created by 0.18.8 or later says in the catalog
  that every row of it sits under its own key (no row without one is written
  into it, see below), and a lookup for a key below 2147483648 reads nothing
  but the columns asked for.
- An `UPDATE` cannot take the row's key away: `SET id = NULL` is refused, on
  an `AUTO_INCREMENT` table too (v0.18.8; before, such a table kept the row
  where it was, with `NULL` in the key column). `INSERT … VALUES (NULL, …)`
  on an `AUTO_INCREMENT` table still assigns the next id.
- A table without a primary key — or with one that is not an `INT` column —
  keeps its rows under ids the database hands out; they are 32 bits wide as
  well. Every such table draws from one counter of 4294967296 ids, and an id
  is not reused while the database is open; opening it starts the counter
  above the highest id in use. `doctor` says how much of the space is in use
  (`row_ids.space`), and an insert past the last id is refused with
  "row ids exhausted". Since 0.18.8 the counter counts only these tables:
  before, the key of every table with an integer primary key counted too, so
  one row under a large key anywhere left no id for the others after a
  reopen.
- A primary key that is not an `INT` column — `TEXT`, `FLOAT`, `TIMESTAMP`,
  `DATE` — is checked through a column index on the key column, which the
  table comes with (v0.18.8; `SHOW INDEXES` lists it as `<table>.<column>`,
  see [Column indexes](./07-column-index.md#the-index-of-a-primary-key)). The
  key therefore holds after a reopen as well. Before 0.18.8 such a table took
  a duplicate key after every reopen, and a table with a `TIMESTAMP` or
  `DATE` key refused its second row as a duplicate of the first.

#### AUTO_INCREMENT

- A row whose `AUTO_INCREMENT` key is `NULL` or omitted gets the next id. The
  counter stays above every key a row of the table holds: after a reopen,
  after a crash (the rows the WAL brought back), after a multi-row `INSERT`
  or `insert_rows`, and after an `UPDATE` moved a row to a higher id. A
  counter that is behind anyway — a database written by an earlier release —
  skips the keys in use instead of handing one of them out.
- An explicit value is kept, inside a transaction too and negative too; one
  that is in use is refused as a duplicate. In a multi-row `INSERT` that has
  an explicit id among automatic ones, every row takes its id in order, as if
  the rows were inserted one by one.
- The ids stop at 4294967296: the insert fails and says so.
- `ALTER TABLE t AUTO_INCREMENT = N` sets where the counter stands (below).

### DROP TABLE

```rust
db.execute("DROP TABLE users")?;
```

The table's rows, indexes and segment files go, and so do its entries in the
timestamp index that `query_timestamp_range` reads (v0.18.8).

A table made again under the same name starts empty, whatever the write-ahead
log still holds (v0.18.8). A log record names its table, and the records of a
dropped table stay in the log until the next checkpoint cuts it. When a table
was made again under the name before that and the process crashed, the reopen
replayed them into the new table: the dropped rows came back, as garbage under
other columns. `CREATE TABLE` now runs a checkpoint first when the name was
dropped since the log was last cut — the step that was left to do by hand.
The same holds inside an open transaction: its rows reach the log at commit,
so the checkpoint in between touches nothing of it.

### CREATE CONTINUOUS VIEW (time-series continuous aggregation)

Continuous views pre-aggregate a time-series base table into buckets and
behave like a table on read:

```rust
db.execute("CREATE TABLE sensor (ts TIMESTAMP, device TEXT, v FLOAT)")?;
db.execute("INSERT INTO sensor VALUES ('2026-11-05T10:00:00', 'a', 1.0)")?;

db.execute(
    "CREATE CONTINUOUS VIEW cv AS \
     SELECT TIME_BUCKET('1m', ts) AS b, device, AVG(v) AS v_avg, \
            FIRST(v, ts) AS v_first, LAST(v, ts) AS v_last \
     FROM sensor GROUP BY b, device",
)?;

// Query it like a table — outer WHERE / aggregates / ORDER BY / LIMIT
// compose normally:
db.query("SELECT * FROM cv ORDER BY b, device")?;
db.query("SELECT COUNT(*) FROM cv WHERE device = 'a'")?;
```

- **Refresh is lazy** (v1): querying the view recomputes the body (full
  GROUP BY over the base table) and registers the result for that statement
  — multiple references within one statement see one consistent snapshot.
  Late inserts become visible at the next query (query-point consistency,
  no write-time maintenance).
- `FIRST(v, ts)` / `LAST(v, ts)` are 2-argument time-series aggregates: the
  value at the minimum / maximum `ts` in the group; rows with NULL `ts` are
  skipped, ties keep the first-seen row.
- Definitions persist in the system table `_mote_continuous_views`
  (`name`, `base_table`, `select_json`, `watermark` = last refresh time);
  `CHECKPOINT` + reopen keeps views queryable. The system table is made by
  the first `CREATE CONTINUOUS VIEW` after it was dropped — and, as with any
  table made again under its name (v0.18.8), the log is cut first, so the
  views the drop removed do not come back after a crash.
- Guards: single-table `FROM` only; the base table must exist and must not
  be another continuous view (recursion); `TIME_BUCKET` is required;
  duplicate names and `CREATE` inside a transaction are rejected.
- Not in v1: bucket-level incremental refresh (watermark-bounded recompute),
  `JOIN` over a continuous view.

### ALTER TABLE

```sql
ALTER TABLE t ADD COLUMN payload FLOAT DEFAULT 0.0;
ALTER TABLE t RENAME COLUMN v TO voltage;
ALTER TABLE t DROP COLUMN payload;
ALTER TABLE t AUTO_INCREMENT = 1000;
ALTER TABLE t FORGET MISSING SEGMENTS;
```

- `ADD COLUMN`: appends at the end of the visible column list (positions of
  existing columns never move). The table's segments are written again so
  that every row gets the new column — its `DEFAULT` where there is one — so
  on a table with a segment that cannot be opened or is missing it fails like
  every other write (see [Transactions](./05-transactions.md)). With `NOT
  NULL` and no `DEFAULT` the rows that are already there hold NULL in the new
  column (they are not rewritten), and an `INSERT` that leaves the column out
  is refused from then on — give it a `DEFAULT`, or add it before the first
  row.
- `RENAME COLUMN`: pure schema-level rename (columns are stored by
  position). Columns with indexes are rejected for now (index naming is
  `table_col`; cascade is future work).
- `DROP COLUMN` (v0.18): **logical delete** — the column disappears from
  all reads (`SELECT *`, name resolution, inserts, validation) and dropped
  slots persist NULL placeholders; the physical width never shrinks because
  segments store columns positionally. Guards: primary key, NOT NULL
  without DEFAULT, and indexed columns are rejected. Physical reclamation
  is deferred to a future vacuum variant. `DESCRIBE t` and the CLI's
  `.schema t` list the columns that remain (v0.18.8: they listed the dropped
  ones too, while `SELECT` on one of them said `Column not found`). Since
  0.18.9 naming the column is `Column not found` wherever a statement can
  name one — the SELECT list, `WHERE`, `ORDER BY`, an aggregate,
  `GROUP BY` / `HAVING`, `DELETE`, `UPDATE … SET`, an `ON` condition, a
  subquery — and `SELECT *` leaves it out, over a single table and over a
  JOIN. Until then only the SELECT list of a single-table statement refused
  it: `WHERE f > 1`, `COUNT(f)` and `ORDER BY f` read the values the column
  held before the drop — `DELETE FROM t WHERE f > 1` deleted rows by them —
  and every join path listed the column in `SELECT *` and let `t.f` be read.
  The name stays taken: `ALTER TABLE t ADD COLUMN f …` after the drop is
  refused (`Column 'f' already exists in table 't'`). A column of that name
  on another table of the join is a column of its own — `SELECT d.f FROM t
  JOIN d ON …` reads `d.f`.
- `AUTO_INCREMENT = N` (v0.18.8): where the counter of an `AUTO_INCREMENT`
  table stands — the next row gets `N`. It works on a table that has seen no
  insert, and it is kept across a reopen. A value at or below the highest key
  a row of the table holds is raised to the one above it, as InnoDB does — so
  it never points at a row; after the rows above it are deleted it can be
  lowered again, and an empty table starts over at 1. `N` outside the key
  range (0 to 4294967295) is refused.
- `FORGET MISSING SEGMENTS` (v0.18.8): gives up the segments of `t` that the
  manifest lists and whose files are not in the table's directory. Until
  they are settled — this way, or by putting the files back and reopening —
  such a table takes no new rows: `INSERT`, `UPDATE`, `DELETE`, the four
  `CREATE … INDEX` statements, `ALTER TABLE … ADD COLUMN` and `VACUUM` on it
  fail naming the file and this statement. It writes the manifest and nothing
  else: those rows are
  gone for good, `doctor()` stops reporting them, and the table's indexes
  are built again from the rows that remain. It does not run inside a
  transaction, and it is not for a segment whose file is there and does not
  open (restore that file, or delete it, reopen and run it). A file that
  comes back for a given-up segment is not read; remove it. A file put back
  while the database is open is not loaded either — the statement says so;
  close and open the database to load it. The timestamp index that
  `query_timestamp_range` reads gives up the entries of those rows too — once
  no table has a segment that cannot be read; until then they stay. The
  statement returns a message naming the segments it gave up, or that there
  was nothing to forget. See
  [Transactions](./05-transactions.md#a-segment-file-that-is-missing).

### Supported Data Types

| Type | Description | Example |
|-----|-----|-----|
| `INT` | 64-bit integer | `42` |
| `FLOAT` | 64-bit floating point | `3.14` |
| `TEXT` | String | `'Hello'` |
| `BOOL` | Boolean | `TRUE`, `FALSE` |
| `VECTOR(n)` | n-dimensional vector | `[0.1, 0.2, 0.3]` |
| `TIMESTAMP` | Unix timestamp — microseconds, or an ISO string | `1609459200`, `'2024-01-01 10:00:00'` |
| `DATE` | a calendar day | `'2024-01-01'` |
| `BLOB` | raw bytes; equal bytes are equal, there is no order | `x'0102'` |

## DML (Data Manipulation Language)

### INSERT

#### Single Row Insert

```rust
db.execute("INSERT INTO users VALUES (1, 'Alice', 'alice@example.com', 25, 50000.0, TRUE)")?;
```

#### Multi-Row Insert

```rust
db.execute("INSERT INTO users VALUES
    (2, 'Bob', 'bob@example.com', 30, 60000.0, TRUE),
    (3, 'Carol', 'carol@example.com', 28, 55000.0, FALSE)")?;
```

A row of the batch whose primary key is already in the table fails the whole
statement — before anything is written — also right after a reopen, and the
same holds for `insert_rows` and the bulk paths (v0.18.8: until then the
batch paths wrote over that row).

#### Insert with Specified Columns

```rust
db.execute("INSERT INTO users (id, name, email) VALUES (4, 'Dave', 'dave@example.com')")?;
```

A value goes into a column of its own type. A few conversions are accepted —
a whole number into a `FLOAT` or `TIMESTAMP` column, an ISO string into a
`DATE` or `TIMESTAMP` column, a `TIMESTAMP` into a `DATE` (the day) or into an
`INT` column (its microseconds) — and anything else fails the statement:
`Type mismatch for column 'v': expected Integer`. The rule is the same for
`INSERT … SELECT`: before 0.18.8 it wrote a `TIMESTAMP` into an `INT` column
as 0.

A row may carry fewer values than the table has columns: the columns it leaves
out get their `DEFAULT`, else NULL, and a `NOT NULL` column without a default
fails the statement (`Column 'a' cannot be null`) — with a column list and
without one (`INSERT INTO users (id) VALUES (4)` and `INSERT INTO users VALUES
(4)` both fill the rest). More values than columns, or a count that differs
from the column list, is an error. SQLite refuses every row with fewer values
than columns.

#### Insert Vector Data

```rust
// Using array syntax
db.execute("INSERT INTO documents VALUES (
    1,
    'Rust Tutorial',
    'Learn Rust programming...',
    [0.1, 0.2, 0.3, ..., 0.5],
    1609459200
)")?;
```

### UPSERT (INSERT ... ON CONFLICT / OR REPLACE)

Sensor-style "insert or accumulate" writes without a separate read-modify-write:

```rust
// SQL-standard form: ON CONFLICT (pk) DO UPDATE
db.execute("INSERT INTO sensors VALUES (7, 'temp', 1.0)
    ON CONFLICT (id) DO UPDATE SET reading = reading + excluded.reading")?;

// Bare forms
db.execute("INSERT INTO sensors VALUES (7, 'temp', 1.0) ON CONFLICT DO NOTHING")?;
db.execute("INSERT OR IGNORE INTO sensors VALUES (7, 'temp', 1.0)")?; // skip duplicates
db.execute("INSERT OR REPLACE INTO sensors VALUES (7, 'temp', 1.0)")?; // full-row replace
```

Semantics:

- In `DO UPDATE SET` expressions, an unqualified column refers to the
  **existing** row; `excluded.col` refers to the **proposed** (new) row —
  same as PostgreSQL/SQLite.
- The conflict target must be the table's primary key (`ON CONFLICT (id)`).
  There are no secondary unique constraints to conflict on yet.
- Works inside explicit transactions, including against rows inserted
  earlier in the same transaction (v0.18.8: such an upsert used to write
  through to storage and survive a `ROLLBACK`).
- Inside a transaction the conflict check goes by what the transaction
  sees. A row it has deleted does not exist: `DELETE FROM sensors WHERE id
  = 8; INSERT OR IGNORE INTO sensors VALUES (8, …)` inserts the key again
  (`OR REPLACE`, `DO UPDATE` and a plain `INSERT` likewise). A row it has
  updated is taken at its buffered value: `DO UPDATE` builds on the value
  the transaction wrote, `OR REPLACE` replaces it, and a `ROLLBACK TO` a
  savepoint taken before that brings the buffered value back. Before
  0.18.9 the check read raw storage — a deleted row still counted as
  existing, so `INSERT OR IGNORE` skipped the insert; `OR REPLACE` of an
  updated row was lost and the pre-UPDATE row was what `COMMIT` persisted;
  `DO UPDATE` built on the storage version and dropped the transaction's
  own earlier changes; and `UPDATE …; SAVEPOINT s; DELETE …; ROLLBACK TO s`
  brought the row back at its pre-UPDATE value, which `COMMIT` then kept.
  Reads after a write that went straight to storage (the `DO UPDATE` of a
  storage row, the direct `DELETE` of `OR REPLACE`) saw the new version
  from the second statement on only — the first `WHERE v > …` after it
  answered with the old value. Regression:
  `tests/test_txn_upsert_delete_visibility.rs`.
- `affected_rows` counts inserted + updated rows; skipped rows count 0.
- Not yet supported on `TIMESERIES` tables.

### TimeSeries TTL

`TIMESERIES(ts) TTL <seconds>` attaches a retention policy to a TimeSeries
table. Expired data is purged at database open and at every checkpoint.

```rust
// Keep the last 24 hours of sensor readings.
db.execute("CREATE TABLE readings (ts TIMESTAMP, v FLOAT) TIMESERIES(ts) TTL 86400")?;
```

A row goes once its `ts` is older than the cutoff (now minus the TTL). The
purge deletes row by row, the way `DELETE` does: the tombstone, a log record,
the row cache, the primary-key cache and every index on the table, the
timestamp index included. A device whose old reading expired can write again
under the same key, and neither a point read nor an index answers with the
purged row (v0.18.8: the purge used to write the tombstones alone — the key
stayed taken and a point read gave the row back until the database was
reopened). It goes in batches of 10,000 rows, and a column index on the
table costs it about nothing extra: 50,000 expired rows purge in about 0.6 s
with or without one (v0.18.8; before, a column index made it over a
minute — one index page was written per row). Manual per-range purging is
available too: `DELETE FROM t WHERE ts < value`.

### EXPLAIN

`EXPLAIN <SELECT>` (v0.18) replays the query with a thread-local trace
collector and prints **what the executor actually decided** at each real
decision point — the plan can never drift from reality:

```rust
let plan = db.query("EXPLAIN SELECT * FROM readings WHERE id = 42")?;
// step | operator  | detail                                    | source
//    1 | scan      | col_segment: pk point lookup, rows=1      | live

let plan = db.query("EXPLAIN SELECT * FROM readings ORDER BY val LIMIT 10")?;
//    1 | scan      | sort: bounded heap k=10                   | live
```

`source=live` marks replayed decision points (scan strategy, PK point
lookups, JOIN build side and predicate pushdown, aggregate pushdown hits,
vector KNN index-vs-brute routing with freshness gates, continuous-view
refresh). Paths without instrumentation fall back to the v1 heuristic
description and are honestly labeled as such.

`EXPLAIN` covers JOIN queries in both executor modes (vectorized on or off).
The row engine reports the algorithm it actually picked: `hash join
<left> = <right>` for an equi-condition (including single-side predicate
pushdown and a computed key such as `a.id = b.id - 1`), and
`inner nested loop join (no usable join key)` when the ON condition has no
usable equality — LEFT / RIGHT / FULL JOIN say which join they are. A shape
that leaves no trace and has no single-table description returns one
explanatory `note` row instead of an error.

### UPDATE

```rust
// Update a single field
db.execute("UPDATE users SET age = 26 WHERE name = 'Alice'")?;

// Update multiple fields
db.execute("UPDATE users SET age = 31, salary = 65000.0 WHERE id = 2")?;

// Conditional update
db.execute("UPDATE users SET is_active = FALSE WHERE age < 20")?;
```

An `UPDATE` that sets an integer primary key to another value moves the row to
the key of the new one, on an `AUTO_INCREMENT` table too (v0.18.8): lookups by
the new key find it, by the old one do not, and the old key is free again. A
key another row holds is refused as a duplicate and nothing changes. Inside a
transaction the row moves when the statement runs, and a `ROLLBACK` moves it
back.

A subquery in `SET` runs on every path of an `UPDATE` (0.18.9) — by primary
key, by another column, on a row the transaction inserted or updated
earlier — and a correlated one runs once per row, with the row's own columns
bound:

```sql
UPDATE emp SET avg_dept = (SELECT AVG(salary) FROM emp e2 WHERE e2.dept_id = emp.dept_id)
WHERE id = 7;
```

Before 0.18.9 the primary-key path failed a correlated `SET` subquery with
`Column not found: emp.dept_id` (a row the transaction had updated before
likewise), and the column-index path — an index on the `WHERE` column —
refused every `SET` subquery with `unsupported expression: Subquery`.
Regression: `tests/test_update_set_subquery_paths.rs`.

`UPDATE` and `DELETE` take an alias for their table, as SQLite, PostgreSQL
and MySQL do: `UPDATE emp AS e SET salary = salary * 2 WHERE e.id = 7`,
`DELETE FROM emp AS e WHERE e.id = 7`, and without `AS` as PostgreSQL and
MySQL write it (`UPDATE emp e SET …`; SQLite takes the `AS` form only). In
`SET` and `WHERE` the alias names the columns, inside a subquery as well
(`… SET v = (SELECT COUNT(*) FROM a WHERE a.g = e.dept_id)`); the table's
own name keeps working beside it, which SQLite refuses (`no such column:
emp.dept_id`). Before 0.18.9 both statements failed with `Parse error:
Unexpected character 'A'`.

### DELETE

```rust
// Delete specific rows
db.execute("DELETE FROM users WHERE id = 3")?;

// Conditional delete
db.execute("DELETE FROM users WHERE age < 18 OR is_active = FALSE")?;

// Delete all rows
db.execute("DELETE FROM users")?;
```

`WHERE` may contain a subquery — `IN (SELECT …)`, a scalar comparison,
`EXISTS (SELECT …)` — correlated or not. It selects the same rows the same
condition selects in a `SELECT`, and the subquery sees the table as it was
when the statement started (inside a transaction too: no row of the statement
itself is visible to the subqueries of its later rows):

```sql
-- Rows of groups that have no row above 100
DELETE FROM metrics WHERE NOT EXISTS
    (SELECT 1 FROM metrics m WHERE m.host = metrics.host AND m.v > 100);

-- Rows above the average of their own group
UPDATE metrics SET flag = 1 WHERE v >
    (SELECT AVG(m.v) FROM metrics m WHERE m.host = metrics.host);

-- SET from a subquery: uncorrelated ones run once, correlated ones per row
UPDATE emp SET avg_dept =
    (SELECT AVG(salary) FROM emp e2 WHERE e2.dept_id = emp.dept_id);
```

A **correlated** `IN (SELECT …)` — the inner query referring to the outer
row — is evaluated per outer row too, in a `SELECT`, an `UPDATE` and a
`DELETE` alike:

```sql
-- Employees paid above everyone in their own grade
UPDATE emp SET flag = 1 WHERE emp.id NOT IN
    (SELECT n.id FROM n WHERE n.g = emp.grade AND n.v > emp.sal);
```

Before 0.18.9 it was evaluated once, as an uncorrelated subquery, with the
outer reference unbound (`SELECT`, `UPDATE` and `DELETE` agreed on that
result). Regression: `tests/test_correlated_subquery_binding.rs`. A
correlated subquery runs once per row; there is no caching.

Before 0.18.7 an `UPDATE` / `DELETE` whose `WHERE` contained `EXISTS (…)` or
a correlated scalar subquery touched **no row at all** (18 rows selected, 0
updated), a correlated scalar was replaced by one table-wide constant, and
`SET col = (correlated subquery)` wrote that same constant into every row or
failed with `Column not found`. Regression:
`tests/test_subquery_correlation_semantics.rs`.

## SELECT Queries

### Basic Queries

```rust
// Query all columns
let results = db.query("SELECT * FROM users")?;

// Query specific columns
let results = db.query("SELECT name, email FROM users")?;

// Query with conditions
let results = db.query("SELECT * FROM users WHERE age > 25")?;
```

### Column Aliases

`AS` is optional — implicit aliases are equivalent to explicit ones:

```sql
SELECT name n FROM users;                  -- implicit column alias
SELECT score * 2 AS final FROM users;      -- explicit expression alias
SELECT dept d, COUNT(*) headcount
  FROM users GROUP BY d HAVING headcount > 2;   -- aggregate alias
```

Aliases can be referenced in `ORDER BY` / `GROUP BY` / `HAVING` (as with
`GROUP BY d` and `HAVING headcount` above). Referencing an alias in
`WHERE` raises `ColumnNotFound` — standard SQL semantics (WHERE is
evaluated before the projection).

A name that two output columns share is the first of them, in `ORDER BY` and
in `HAVING`: `SELECT COUNT(*) AS c, SUM(h) AS c FROM t GROUP BY g ORDER BY c`
sorts by the count. Before 0.18.9 `HAVING` read both columns from the second
one and `ORDER BY` took the last. Regression:
`tests/test_having_group_by_edges.rs`.

### Selecting with `*`

`*` on its own selects every column of the FROM clause, in FROM order. It
can also sit next to other select items, and it can be qualified with a
table name or alias:

```sql
SELECT *, id + 1 AS next_id FROM users;             -- all columns, then next_id
SELECT *, ROW_NUMBER() OVER (ORDER BY ts) AS rn FROM events;
SELECT t.*, d.label FROM tree t JOIN deps d ON d.id = t.id;
SELECT a.*, b.id AS other FROM users a JOIN users b ON b.dept = a.dept;
```

A `*` next to other items (and every `t.*`) is expanded to the columns it
covers before the query runs, so the result has one column per expanded
column — the same names a bare `SELECT *` gives. On a JOIN the names carry
no table qualifier (see below), and `a.*` / `b.*` tell the two sides of a
self join apart.

### Result Column Names

A result column takes the name it is given in the SELECT list — an alias
replaces the column name. An unaliased expression is named by convention:

| SELECT item | Result column |
|-----|-----|
| `g` | `g` |
| `t.g` from a single table | `t.g` (as written) |
| `t.g`, `d.label` from a JOIN | `g`, `label` (the column name without its table qualifier, on every join path) |
| `g AS bucket` | `bucket` |
| `COUNT(*)`, `SUM(v) + 1`, `COUNT(DISTINCT g)` | the SQL text, `DISTINCT` included |
| `ROW_NUMBER() OVER (ORDER BY x DESC)`, `RANK() OVER (PARTITION BY g ORDER BY x)` | the SQL text, `OVER (…)` included |
| `v * 2`, `UPPER(name)`, `1 + 1` | `expr_<SELECT position>` (`expr_0` is the first item) |
| `id % 3` that is also a `GROUP BY` key (`… GROUP BY id % 3`) | the SQL text, `id % 3` — the name `HAVING` / `ORDER BY` refer to it by |

The name does not depend on which execution path ran — before 0.18.9 the
path of three tables, and that of two with a `GROUP BY`, named a selected
column as written (`a.id`, `d.k`; regression:
`tests/test_join_where_pushdown_shapes.rs`) — and `COUNT(g)` and
`COUNT(DISTINCT g)` never share a name. An alias is kept on the paths that
count a join's rows or group a join: `SELECT COUNT(*) AS c FROM a, b` (and
`CROSS JOIN`) names the column `c`, and a grouped JOIN's aliased key column
keeps its alias (`SELECT a.f AS c0, SUM(a.h) … FROM a JOIN b … GROUP BY a.f`
→ `c0`); before 0.18.9 the first was named `COUNT(*)` and the second by the
column (`f`). Reference a value by an alias when
you need a stable name — one SELECT item cannot refer to another item's
alias (`SELECT g AS w, w * 2 AS d` raises `ColumnNotFound`). The last row
holds next to an aggregate and in a grouped query as well
(`SELECT g, SUM(x), 1 FROM t GROUP BY g` → `g`, `SUM(x)`, `expr_2`; an
expression built around a key without being one, `id % 3 + 1`, is named by
its position too). An expression that is itself one of the `GROUP BY` keys
keeps its SQL text: `SELECT id % 3, COUNT(*) FROM t GROUP BY id % 3` → `id % 3`,
`COUNT(*)`. Before 0.18.8 the grouped and aggregate paths named every such
item by its SQL text (`1`, `x + 1`, `UPPER(g)`) while every other path used
the position, and a compound aggregate next to one of them — `SELECT SUM(x) +
1, 1 FROM t`, or `SELECT g, SUM(x) + 1, x % 2 FROM t GROUP BY g, x % 2` next
to a key expression — failed with `Column not found: expr_0` / `expr_1`. A window function without an alias
was named without its `OVER (…)` and with operators spelled as in the
implementation (`ROW_NUMBER() ORDER BY x Add 1`). Regression:
`tests/test_aggregate_general_path_stddev.rs`, `tests/test_window_over_group_by.rs`.

### Column Names in a JOIN

A column that exists on both sides of a JOIN must be written with its table
name or alias. A bare name is an error — `Ambiguous column 'id' matches:
dept.id, emp.id` — wherever it appears: the SELECT list, `WHERE`, `ON`,
`GROUP BY`, an expression, a derived table, a set operation. This is the
rule SQLite, PostgreSQL and MySQL apply too.

```sql
SELECT emp.name FROM emp JOIN dept ON emp.id = dept.id;      -- ok
SELECT name FROM emp JOIN dept ON emp.id = dept.id;          -- ambiguous
SELECT id FROM emp JOIN dept ON emp.id = dept.id;            -- ambiguous, even
                                                             -- though ON makes the
                                                             -- two ids equal
SELECT dept.name FROM emp JOIN dept ON emp.id = dept.id
 GROUP BY dept.name ORDER BY name;                           -- ok: ORDER BY name
                                                             -- is the output column
SELECT dept.name FROM emp JOIN dept ON emp.id = dept.id GROUP BY name;
                                                             -- ambiguous: GROUP BY
                                                             -- resolves input columns
                                                             -- first, like PostgreSQL
```

`GROUP BY` and `ORDER BY` may use a SELECT alias (`GROUP BY n` for
`dept.name AS n`); an alias is not a table column, so it is never ambiguous.
A column that exists on one side only (`loc` above, if only `dept` has it)
needs no qualifier.

A column may be selected more than once, under one alias or several:
`SELECT dept.name AS n, dept.name AS again FROM emp JOIN dept …` holds
`dept.name` in both. Before 0.18.8 the second item was matched to a column of
the other table with the same bare name — `emp.name` here — or failed with
`Column not found` where the other table had no such column
(`SELECT dept.budget AS a, dept.budget AS b`).

Regression: `tests/test_join_ambiguous_column_semantics.rs`.

A column that no table of the join has is an error, wherever the statement
names it — the SELECT list, `WHERE`, an `ON` condition, `GROUP BY`,
`HAVING`, `ORDER BY`: `… FROM emp JOIN dept ON emp.id = dept.id WHERE
nosuch = 1` raises `Column not found: nosuch` (before 0.18.8 the statement
was accepted and answered with no row). A qualifier that names a side of the
FROM — its alias, or its name when it has no alias — has to have the column:
`SELECT emp.budget FROM emp JOIN dept ON …` raises `Column not found:
emp.budget` when only `dept` has `budget` (before 0.18.9 the bare name alone
was checked, and the column read was `dept.budget`). A qualifier that names
no side of the FROM is still judged by the column alone: `SELECT emp.id FROM
emp e` is accepted, as before. A bare name in `GROUP BY` / `HAVING` /
`ORDER BY` may be an output column of the SELECT list (`HAVING c > 1` for
`COUNT(*) AS c`); what it then refers to is decided where the clause runs.

A table joined with itself keeps its own name on the un-aliased side:
`SELECT t.id, c.id FROM t JOIN t c ON c.id = t.id` compares the two sides,
`t LEFT JOIN t c ON c.k = t.k` the two, and a third table joined to `t`
(`… JOIN t c ON c.id = t.id JOIN u ON u.t_id = t.id`) finds its rows. Before
0.18.8 every `t.<column>` of such a statement was rewritten to
`c.<column>`: the `LEFT JOIN` answered with NULLs only, `COUNT(*)` with 0,
the three-table join with nothing.

A join condition may name one side only. It is not an equi-join then: the
rows are paired as the condition says — `ON a.k = a.k` is true whenever
`a.k` is not NULL, so it pairs every row with a non-NULL `a.k` with every
row of `c`, where `ON a.k = c.k` keeps the pairs that share a value. A
`LEFT` / `RIGHT` / `FULL JOIN` with such a condition (`ON c.v = c.v`) is an
inner join when the condition holds for every row — no row is left
unmatched. Before 0.18.8 the condition was taken for an equi-join of the two
sides: `ON a.k = a.k` gave 6 pairs where 20 were right, `LEFT JOIN t c ON
a.id = a.id` gave NULLs where every row matches. Regression:
`tests/test_join_same_table_and_one_side_conditions.rs`.

An equi-join is keyed on a value of any column type — `INT`, `FLOAT`, `TEXT`,
`BOOL`, `TIMESTAMP`, `DATE`, `BLOB` — and on a primary key of any of them. A
`DATE` column joined with a `TIMESTAMP` column compares by the day of the
timestamp, and a `TIMESTAMP` column with an `INT` column by the microseconds,
as in `WHERE`. Before 0.18.8 a join on a `TEXT` primary key (`orders JOIN
customers ON orders.customer_id = customers.id`) or on a `TIMESTAMP`, `DATE`
or `BLOB` column answered with no row — NULL on every row for a `LEFT JOIN`,
no group for a `GROUP BY` over it`.

A join key follows `=`: two values that compare equal are joined, on every
path — `JOIN`, `LEFT` / `RIGHT` / `FULL JOIN`, with `GROUP BY`, in a chain of
three tables, in an `ASOF JOIN`. A `BOOLEAN` column joins the `INT` or `FLOAT`
column that holds `1` / `0` (`TRUE = 1`), `-0.0` joins `0.0`, and an integer
above 2^53 that is exactly a float joins that float (`9007199254740994` and
`9007199254740994.0`; `9007199254740993` is no float and joins none). A
`DATE` column does not join an `INT` column: `d = n` is false for a date.
A `TEXT` column joined with a `TIMESTAMP` or `DATE` column is read as a
timestamp or a date, as `WHERE ts = '2024-01-02'` reads it. Before 0.18.8
each path built its keys its own way and none of these pairs met — `flags f
JOIN codes c ON f.flag = c.n` had no row where `f.flag = c.n` is true,
`COUNT(*)` over it said 0 — except on the nested loop. One case is still
apart from `=`: a `DATE` column with a `TIMESTAMP` column across
`IN (SELECT …)`. Regression: `tests/test_join_keys_follow_equality.rs`.

The two ways of writing a condition run the same way: `… ON
orders.customer_id = customers.id` and `… ON customers.id =
orders.customer_id`, with or without an `ORDER BY`. Before 0.18.8 the second
form, every join without an `ORDER BY`, and an aggregate over a self-join
under two aliases (`SELECT COUNT(*) FROM t a JOIN t b ON b.id = a.id`) took
the general path, four to ten times slower. Regression:
`tests/test_join_key_types_and_orientation.rs`.

An equi-join into a table whose primary key is an `INT` column reads each
matching row by its key, however large the table is and whether or not the key
is `AUTO_INCREMENT`: a table of an integer primary key keeps every row under
the key itself. Only the row of the key counts — a value with more than 32
bits is not the key of the row that has its low 32 bits, so `c.cid =
4294967306` joins nothing where `p` has the primary key 10. Before 0.18.8 a
table that does not assign its keys was read through a bounded cache of the
last keys inserted or looked up (`pk_lookup_capacity`: 5000 by default, 10000
for `DBConfig::for_robotics()`): with 32768 rows in `p`, `c JOIN p ON c.cid =
p.id` found the rows from id 27769 on only — `WHERE c.cid < 10` gave no row.
Regression: `tests/test_join_integer_pk_beyond_key_cache.rs`.

An `ON` condition may be an equality and more: `ON a.k = b.k AND a.v > b.v`,
`ON a.id = b.id AND a.ts >= b.start AND a.ts < b.end`. The equality joins and
the whole condition is evaluated on each pair of rows the equality brings
together, for `JOIN`, `LEFT JOIN`, `RIGHT JOIN` and `FULL JOIN`; a left row
none of whose partners satisfy the rest of the condition is kept by a `LEFT
JOIN` as a row with NULLs. Before 0.18.8 such a statement paired every row of
one table with every row of the other and evaluated the condition on each pair
— 12 seconds for two 4096-row tables — unless every other conjunct was a
`column op literal` of one side. Regression:
`tests/test_join_equi_with_extra_conditions.rs`.

A subquery in the WHERE of a join — `EXISTS (…)`, a correlated `IN (SELECT
…)`, a scalar subquery — or a subquery in the SELECT list does not change
what the other columns of the statement read: each is the column of the
table it names.

```sql
SELECT c.cid, p.id FROM c JOIN p ON c.cid = p.id
 WHERE p.g = 1 AND EXISTS (SELECT 1 FROM p);                 -- p.g, as without the subquery
SELECT c.cid, (SELECT COUNT(*) FROM c AS x WHERE x.g = p.g) AS n
  FROM c JOIN p ON c.cid = p.id;                             -- counts by p.g
```

Before 0.18.9 a subquery in the WHERE took the statement to the general
path, which binds the columns of each row by position from a schema of the
joined row — and the right table's columns carried the positions of their
own table there, the same numbers as the left table's columns: `p.g` was
read as `c.g` (the first statement gave one row where two were right),
`p.id IS NOT NULL` as `c.cid` (the padded rows of a `LEFT JOIN` came
through), and a correlated subquery of the SELECT list was given `c.g` for
`p.g`. A join of three tables, or two with a `GROUP BY`, with a subquery in
its WHERE returned no row at all — that path reads the WHERE without running
subqueries and took the failure for "no row". Regression:
`tests/test_join_subquery_reads_the_right_table.rs`.

A two-table equi-join (with a `WHERE`, `ORDER BY`, `LIMIT`, expressions)
reads, from each table, only the columns the statement names, and applies
every condition of the WHERE that names one table's columns alone to that
table's rows before joining — an `IN`, a `BETWEEN`, an `OR`, a negation, a
function or a bare column name as much as `column op literal`. On the side
a `LEFT` / `RIGHT JOIN` pads with NULLs a condition is taken before the join
only when it is not TRUE on NULLs (`IS NULL`, `COALESCE(col, 0) = 0` and
the like stay after it, so the padded rows come out as they should). Before
0.18.9 only `alias.column op literal` was applied before the join and both
tables were read whole — a join of two tables with a `VECTOR` or a long
`TEXT` column decoded them for `SELECT a.id FROM a JOIN b …` as well.
Regression: `tests/test_join_where_pushdown_shapes.rs`.

Every `ON` names tables joined so far only — the two sides of its own join
and everything to the left of it. `SELECT … FROM a JOIN b ON b.k = c.k
JOIN c ON a.g = c.k` raises `ON clause references table 'c' before it is
joined` (SQLite refuses the `LEFT JOIN` form the same way, PostgreSQL and
MySQL both), with an alias, a derived table or a table function in that
place too; `… a JOIN b ON a.g = b.k JOIN c ON b.k = c.k` reads `b` in the
second `ON` as before. Before 0.18.9 the statement was accepted and the
condition dropped without a word: the first join ran as a cross product
(six rows where the proper nesting gives two). A qualifier that is no table
of the statement is left to the bare-name lookup, as before. Regression:
`tests/test_join_on_scope.rs`.

### WHERE Conditions

Supported operators:

| Operator | Description | Example |
|-------|-----|-----|
| `=` | Equal to | `WHERE age = 25` |
| `!=`, `<>` | Not equal to | `WHERE age != 30` |
| `>`, `>=` | Greater than (or equal to) | `WHERE age > 18` |
| `<`, `<=` | Less than (or equal to) | `WHERE salary <= 50000` |
| `AND` | Logical AND | `WHERE age > 18 AND is_active = TRUE` |
| `OR` | Logical OR | `WHERE age < 20 OR age > 60` |
| `IN` | Range matching | `WHERE id IN (1, 2, 3)` |
| `LIKE` | Pattern matching | `WHERE name LIKE '%Alice%'` |

> **Semantics notes**:
> * `LIKE` is **case-sensitive**, same as `=` (PostgreSQL semantics;
>   SQLite/MySQL fold ASCII case in LIKE — MoteDB does not).
> * In `LIKE`, `_` is one **character** and `%` any run of characters,
>   counted in characters for multi-byte text as well (see "LIKE: `_` is one
>   character" below). Before 0.18.8 `_` counted bytes in a `WHERE`, so it
>   never matched a character of more than one byte, and a pattern with a
>   `_` before its final `%` matched nothing once the column held a NULL, a
>   deleted row or a second segment. A pattern whose text before the final
>   `%` holds no `_` goes by a prefix scan; with a `_` there, the text
>   before the first `_` narrows the scan and the pattern itself decides on
>   those rows.
> * `LIKE '%'` takes every row whose value is a text — an empty string too —
>   and no row with a NULL. Before 0.18.8 `COUNT(*)` counted those NULL rows
>   along (`SELECT COUNT(*) FROM t WHERE c LIKE '%'` answered with the number
>   of rows in the table).
> * `ESCAPE` takes any one character, one outside ASCII included. Before
>   0.18.8 such a character escaped nothing: the pattern was read from its
>   bytes and matched by accident or not at all.
> * Table names are **case-sensitive** (exact storage keys); column names
>   are case-insensitive. Quote table names exactly as created.
> * `ORDER BY ... NULLS FIRST/LAST` is honored on every sort path
>   (default: NULLs first on ASC, last on DESC) — also with a key the
>   SELECT list does not carry, in a query with a window function, and on
>   a `UNION` / `INTERSECT` / `EXCEPT`.
> * An `ORDER BY` key may name any column of the FROM clause or an output
>   column, be a position in the SELECT list, or be an expression over them.
>   A SELECT alias may be used inside an expression of `ORDER BY`
>   (`SELECT id, a AS x FROM t ORDER BY x + 1`). A name that is both an
>   alias and a column of the FROM clause is that column inside an
>   expression (as in SQLite); written alone, it is the output column.
> * A column in `ORDER BY` that is neither an output column nor a column of
>   a single-table FROM raises `ColumnNotFound` — bare or inside an
>   expression, on a set operation too. So does `ORDER BY id` on a table
>   without an `id` column (it was ignored before). A text search is not
>   checked this way: `… WHERE MATCH(body, 'x') ORDER BY score` names the
>   score the search computes. `ORDER BY <position>` has to point
>   at an item of the SELECT list (`SELECT *` counts the table's columns,
>   a derived table its output columns); any other position fails the
>   statement. Before 0.18.8 both were dropped without a word and the rows
>   came back ordered by the other keys alone.
> * A sort key that holds values of more than one type orders numbers
>   before text, then the other types (`ORDER BY COALESCE(a, 'x')`);
>   `MIN` / `MAX` over such values follow the same order.
> * One exception to that default: when the sort key is a distance
>   (`<->`, `<=>`, `ST_DISTANCE`), rows without a vector / point have no
>   distance and sort **after** every row that has one, in either
>   direction — `WHERE … ORDER BY emb <-> q LIMIT k` lists the k nearest
>   rows that have a vector, not the k rows without one (as before 0.18.7).
>   An explicit `NULLS FIRST` / `NULLS LAST` still wins. `<#>` is an inner
>   product (larger is closer), not a distance, and keeps the default.
> * On a `GROUP BY` query, `ORDER BY` may be any expression over the
>   aggregates or the grouping columns, whether or not it is in the SELECT
>   list: `ORDER BY SUM(v) * 2 DESC`, `ORDER BY ROUND(AVG(v), 2)`,
>   `ORDER BY c * 10 + g` (`c` being a SELECT alias). A grouping column
>   sorts correctly under its own name even when the SELECT list renamed
>   it (`SELECT g AS k … GROUP BY g ORDER BY g`).
> * Division by zero raises `DivisionByZero` for integer **and** float
>   divisors (PostgreSQL semantics — not SQLite's NULL, not IEEE ±inf).
>   `%` behaves the same. Known asymmetry: the error surfaces from
>   SELECT projections, but inside a WHERE filter it is currently
>   swallowed as "no match" (0 rows) — on the roadmap.
> * Unknown columns in a single-table WHERE raise `ColumnNotFound`
>   immediately. JOINs and correlated subqueries (outer references) are
>   unaffected; referencing a SELECT alias in WHERE also errors (aliases
>   bind after WHERE, as in standard SQL).
> * DDL is non-transactional: `CREATE TABLE` inside a rolled-back
>   transaction survives (its transactional inserts are rolled back
>   correctly); `DROP TABLE` inside a transaction is rejected.

#### Examples

```rust
// Compound conditions
let results = db.query("
    SELECT * FROM users
    WHERE age >= 25 AND age <= 35
    AND is_active = TRUE
")?;

// IN query
let results = db.query("
    SELECT * FROM users
    WHERE id IN (1, 2, 3, 5, 8)
")?;

// LIKE fuzzy match
let results = db.query("
    SELECT * FROM users
    WHERE email LIKE '%@example.com'
")?;
```

#### LIKE: `_` is one character

```sql
SELECT '小明' LIKE '_明%';   -- true: one character, then 明
SELECT '王大明' LIKE '王__'; -- true: exactly three characters
SELECT '王大明' LIKE '王_';  -- false: two
SELECT 'éx' LIKE '_x';      -- true: é is one character (two bytes)
```

`_` matches exactly one character and `%` any run of characters, in a
`WHERE` and on literal values alike. A `LIKE 'text%'` pattern whose `text`
holds no `_` is answered by a prefix scan of the column; when it does hold
one, the part before the first `_` narrows the scan and the pattern decides
on each of those rows — `LIKE 'https://example.com/_/%'` reads the rows
starting with `https://example.com/` only.

#### LIKE ... ESCAPE — literal % / _ / escape char

```sql
-- The character after '$' matches literally: only "100% sure" hits
SELECT * FROM s WHERE t LIKE '100$% sure' ESCAPE '$';
-- Doubled escape char = literal escape char: matches "a$b"
SELECT * FROM s WHERE t LIKE 'a$$b' ESCAPE '$';
-- LIKE matches the WHOLE string — a literal-prefix filter needs a
-- trailing unescaped wildcard:
SELECT * FROM s WHERE t LIKE 'item_9$%%' ESCAPE '$';  -- matches "item_9%..."
-- The escape character may be any one character, by character and not
-- by byte:
SELECT * FROM s WHERE t LIKE 'a§_%' ESCAPE '§';     -- "a", "_", anything
SELECT * FROM s WHERE t LIKE '明%%' ESCAPE '明';     -- starts with a literal %
SELECT '_' LIKE 'ß_' ESCAPE 'ß', '𝄞' LIKE '𝄞𝄞' ESCAPE '𝄞';  -- true, true
```

Rules: `ESCAPE` takes a single-character literal (multi-char or
non-literal is a parse error); a dangling escape at the very end of the
pattern matches a literal escape char (lenient — SQLite 3.51 matches nothing
for such a pattern).
Regressions: `tests/test_like_escape.rs` (ASCII escapes),
`tests/test_like_escape_and_percent.rs` (escapes outside ASCII, `LIKE '%'`
over NULLs).

#### CROSS JOIN and comma joins

```sql
-- Cartesian product: both standard spellings are equivalent
SELECT COUNT(*) FROM a CROSS JOIN b;
SELECT a.x, b.y FROM a, b WHERE a.x = 1;   -- implicit cross join + WHERE
```

Regressions: `tests/test_bug_hunt_v108.rs::probe_cross_join`.
Known gaps: column-level `UNIQUE` (`k INT UNIQUE`) is not supported yet —
use PRIMARY KEY or application-side checks for uniqueness. The **table-level
composite form** `PRIMARY KEY (a, b)` / `CONSTRAINT … PRIMARY KEY (a, b)` is
not parsed either (single column-level `PRIMARY KEY` only); composite keys
are available through the raw API (`TableSchema` with several PK columns).

#### SUBSTRING — standard FROM/FOR form

```sql
SELECT SUBSTRING('abcdef' FROM 2);        -- 'bcdef' (FOR omitted = to end)
SELECT SUBSTRING('abcdef', 2, 3);         -- 'bcd'   (comma form)
SELECT SUBSTR('abcdef', 2, 3);            -- 'bcd'   (alias)
```

Semantics: positions are 1-based; a position of 0 is treated as 1 (SQLite's
three-argument form drops one character there — `SUBSTR('apple', 0, 3)` is
`'ap'` in SQLite, `'app'` here); negative positions count from the end, as in
SQLite.
Regressions: `tests/test_bug_hunt_v102.rs::probe_string_functions`.

NULL handling: `CONCAT(...)` skips NULL arguments (PostgreSQL `concat`
semantics); the `||` operator propagates NULL (SQL standard).

#### Correlated subqueries — outer-reference binding

```sql
-- Correlated EXISTS: rows of inner table b are judged per outer row of a
SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k);
-- Correlated scalar subquery (projection or WHERE): runs per outer row
SELECT id, (SELECT COUNT(*) FROM b WHERE b.k = a.k) AS c FROM a;
```

Binding rule: table-qualified columns resolve by prefix — a prefix equal
to the subquery's own FROM table/alias is an inner reference; any other
prefix (resolvable in the outer scope) binds to the outer row, per row.
Unqualified columns take the **innermost** scope (in `b.k = k`, `k` is
`b.k`). Regression: `tests/test_correlated_subquery.rs`.

A correlated subquery nested in an expression of the `SELECT` list is
evaluated per row as well:

```sql
-- Each row gets the maximum of its own group, not of the whole table
SELECT id, (SELECT MAX(y.v) FROM t y WHERE y.h = t.h) + v AS m
FROM t ORDER BY m DESC;
```

Before 0.18.7 every subquery in a `SELECT` list was evaluated once, as an
uncorrelated one, so this returned the table-wide maximum for every row.
Regression: `tests/test_subquery_correlation_semantics.rs`.

A correlated subquery in the `SELECT` list of a `JOIN` or of a derived
table, and one under a function (`COALESCE((SELECT … WHERE inner.k =
outer.k), -1)`), is evaluated per row as well. Before 0.18.9 the first gave
one value for every row — the subquery run once, unbound — and so did the
second on a `JOIN`. A subquery whose own `FROM` is a `JOIN` or a derived
table binds its outer references by the tables that `FROM` names. An error
inside a correlated subquery — a column that does not exist, a scalar
subquery with several rows — fails the statement; before 0.18.9 it came out
as NULL, or as no row. A correlated `IN (SELECT …)` runs per row too (see
UPDATE above). Regression: `tests/test_correlated_subquery_binding.rs`.

A correlated subquery is evaluated per group next to a `GROUP BY` — in the
`SELECT` list and in `HAVING` — and per row next to window functions:

```sql
SELECT g, COUNT(*), (SELECT MAX(v) FROM b WHERE b.k = a.g) AS m
FROM a GROUP BY g;
SELECT g, COUNT(*) FROM a GROUP BY g
HAVING COUNT(*) > (SELECT COUNT(*) FROM b WHERE b.k = a.g);
SELECT id, (SELECT COUNT(*) FROM b WHERE b.k = a.g) AS c, RANK() OVER (ORDER BY h)
FROM a;
```

The outer reference is the group's key (a column of the `GROUP BY`) or a
column of the row, an uncorrelated subquery among them is resolved once.
Before 0.18.9 the statement failed with `Column not found: a.g`, or
answered from the wrong row; `INSERT … ON CONFLICT (id) DO UPDATE SET v =
(SELECT … WHERE b.k = emp.dept_id)` failed the same way. Not supported: a
`GROUP BY` key that holds a subquery. Regression:
`tests/test_grouped_correlated_subquery.rs`.

Not supported: `ORDER BY` written as the correlated expression itself while
no SELECT item carries it (`ORDER BY (SELECT … WHERE inner.k = outer.k)`) —
`Subquery evaluation must be done by executor`; and on a `JOIN` the sort
runs on the output columns, so an expression of the base tables needs a
SELECT alias there in any case.

#### Window functions

```sql
SELECT id, ROW_NUMBER() OVER (ORDER BY x DESC) AS rn,
       RANK() OVER (PARTITION BY g ORDER BY x) AS r,
       SUM(x) OVER (ORDER BY x % 3) AS running
FROM t ORDER BY rn;
-- over GROUP BY: the window sees the groups, an aggregate is a valid
-- argument or key — also when it is not in the SELECT list
SELECT g, RANK() OVER (ORDER BY SUM(x) DESC) AS r FROM t GROUP BY g ORDER BY r;
SELECT g, SUM(COUNT(*)) OVER () AS total_rows FROM t GROUP BY g;
SELECT g, SUM(MAX(x) - MIN(x)) OVER () FROM t GROUP BY g;
-- in the outer ORDER BY, inside an expression, anywhere a query can stand
SELECT id FROM t ORDER BY ROW_NUMBER() OVER (ORDER BY x DESC);
SELECT id, CASE WHEN RANK() OVER (ORDER BY x) = 1 THEN 'top' ELSE g END FROM t;
SELECT q.id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY x) AS r FROM t) q WHERE q.r <= 2;
```

A window function may be written wherever one belongs: in the top-level
statement, in a derived table, a CTE, a subquery, a branch of a set
operation, in `INSERT … SELECT`, under `EXPLAIN`; inside an expression
(`RANK() OVER (…) + 1`, a `CASE`, `IN`, `BETWEEN`, `LIKE`); and in the outer
`ORDER BY`. An `ORDER BY` key of the window may be any expression of the
source's columns (`OVER (ORDER BY x + 1)`, `OVER (ORDER BY -x)`).
`PARTITION BY` takes column names only — bare, or with their table or alias
(`PARTITION BY e.dept_id`). `NTILE(n)` is one of them.

The statement's `ORDER BY` / `LIMIT` / `OFFSET` apply after the window:
`… ROW_NUMBER() OVER (ORDER BY SUM(x) DESC) AS r FROM t GROUP BY g ORDER BY r
LIMIT 1` keeps the first group of the window's order, not of the group-key
order. A key that names no column of the source — `OVER (ORDER BY k)` where
`k` is a SELECT alias — raises `ColumnNotFound`, as in SQLite and
PostgreSQL; before 0.18.8 it was skipped and the rows came back unnumbered.

The source of the window may be a `JOIN` — `SELECT e.name, ROW_NUMBER()
OVER (PARTITION BY d.name ORDER BY e.sal DESC) AS rn FROM emp e JOIN dept d
ON e.dept_id = d.id` — with every kind of join and the statement's `WHERE`;
a derived table or a CTE may be one of its sides. A column is named as in
every join: `d.name` is exact, a bare name that exists on one side only needs
no qualifier, a bare name that exists on both sides is an error (`Ambiguous
column 'name' matches: d.name, e.name`). `SELECT DISTINCT` applies after the
window, as on every other path.

Over `GROUP BY`, an argument or key of a window that is a column the SELECT
list does not carry is read like the SELECT list of a grouped query reads a
column: `COUNT(e.id) OVER (PARTITION BY d.name)` next to `GROUP BY d.id,
e.id` counts, per department, the rows with an employee.

Before 0.18.9: a window over a `JOIN` was refused as a whole (`Window query
needs FROM table`); `DISTINCT` was dropped (`SELECT DISTINCT g, RANK() OVER
(PARTITION BY g ORDER BY x)` returned every row); `PARTITION BY t.g` did not
parse; `NTILE` was refused as unsupported; a column's alias was lost as the
output name (`SELECT id AS a, ROW_NUMBER() OVER (…) …` named the column
`id`) and `ORDER BY a` sorted by nothing — with `LIMIT` the wrong rows; a
qualified `ORDER BY` key picked an output column carrying its bare name
(`ORDER BY d.name` next to `e.name` sorted by the employee's name); and over
`GROUP BY` such a column as above gave `COUNT` 0 on every row and `SUM` /
`AVG` / `MIN` / `MAX` / `LAG` NULL. Regression:
`tests/test_window_over_join.rs`, `tests/test_window_distinct_partition_ntile.rs`,
`tests/test_window_over_group_by_arguments.rs`.

Before 0.18.8 only a window function directly in the SELECT list of the
top-level statement was evaluated: in a derived table, a CTE, a subquery, a
set operation, `INSERT … SELECT` or under `EXPLAIN` the statement failed
with `Window functions must be evaluated by executor` (in a scalar subquery
it returned NULL), a window function inside a `CASE` failed the same way,
one in the outer `ORDER BY` was dropped from the sort, an aggregate over
the groups (`SUM(COUNT(*)) OVER ()`) came out NULL, `RANK() OVER (ORDER BY
SUM(x))` ranked every group 1 unless `SUM(x)` was an aliased output column,
an expression key ordered by nothing, and the statement's `LIMIT` /
`OFFSET` / `ORDER BY` cut the groups before the window saw them. Regression:
`tests/test_window_over_group_by.rs`.

#### Aggregates: arguments, `WHERE`, `HAVING`

An aggregate function takes its own number of arguments — one for `SUM`,
`AVG`, `MIN`, `MAX`, `STDDEV`, `VARIANCE`, one or two for `COUNT` and
`GROUP_CONCAT`, two for `FIRST` / `LAST` — and a different number is an
error (`wrong number of arguments to function SUM()`). Before 0.18.8 the
first argument was used and the others dropped: `SUM(x, y)` summed `x`,
`MIN(a, b)` returned the minimum of `a`, `AVG(1, 2)` averaged the `1`.
SQLite's two-argument `MIN(a, b)` / `MAX(a, b)` — the smaller or larger of
the two, per row — is not available; write a `CASE` expression.

An aggregate belongs in the SELECT list, in `HAVING` or in `ORDER BY`. In
`WHERE` or in the `ON` of a join it is an error (`misuse of aggregate
function SUM()`); before 0.18.8 `WHERE SUM(x) > 0` returned no row.

`HAVING` without `GROUP BY` needs an aggregate function in the SELECT list:
`SELECT COUNT(*) FROM t HAVING COUNT(*) > 10` is one implicit group, kept
or dropped by the condition. `SELECT g FROM t HAVING 1 = 0` raises `HAVING
clause on a non-aggregate query` (the SQLite message), with or without an
aggregate inside the `HAVING` itself. Before 0.18.8 the clause was ignored
and every row came back; `SELECT DISTINCT x FROM t HAVING COUNT(*) > 0` came
back with the integers turned into tiny floats.

`HAVING` may name a `GROUP BY` key — the column or the same expression —
whether or not the SELECT list carries it: `SELECT MIN(h) FROM t GROUP BY g
HAVING g <= 10`, `SELECT COUNT(*) FROM t GROUP BY g % 2 HAVING g % 2 = 0`,
with a JOIN as the source too. Before 0.18.9 the name was looked up among
the output columns alone and every group was dropped: the answer was no row.

The one implicit group of an empty input is filtered like any other group:
`SELECT COUNT(*) FROM a JOIN b ON … WHERE <nothing matches> HAVING
COUNT(*) > 0` returns no row, and `… HAVING COUNT(*) = 0` returns `0`, with
an `ORDER BY` as well. Before 0.18.9 the condition was skipped — the row came
back whatever it said — and with an `ORDER BY` the row was lost. A grouped
statement that leaves no group keeps its columns (`COUNT(*)`, …).

`ORDER BY` may name an aggregate the SELECT list does not carry, over a JOIN
too: `SELECT SUM(b.v) FROM a JOIN b ON … ORDER BY COUNT(*)`. Before 0.18.9
that failed with `Aggregate function COUNT not yet implemented`.

An error inside `HAVING` is the statement's error (`… GROUP BY g HAVING
nosuch > 1` raises `Column not found: nosuch`); before 0.18.9 the statement
answered with no row. Regression: `tests/test_having_group_by_edges.rs`.

`STDDEV` / `VARIANCE` are the sample statistics (NULL for fewer than two
values), on every path. Before 0.18.8 a shape that left the positional
paths — `STDDEV(x)` next to a constant or a column that is not a group key,
`STDDEV(x) * 2` — aborted the process with a stack overflow. Regression:
`tests/test_aggregate_general_path_stddev.rs`.

A `GROUP BY` key may be a predicate — `g IS NULL`, `g IS NOT NULL`,
`g BETWEEN 1 AND 2` (or `NOT BETWEEN`), `g IN (1, 3)` (or `NOT IN`),
`s LIKE 'a%'` (or `NOT LIKE`) — alone or next to other keys, under an
alias or an ordinal, with `WHERE`, `HAVING` naming the key, and `ORDER BY`
the key or an aggregate:

```sql
SELECT g IS NULL, COUNT(*) FROM t GROUP BY g IS NULL ORDER BY 1;
SELECT s, g BETWEEN 1 AND 2, SUM(v) FROM t GROUP BY s, g BETWEEN 1 AND 2
 ORDER BY 1, 2;
```

The result column of such a key is named by its SQL text (`g IS NULL`,
`g NOT IN (1, 3)`), as in SQLite, and holds a boolean (`false` / `true`;
SQLite, which has no boolean type, gives `0` / `1`). Such a key goes
through the row path's grouping — the batch `GROUP BY` takes columns and
arithmetic keys. Before 0.18.9 the parser ended the key after the column
name and the statement failed with `Multiple statements are not
supported`; through an ordinal it grouped, but the SELECT item was refused
(`Non-aggregate expressions in SELECT with GROUP BY must be in GROUP BY
clause`). A key
that holds a subquery (`GROUP BY v IN (SELECT …)`) is not supported
(`Subquery evaluation must be done by executor`). Regression:
`tests/test_group_by_predicate_keys.rs`.

#### Deleted and updated rows on a table of several segments

A table lives in segments: a checkpoint leaves a large base, what is written
later goes to a tail. An `UPDATE` puts the new version into the tail and
leaves the old one in the base; a `DELETE` leaves the row in the base and a
tombstone in the tail. Every read sees the newest version of each row and no
deleted row, and the batch path of the default executor is no exception:
`SELECT SUM(v) FROM t`, `… GROUP BY g`, `… WHERE … ORDER BY v LIMIT n` take
the same time after a `DELETE` or an `UPDATE` as before it (1M rows: `SUM`
0.4 ms, `GROUP BY` 4–6 ms). Before 0.18.9 those statements left the batch
path as soon as the table had one tombstone and went row by row until the
next full merge — 25 ms and 130–160 ms on the same table — and
`SELECT COUNT(*) FROM t` with nothing else reads the row counter (6 µs on
any table).

The same holds for a two-table join with a `GROUP BY` (`SELECT d.zone,
COUNT(*), SUM(f.v) FROM facts f JOIN dim d ON f.d = d.id GROUP BY d.zone`:
9 ms before and after a `DELETE` or an `UPDATE`; before 0.18.9 it went row
by row as soon as either table had a tombstone, 208 ms), and three more
shapes are batch shapes now: `COUNT(DISTINCT col)` (1M rows: 0.7 ms with
one column, 4 ms as `SELECT g, COUNT(DISTINCT v) … GROUP BY g`; before,
76 ms and 141 ms), `SELECT DISTINCT col FROM t [WHERE …]` over plain
columns with no `ORDER BY` / `LIMIT` (3 ms, 6 ms with a `WHERE`; before,
70 ms and 94 ms — NULL is one value of the set, and the rows come in the
order of the scan, by the row id each one first appears at), and a `GROUP
BY` with no aggregate (`SELECT g FROM t GROUP BY g`, 2 ms; before, 101
ms). `SUM(DISTINCT …)` / `AVG(DISTINCT …)` are row shapes. Inside a
transaction these run on the same batch paths, with the transaction's own
writes applied (see [Transactions](./05-transactions.md)). Regression:
`tests/test_vec_distinct_shapes.rs`.

`… [WHERE …] ORDER BY <column> LIMIT n [OFFSET m]` keeps the k best rows
chunk by chunk (0.18.9): each chunk of the column runs its own selection
over `(sort key, row)` pairs and hands on its k smallest and the rows that
tie with them, so the final selection runs over a fraction of the table
instead of a 16 MB list of every row — and a sorted key (`ORDER BY id`), on
which a bounded heap pays a pop and a push per row, costs the same as a
shuffled one. 1M rows: `… WHERE v > 0 ORDER BY v DESC LIMIT 10` 4.4 → 1.9
ms; `… ORDER BY id DESC LIMIT 10` without a `WHERE` now takes this path
too when the SELECT list is plain numeric or `TIMESTAMP` / `DATE` columns
(4.6 → 1.2 ms; `SELECT id, v …` 6.3 → 1.2 ms). A text or blob column in the
SELECT list keeps to the path that projects the k rows off the segments. A
`BOOLEAN` sort key orders NULL first (ascending) and last (descending) like
the numeric ones, and rows that tie come in segment-and-row order; before
0.18.9 the batch top-k gave NULL the key of `false`, so `… ORDER BY b LIMIT
4` over four NULLs and three `false`s answered `[NULL, NULL, false, false]`.
Regression: `tests/test_vec_m4.rs`.

Before 0.18.9 `… WHERE … ORDER BY v LIMIT n` on such a table kept the OLD
version of an updated row: after `UPDATE t SET v = 99 WHERE id = 1`,
`SELECT id, v FROM t WHERE g > 0 ORDER BY v DESC LIMIT 3` answered with the
value from before the update, and after a bulk update the top rows were
wholly the wrong ones. Regression:
`tests/test_multisegment_version_visibility.rs`.

`SELECT DISTINCT … ORDER BY <expression> NULLS FIRST` (or `LAST`) sorts by
the expression and then drops the duplicates — an expression that is one of
the SELECT list's own, or one over a column the list does not carry. Before
0.18.9 the rows kept the order of the scan, and `LIMIT` / `OFFSET` cut the
wrong ones. Regression: `tests/test_distinct_order_by_nulls.rs`.

#### A column that does not exist is an error

Wherever a statement names a column that its table does not have — the
SELECT list, `WHERE`, an `ON` condition, `GROUP BY`, `HAVING`, `ORDER BY`,
inside an aggregate — the statement raises `Column not found: <name>`, as in
SQLite and PostgreSQL. Before 0.18.8 the name was checked in the `WHERE` of
a single table and in a plain SELECT list only; elsewhere it was read as
NULL: `COUNT(nosuch)` counted every row, `SUM(nosuch)` gave 0, `… GROUP BY g
HAVING nosuch > 1` gave no row, a window query's `SELECT …, nosuch` gave
NULL. Not checked: a name inside a subquery (it belongs to the subquery's
own tables), and the table part of a qualified name.

#### `NOT IN` an empty set; `BETWEEN` with a NULL bound; `IN (SELECT … LIMIT …)`

`x NOT IN (<empty set>)` is true for every row, NULL included — an empty
set holds no NULL to make the comparison unknown — and `x IN (<empty set>)`
is false for every row. `x NOT IN (5, NULL)` is true for `x < 5`, unknown
for `x >= 5`; `x BETWEEN 5 AND NULL` is unknown for every non-NULL `x`.
Before 0.18.8 the first gave no row at all (in `COUNT(*)` too) and `IN` an
empty set matched every row; a NULL bound made `BETWEEN` unknown for every
row, in the SELECT list as well. `LIMIT` / `OFFSET` in the subquery of an
`IN` are honored (`x IN (SELECT … ORDER BY x LIMIT 1 OFFSET 1)` is the
second value); before, the set was the subquery's whole result. Regression:
`tests/test_empty_in_set_and_null_bounds.rs`.

#### `LATEST BY` — one row per group

```sql
-- The most recent row per host
SELECT host, ts, v FROM metrics LATEST BY host ORDER BY host;
```

`LATEST BY` keeps one row per group of the listed columns. Recency is the
table's first `TIMESTAMP` column; on a table without one, the last-inserted
row of each group is kept. A row whose timestamp is NULL never displaces a
row that has one, and a group whose timestamps are all NULL falls back to
insertion order; ties keep the first row seen. `WHERE` is applied before
`LATEST BY`, and rows written inside the current transaction are visible to
it. Regression: `tests/test_latest_by_null_timestamp.rs`.

---

**Previous**: [Quick Start](./01-quick-start.md)
**Next**: [Batch Operations](./04-batch-operations.md)


## LIMIT and OFFSET

`LIMIT n OFFSET m` applies to the final result of the statement: skip `m`
rows, then keep at most `n`. `LIMIT` is the number of rows after the skip, so
`LIMIT 2 OFFSET 1` on a four-row result returns rows 2 and 3. This holds for
every shape — plain scans, `ORDER BY` by distance, `WHERE KNN_SEARCH(…)` /
`ST_KNN_3D(…)` / `ST_RADIUS_3D(…)` / `MATCH(…)`, aggregates, `GROUP BY`,
`JOIN`, subqueries and set operations — with and without indexes, inside a
transaction too.

- A query without `ORDER BY` has no guaranteed order, but its pages come
  from the same order as the unpaged result of that same query.
- An aggregate without `GROUP BY` is a single row: `LIMIT n OFFSET 1` (or
  any offset ≥ 1) returns no rows.
- `LIMIT 0` returns no rows and keeps the column names.

Regression: `tests/test_limit_offset_semantics.rs`.

## Prepared statements after DDL

`execute_prepared` parses a statement once and keeps it by its text. One of
the form `SELECT … FROM t WHERE <primary key> = ?`, `UPDATE t SET … WHERE
<primary key> = ?` or `DELETE FROM t WHERE <primary key> = ?` also keeps what
it worked out about the table — the schema, where the columns sit — to take a
short path. Since v0.18.8 that is worked out again whenever the catalog
changes: a table created or dropped, a column added, dropped or renamed.

Before, it was kept for as long as the statement stayed in the cache, so
after `DROP TABLE t; CREATE TABLE t (id INT PRIMARY KEY, name TEXT, v INT);`
a cached `SELECT v FROM t WHERE id = ?` answered with `name` — whatever sat
at v's old position — and a cached `UPDATE … SET v = ?` wrote there, without
a word. Regression: `tests/test_prepared_after_ddl.rs`.

## Parameterized LIMIT / OFFSET

```rust,ignore
db.execute_prepared("SELECT id FROM t ORDER BY id LIMIT ? OFFSET ?",
                    vec![Value::Integer(10), Value::Integer(20)])?;
```

Python: `db.query("SELECT ... LIMIT ? OFFSET ?", params=[10, 20])`.

Limits: set-operation results (UNION/EXCEPT/INTERSECT) do not support
parameterized LIMIT/OFFSET (plain SELECTs fully do); parameters must be
non-negative integers.

## Expressions

Parentheses, unary operators and `CASE` nest at most 10 levels deep. A chain
of one operator — `a + b + c …`, `a || b || c …`, comparisons joined with
`<->` — has at most 50 operators at one level; longer is refused with
`Expression nesting too deep` (v0.18.8). `AND` and `OR` chains have no such
limit: a `WHERE id = 1 OR id = 2 OR …` of thousands of terms is collected and
balanced while it is parsed, and answers like any other (before, a chain of a
few hundred terms exhausted the stack and the process was aborted — not an
error, a crash). A long list of values is still best written as `IN (…)`.

`%` takes float operands too: the remainder with the sign of the dividend,
as in PostgreSQL and MySQL (`7.5 % 2` is `1.5`, `-7 % 3` is `-1`, `7 % -3`
is `1`; SQLite truncates both operands to integers instead). A divisor of
zero is `Division by zero`, for a float divisor as for `/`, and a NULL
operand gives NULL. Before 0.18.9 a float operand was a type error that
some paths swallowed: `SELECT f % 2` answered NULL and `GROUP BY f % 2` put
every row into one group. `REPLACE(x, '', y)` returns `x` (before, `y` was
inserted between every two characters), and `ROUND` never returns a negative
zero (`ROUND(-0.4)` is `0`, not `-0`). Regression:
`tests/test_modulo_replace_round_edges.rs`.

## Python Hybrid Retrieval / Arrow

See [17-hybrid-arrow.md](17-hybrid-arrow.md).
