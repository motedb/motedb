# Transaction Management

MoteDB uses an MVCC + WAL architecture, providing full support for BEGIN / COMMIT / ROLLBACK / SAVEPOINT / RELEASE. By default, all SQL statements execute within implicit transactions. Finer-grained control is available through the API.

## Quick Example

```rust
use motedb::Database;

let db = Database::create("bank.mote")?;
db.execute("CREATE TABLE accounts (id INT PRIMARY KEY, balance INT)")?;
db.execute("INSERT INTO accounts VALUES (1, 500), (2, 300)")?;

let tx = db.begin_transaction()?;

db.execute("UPDATE accounts SET balance = balance - 100 WHERE id = 1")?;
db.execute("UPDATE accounts SET balance = balance + 100 WHERE id = 2")?;

db.commit_transaction(tx)?;
```

## Semantics: writes during an active transaction

Statements executed on the same session/database handle **while a transaction is
active join that transaction** (standard SQL behavior):

- `ROLLBACK` undoes all writes made since `BEGIN` — including statements issued
  through `db.execute(...)` without an explicit transaction parameter.
- `ROLLBACK TO SAVEPOINT sp` undoes writes made after `sp` was created; the
  commit afterwards keeps only the pre-savepoint writes.
- Writes made **before** `BEGIN` (plain auto-commit statements) are already
  durable and are never affected by a later rollback.

> Historical note: releases before 0.9.1 had auto-commit writes bypass MVCC
> (they survived rollback). That leak was fixed; the atomicity tests in
> `tests/test_acid_comprehensive.rs` now lock this behavior down.

### Reading your own writes

A query inside the transaction sees the rows it has inserted and updated, and
no longer sees the rows it has deleted. This holds for plain scans,
aggregates, `GROUP BY` / `HAVING`, window functions, `DISTINCT`, `JOIN`,
`LATEST BY`, subqueries, CTEs, derived tables, and every branch of `UNION` /
`INTERSECT` / `EXCEPT` — the result is the same before and after `COMMIT`.

`MATCH`, `KNN_SEARCH`, `ST_KNN_3D`, `ST_WITHIN_3D` and `ST_RADIUS_3D` in a
`WHERE` clause see those writes too. Their row sets are computed exactly over
"committed rows + this transaction's writes − its deletes", because the text,
vector and spatial indexes only contain committed data.

Ordering by distance sees the writes as well. `ORDER BY emb <-> …`,
`ORDER BY emb <=> …`, `ORDER BY loc <-> …` and `ORDER BY ST_DISTANCE_3D(…)` —
ascending or descending, with or without `LIMIT` / `OFFSET`, including the
`… AS d … ORDER BY d` spelling — rank the merged row set: a row inserted in
the transaction takes part in the ranking at its new position, a deleted row
is gone, an updated row is ranked by its current value. A `JOIN` whose `WHERE`
uses `MATCH`, `KNN_SEARCH` or a spatial predicate is evaluated over the merged
row sets of both sides in the same way.

While a table has uncommitted writes, these queries run over the merged row
set instead of the indexes, so they are slower than outside a transaction.
After `COMMIT` or `ROLLBACK` they use the indexes again.

## API Reference

| Feature | SQL | Rust API |
|------|-----|----------|
| Begin transaction | `BEGIN` | `db.begin_transaction()` |
| Commit transaction | `COMMIT` | `db.commit_transaction(tx_id)` |
| Rollback transaction | `ROLLBACK` | `db.rollback_transaction(tx_id)` |
| Savepoint | `SAVEPOINT sp1` | `db.savepoint(tx_id, "sp1")` |
| Rollback to savepoint | `ROLLBACK TO sp1` | `db.rollback_to_savepoint(tx_id, "sp1")` |
| Release savepoint | `RELEASE sp1` | `db.release_savepoint(tx_id, "sp1")` |

## Savepoint Example

```rust
let tx = db.begin_transaction()?;

db.execute("INSERT INTO orders VALUES (1001, 'Alice')")?;
db.savepoint(tx, "after_alice")?;

db.execute("INSERT INTO orders VALUES (1002, 'Bob')")?;
db.rollback_to_savepoint(tx, "after_alice")?; // Only undo Bob

db.commit_transaction(tx)?; // Alice is retained
```

## Auto-commit Mode

- Each SQL statement is automatically committed by default
- Use `BEGIN` or the API `begin_transaction()` to enter an explicit transaction
- Dropping the `Database` instance triggers an automatic `flush()`; uncommitted transactions will be rolled back

## Concurrency and Isolation

- MVCC: Read operations do not block write operations
- Write-write conflicts: The second transaction detects a version conflict at `commit` time and rolls back
- It is recommended to use `transaction_stats()` to monitor active transactions and conflict rates

```rust
let stats = db.transaction_stats();
println!("active={} committed={}"
    , stats.active_transactions
    , stats.total_committed);
```

## WAL & Checkpoint

- A committed write is written to the WAL first; when it is fsynced depends on
  `wal_config.durability_level` in `DBConfig`
- For latency-tolerant scenarios (logs, metrics) use
  `WALConfig::for_logging()` — writes are synced every 100 ms, a crash loses
  up to 100 ms of them
- For production data the default is right: `DurabilityLevel::GroupCommit`,
  which fsyncs before a write is acknowledged; `DBConfig::for_financial()`
  fsyncs each write on its own
- The levels are compared in
  [Installation & Configuration](./02-installation.md#durabilitylevel)

### What a checkpoint rewrites

A table is stored as a list of segments plus an in-memory write buffer; the
buffer becomes a new segment each time it is flushed. After a few small
writes a large table is therefore "one large base segment + a small tail".
A `checkpoint` (explicit, automatic, or the one `close()` runs) merges the
tail segments only — work proportional to what was written since the last
merge — and leaves the base segment as it is. The cost of a checkpoint, or of
a `close()`, after a small write does not grow with the size of the table.

Superseded row versions and delete tombstones inside the base segment stay
on disk, invisible to queries, until a full merge rewrites the table into one
segment. That happens when:

- the newer segments have grown to half the size of the base, at the next
  checkpoint;
- a query that finds three or more segments folds the tail segments into one
  first (proportional to the tail), and runs the full merge once the tail is
  that large; a table with a base segment and a single tail segment is read
  as it is;
- you run `VACUUM`: the explicit reclamation point, every table becomes one
  segment and all tombstones are dropped;
- `ALTER TABLE … ADD COLUMN` rewrites the segments into the new column
  layout.

A workload that keeps updating or deleting rows in small batches therefore
keeps their old versions on disk (invisible to queries) until the newer
segments reach half the size of the base segment or `VACUUM` runs — run
`VACUUM` when that space matters.

Apart from that tail merge, a statement does not rewrite a table in order to
read it, whichever path it takes: aggregates, `DISTINCT`, `GROUP BY`,
`JOIN`, `IN (SELECT …)`, derived tables, a `SELECT` without `WHERE` /
`ORDER BY` / `LIMIT`, `MATCH` and spatial nearest-neighbour queries without an
index, and `CREATE INDEX` / `CREATE VECTOR INDEX` / `CREATE TEXT INDEX` /
`CREATE SPATIAL INDEX` all read the segments as they are — every live row
once, its newest version. (`CREATE VECTOR INDEX` and `CREATE SPATIAL INDEX`
tidy the segments first under the rule above: with three or more segments, or
segments of similar size, they fold them into one before building.) Before
0.18.7 many of these statements merged all segments of the table first — an
aggregate over an expression, `GROUP BY` with such an aggregate, joins, a
scalar subquery in `WHERE`, `MATCH` and `ORDER BY <distance>` without an
index, some `UPDATE` / `DELETE`, a `SELECT` without clauses, `CREATE VECTOR
INDEX` and `CREATE SPATIAL INDEX` — and `close()` rewrote every table into
one segment: a full-table rewrite on every such statement once the table had
more than one segment.

Reading a table with a base segment and a small tail costs more than reading a
single segment where a fast path exists — on a table of one million rows
`SELECT g, COUNT(*) … GROUP BY g` took 7 ms on one segment and 127 ms on two,
`COUNT(*)` 0.2 ms and 10 ms — but far less than the full-table rewrite
(3.4–3.8 s on this table) each of those statements used to trigger. On a
table that is read a lot and written rarely, `VACUUM` brings it back to one
segment.

### A value that cannot be read

A merge copies every value of the old segments into the new one. When a value
cannot be read — a segment file truncated or torn, a column's bytes unreadable
— the merge stops at that value, before anything is written: the old segments
stay as they are, the manifest is not touched, and the table keeps answering
queries. What you see depends on the statement that ran the merge:

- `VACUUM` returns the error after its other steps —
  `table 't': the merge was stopped and the old segments were kept — segment
  12, row 3, column 1: … cannot be read: …`
- `ALTER TABLE … ADD COLUMN` returns the error and the column is not added
- a checkpoint (explicit, automatic, or the one `close()` runs) and a query
  that folds the tail segments write a warning to the log and carry on

A segment that stopped a merge is skipped by the next merge until the database
is reopened; the merge returns the same error at once instead of walking the
table again. Reads are not affected: a value that cannot be read is `NULL` to
a `SELECT`, and `MATCH` or a spatial nearest-neighbour query without an index
on that column returns an error. The old segments are intact, so the data is
whatever the damaged file still holds — repair it from a backup rather than
waiting for a merge.

Before 0.18.7 the merge wrote `NULL` for every value it could not read and
then retired the old segments: one checkpoint turned a damaged column into an
empty one for good, and `VACUUM` reported success. Regression:
`tests/test_unreadable_column.rs`.

### A segment file that cannot be opened

A segment file that does not open — a header or footer no writer produced (a
column count above what the header holds, a type tag nobody writes, a row map
outside the file), bytes that do not decode as their flag byte says, an I/O
error — is not loaded. Its rows are not in the table, and nothing pretends
otherwise:

- opening the database writes a warning to the log for each such file
- `db.doctor()` reports `table.<name>.segments` as `FAIL`, naming the file and
  the reason; `motedb-cli doctor <path>` prints the same report
- the file is left as it is, and the manifest still lists it
- while it exists the table takes no new rows: `INSERT`, `UPDATE` and `DELETE`
  on it fail with `table 't': segment 0000000012.sst cannot be opened (…) —
  its rows are not loaded, and a write would leave them out until the file is
  restored, or removed to give them up`. `CREATE INDEX`,
  `CREATE VECTOR INDEX`, `CREATE TEXT INDEX`, `CREATE SPATIAL INDEX`,
  `ALTER TABLE … ADD COLUMN` and `VACUUM` fail the same way, and an index
  whose build was refused leaves nothing behind — not in memory, not on disk —
  so it can be created once the file is back. A checkpoint and a query still
  fold the tail segments — that merge keeps its tombstones and forgets
  nothing — and skip the one that would rewrite the table.

What went wrong before, on 0.18.6, when the table kept taking writes: an
`INSERT` of a primary key that lives in the damaged file was accepted — the
table does not show that row — and once the file was put back the new row had
taken the old one's place, with no error. `ALTER TABLE … ADD COLUMN` succeeded
and rewrote the segments that were loaded; with the file back, `COUNT(*)`
returned 0 while a lookup by key returned rows, and the new column was `NULL`
on the restored rows instead of its default. A merge that drops tombstones
and an index build are refused for the same reason: both would be done
without the rows of that file and look complete.

To repair: close the database and put the file back from a backup — a good
copy of that same file. The next `open()` loads it and the table takes writes
again. To give the rows up: close the database and delete the file. From then
on `doctor()` reports it on every `open()` (`FAIL`, `… are in the manifest but
missing`) and a shared read-only open refuses the database; the table itself
reads and writes as before. Do not put that file back afterwards — a row
written since may hold the same key as one of its rows. Rows committed before
the damage and still in the WAL are written to the table when the database is
opened, as always.

Before 0.18.7 such a file was skipped without a word: the table looked
smaller, `doctor()` passed, writes and `ALTER TABLE` went through as above, a
header with too many columns crashed the process at `open()`, and `DROP
TABLE` left the file in the directory. Regression:
`tests/test_segment_file_damage.rs`.

The same suite covers the bytes inside a segment that does open:

- a column whose compressed bytes do not decompress is a column that cannot be
  read: `NULL` to a `SELECT`, an error from a merge (`… its bytes are flagged 2
  (zstd) but do not decode: …`) and from a nearest-neighbour query on it,
  instead of an empty answer
- a point read stays inside the column's own entry of the file: an entry that
  is too short reads as `NULL`, not as the next column's bytes
- a vector column whose stored dimension does not fit its bytes is reported
  (`the vector column 'emb' of table 'v' cannot be read: …`) instead of the
  segment being skipped and the query returning no rows

### How an index file is rewritten

A column index and the postings of a full-text index are each one B-tree
file: a header with the page table, the pages after it. When the tree has
changed since its last full write, a checkpoint, `close()` and `CREATE INDEX`
rewrite such a file as a whole — into a temporary file next to it
(`<name>.tmp`), synced, then renamed over the old one. An index nothing was
written to is left alone: a checkpoint with nothing to flush does not touch
its file. A process killed during the rewrite leaves the old file or the new
one, never a mix; a `.tmp` file left behind is removed the next time the index
is opened. While a checkpoint runs there are briefly two copies of each index
file it rewrites on disk — plan for that space. When an index file is opened
it is checked against the file's length; one that is shorter than its page
table is rebuilt from the table. Before 0.18.7 the rewrite happened in place:
a kill in the middle left an old page table over a new file, and after the
reopen a column index reported "Page … not found in page table" while a
full-text index answered `MATCH` with fewer rows, or none, without an error.
Regression: `tests/test_index_crash_semantics.rs`.

### What happens to an index at open

The header of an index file says two things about its pages: how many entries
the leaves hold, and which pages carry overflow data. So opening one reads
its header and no page — the first page is read by the first query that
needs it. (Before 0.18.7 the first 16 bytes of every page were read at every
`open()`, to tell overflow pages from the others — about 0.3 s for two column
indexes of a million rows each.)

A column index file is then used as it is only when all of this holds: the
last close was clean, the table had no WAL replay, no write into the index
has failed, the file was not written by a release before 0.18.7 — and, the
check that makes the rest shortcuts, its entry count equals the number of
live rows whose value in that column is not `NULL`. That count is one walk
over the column, about 10 ms per million values. Anything else is rebuilt
from the table before `open()` returns; one that cannot be rebuilt is left
out of service — queries scan the table — until the next checkpoint manages
it. A full-text index is checked the same way, by its row count.

Before 0.18.7 every `open()` rebuilt every column index from the table, also
after a clean close, and every `close()` wrote each of them out again. For a
database with two column indexes of a million rows each (release build, best
of five, with other applications using the machine): `open()` 523 ms → 56 ms,
`close()` 488 ms → 7 ms.

`close()` also tells its background threads to stop and waits for them; the
wait ends as soon as they have stopped. Before 0.18.7 it was a fixed wait of
about 100 ms — a database without indexes took 32–120 ms to close after a
bulk load of a million rows, and takes 15–18 ms now.

### Dropping an index or a table

`DROP INDEX` and `DROP TABLE` remove the index itself, its entry in the index
registry and its files under `indexes/`. Creating an index again under a
dropped name builds it from the rows that are in the table at that point.
Before 0.18.7 the files stayed on disk: the space was not reclaimed, a
dropped vector index was loaded again at the next open, and a full-text index
created again under a dropped name went on using the postings it had when
they were last written — rows updated since then were still found by their
old text. `DROP TABLE` also decided which indexes belong to the table by
looking at their names, so an index with a name of its own stayed in memory
and an index of another table whose name happened to contain `_<table>` was
evicted.

An index made with `create_column_index`, `create_vector_index` or
`create_text_index` is registered like one made with a statement: `SHOW
INDEXES` lists it and `DROP INDEX` removes it. Before 0.18.7 those three
calls left the index unregistered — `SHOW INDEXES` did not list it, `DROP
INDEX` could not remove it, `DROP TABLE` left it behind, and after a crash
it was not rebuilt. A full-text index made with `create_text_index` also
indexed only the rows written after its creation. Opening a database that
has such an index registers it and rebuilds it from the table once.

Regressions: `tests/test_checkpoint_small_write_semantics.rs`,
`tests/test_multisegment_read_no_rewrite_semantics.rs`,
`tests/test_multisegment_live_rows_semantics.rs`,
`tests/test_drop_index_semantics.rs`,
`tests/test_rust_index_api_semantics.rs`.

## Performance Recommendations

- Group bulk writes in a single transaction (reduces WAL flushes)
- Use savepoints only when needed to avoid excessive metadata overhead
- For long-running queries, consider executing on a replica or snapshot

## Troubleshooting

| Problem | Solution |
|------|----------|
| Slow transaction commits | A write-write conflict rolls the second transaction back at commit time — retry it; for logs and metrics `WALConfig::for_logging()` syncs every 100 ms instead of per commit |
| Recovery failure | Verify WAL directory permissions / available disk space, run `db.execute("CHECKPOINT")` |

---

---

## Concurrency & Recovery Fix History

The concurrency and crash-recovery hardening history (write-write
conflict detection, transfer-drift root cause, kill-double-visibility)
is documented internally in
[design/2026-10-txn-fix-log.md](./design/2026-10-txn-fix-log.md);
user-visible guarantees: concurrent writers never lose committed
updates (first-committer-wins conflict error on write-write
intersection — retry the transaction), and post-crash recovery is
exact (soak-verified). Each fix has a named regression test in
`tests/`.

- Previous: [04 Batch Operations](./04-batch-operations.md)
- Next: [06 Index Overview](./06-indexes-overview.md)
