# API Reference

Complete API documentation for MoteDB.

## 1.0 API Freeze List

The following surfaces enter semver freeze at 1.0 (policy: root
[VERSIONING.md](../VERSIONING.md)); everything outside the list is an
internal implementation detail with no compatibility promise.

**Rust crate `motedb`** — frozen surface (all current public items, no
narrowing):

- Entry types: `motedb::Database` (all methods in this file),
  `motedb::MoteDB`, `motedb::QueryResult / StreamingQueryResult /
  ForEachResult / StreamingControl`
- Config: `motedb::DBConfig / AutoCheckpointConfig / DurabilityLevel /
  LSMConfig / WALConfig`
- Types: `motedb::types::{Value, ColumnType, ColumnDef, TableSchema,
  IndexType, Timestamp, Date, Text, Blob(=ArcBytes), Vector(=ArcVec),
  Geometry, TTLDuration, TableType}`
- Errors: `motedb::{Result, MoteDBError(=StorageError)}` — both
  `StorageError` and `Value` are `#[non_exhaustive]`: new variants may be
  added in a minor release, downstream `match`es must carry a `_` arm
  (bindings map unknown variants to their null representation)
- Ecosystem interop: `EXPORT/IMPORT PARQUET`, `EXPORT LEROBOT`
  (feature `parquet`), the `motedb::tokenizers` plugin system
- Explicitly **not** frozen: `motedb::ffi` (experimental C ABI, see the
  lib.rs header) and the internal structures of `motedb::storage / index /
  sql / database / catalog` — public only for crate organization; they may
  change within 1.x. Use only the entry points above.

Freeze baseline: `docs/api/` (cargo-public-api listing; additions allowed,
removals/signature changes only in 2.0).

**Node package `motedb` (17 members)**: `new Database(path)` /
`Database.open_readonly / open_snapshot` (static) / instance `execute ->
ExecResult / query / executeMany -> ExecResult / insertArrays / hybridSearch
/ begin / commit / rollback / checkpoint / backup_to / export_snapshot /
close / doctor`. Frozen behaviors: Date values ↔ `'YYYY-MM-DD'` strings,
BLOB ↔ base64, float parameters are never truncated. `executeMany`,
`insertArrays` and `hybridSearch` mirror the Python binding's
`executemany` / `insert_arrays` / `hybrid_search` (same semantics, camelCase).

## Database Struct

```rust
pub struct Database {
    inner: Arc<MoteDB>,
}
```

## Lifecycle Management

### create

Create a new database.

```rust
pub fn create<P: AsRef<Path>>(path: P) -> Result<Self>
```

**Example**:
```rust
let db = Database::create("myapp.mote")?;
```

### create_with_config

Create a database with custom configuration.

```rust
pub fn create_with_config<P: AsRef<Path>>(
    path: P,
    config: DBConfig
) -> Result<Self>
```

**Example**:
```rust
let config = DBConfig {
    row_cache_size: Some(10_000),
    max_result_rows: Some(500_000),
    ..Default::default()
};
let db = Database::create_with_config("myapp.mote", config)?;
```

A configuration that is not valid (`num_partitions` is not a power of two,
`lsm_config.memtable_size_limit` is 0, …) is rejected with an error. The
fields are listed under [DBConfig](#dbconfig); the presets are compared in
[Installation & Configuration](./02-installation.md#presets).

### open

Open an existing database.

```rust
pub fn open<P: AsRef<Path>>(path: P) -> Result<Self>
```

**Example**:
```rust
let db = Database::open("myapp.mote")?;
```

> **In-process shared handles**: a second `open()` on the same path in
> the same process does not error — it attaches to the existing engine
> instance (shared-handle registry; flock is per open-file-description,
> so an in-process reopen would otherwise misreport "already open"). Two
> handles behave as **one connection**:
> - after handle A runs `BEGIN`, plain queries on handle B execute inside
>   A's active transaction (they see its uncommitted writes —
>   read-your-writes connection semantics, not a dirty read);
> - there is no isolation between handles; use transaction boundaries or
>   a single handle when you need isolation.
> **Cross-process** opens are mutually excluded by an flock on the
> `.lock` file: the second process's open fails with "Database is
> already open by another process".

### open_with_config

Open an existing database with a configuration.

```rust
pub fn open_with_config<P: AsRef<Path>>(path: P, config: DBConfig) -> Result<Self>
```

**Example**:
```rust
let db = Database::open_with_config("myapp.mote", DBConfig::for_edge())?;
```

### open_readonly / open_shared_readonly

`open_readonly(container)` opens a MOTESNAP container file read-only: it is
extracted once into a cache directory under the system temp dir, every write
is refused, and any number of readers can share it.

`open_shared_readonly(path)` opens a database directory with a shared lock,
so that several processes read it while no process has it open for writing.
It requires a clean close beforehand and errors otherwise — open the database
once in write mode and close it, or run `CHECKPOINT`.

### flush

Flush all data to disk.

```rust
pub fn flush(&self) -> Result<()>
```

**Example**:
```rust
db.execute("INSERT INTO users VALUES (1, 'Alice', 25)")?;
db.flush()?;  // Ensure data is persisted
```

### backup_to

Online backup: copy a consistent point-in-time snapshot of the whole
database to a new directory while the database stays open. Concurrent
autocommit writes pause for the duration of the copy; every transaction
committed before the call is present in the snapshot. The copy is
fsync'd file-by-file, so it is durable the moment the call returns.

```rust
pub fn backup_to<P: AsRef<Path>>(&self, dest: P) -> Result<()>
```

**Example**:
```rust
// Back up a running robot's database to external storage.
db.backup_to("/mnt/usb/robot_backup")?;

// ... later, possibly on another device — restore is just open():
let db = Database::open("/mnt/usb/robot_backup")?;
```

`dest` is normalized with the same `.mote` convention as `open()`, so the
snapshot is opened from the exact path passed in. `dest` must not already
exist. If a flush/checkpoint is in progress the call errors — retry.

### checkpoint

Write out the WAL and merge the tail segments of every table. What it
rewrites — and what it leaves on disk — is described in
[Transaction Management](./05-transactions.md#wal--checkpoint).

```rust
pub fn checkpoint(&self) -> Result<()>
```

**Example**:
```rust
db.execute("INSERT INTO users VALUES (1, 'Alice', 25)")?;
db.checkpoint()?;
```

`checkpoint_full()` also rebuilds the indexes; it is the slower variant that
`close()` uses to make sure the indexes are complete. A missing timestamp
index is rebuilt from the table's data, whatever the table is stored as.

A `TIMESERIES … TTL` table is purged at every checkpoint (and at open): the
expired rows are deleted the way `DELETE` deletes — each one leaves the row
cache, the primary-key cache and every index, and has its log record — in
batches of 10,000 rows, so a large purge does not hold all of its rows at
once. Column indexes on the table cost it about nothing extra
(v0.18.8). Before 0.18.8 the purge wrote the tombstones alone: a purged row
stayed in the row cache and in the indexes, and its primary key could not be
inserted again until the database was reopened.

### close

Close the database (explicit call; normally handled automatically by Drop).

```rust
pub fn close(&self) -> Result<()>
```

## SQL Operations

### query

Execute a `SELECT` and return its rows — shorthand for
`execute(sql)?.materialize()` with the `Select` rows taken out.

```rust
pub fn query(&self, sql: &str) -> Result<Vec<Vec<Value>>>
```

**Example**:
```rust
let rows = db.query("SELECT id, name FROM users WHERE age > 18")?;
for row in &rows {
    println!("{:?} {:?}", row[0], row[1]);
}
```

**Returns**: one `Vec<Value>` per row, in the order of the SELECT list; an
empty `Vec` for a statement that returns no rows.

### execute

Execute any SQL statement.

```rust
pub fn execute(&self, sql: &str) -> Result<StreamingQueryResult>
```

`execute` returns a streaming result; `materialize()` collects it into a
`QueryResult` (an enum — see [QueryResult](#queryresult)):

**Example**:
```rust
db.execute("CREATE TABLE users (id INT, name TEXT)")?;
db.execute("INSERT INTO users VALUES (1, 'Alice')")?;
let result = db.execute("UPDATE users SET name = 'Bob' WHERE id = 1")?.materialize()?;
println!("{} row(s) changed", result.affected_rows());
```

A large `SELECT` can be consumed row by row without materializing it:

```rust
use motedb::StreamingControl;

let outcome = db
    .execute("SELECT id, name FROM users")?
    .for_each(
        |_columns, row| {
            println!("{:?}", row);
            Ok(StreamingControl::Continue)
        },
        None,
    )?;
println!("{} row(s)", outcome.rows_processed);
```

The callback sees the column names and one row; return
`Ok(StreamingControl::Break)` to stop early — the row it returns on counts as
processed. The third argument caps the number of rows delivered (`None` = no
cap; `0` delivers nothing). `outcome.rows_processed` is how many rows the
callback saw. `outcome.has_more` says whether the statement had rows left to
deliver: `true` when the cap or `max_result_rows` stopped it, `false` when
the result ran out or the statement's own `LIMIT` did. With `ORDER BY` the
callback gets the first rows of the sorted result, not the first rows the
scan produced. The statement set is described in
[SQL Operations](./03-sql-operations.md).


### begin_transaction

Begin a new transaction.

```rust
pub fn begin_transaction(&self) -> Result<u64>
```

**Returns**: Transaction ID

**Example**:
```rust
let tx_id = db.begin_transaction()?;
db.execute("INSERT INTO users VALUES (1, 'Alice', 25)")?;
db.commit_transaction(tx_id)?;
```

### commit_transaction

Commit a transaction.

```rust
pub fn commit_transaction(&self, tx_id: u64) -> Result<()>
```

**Example**:
```rust
let tx_id = db.begin_transaction()?;
db.execute("INSERT INTO users VALUES (1, 'Alice', 25)")?;
db.commit_transaction(tx_id)?;
```

### rollback_transaction

Roll back a transaction.

```rust
pub fn rollback_transaction(&self, tx_id: u64) -> Result<()>
```

**Example**:
```rust
let tx_id = db.begin_transaction()?;
db.execute("INSERT INTO users VALUES (1, 'Alice', 25)")?;
db.rollback_transaction(tx_id)?;  // Undo all changes
```

### savepoint

Create a savepoint (a checkpoint within a transaction).

```rust
pub fn savepoint(&self, tx_id: u64, name: &str) -> Result<()>
```

**Example**:
```rust
let tx_id = db.begin_transaction()?;
db.execute("INSERT INTO users VALUES (1, 'Alice', 25)")?;
db.savepoint(tx_id, "sp1")?;

db.execute("INSERT INTO users VALUES (2, 'Bob', 30)")?;
db.rollback_to_savepoint(tx_id, "sp1")?;  // Only roll back Bob

db.commit_transaction(tx_id)?;  // Alice is kept
```

### rollback_to_savepoint

Roll back to a savepoint.

```rust
pub fn rollback_to_savepoint(&self, tx_id: u64, name: &str) -> Result<()>
```

### release_savepoint

Release a savepoint.

```rust
pub fn release_savepoint(&self, tx_id: u64, name: &str) -> Result<()>
```

## Batch Operations

Every path here checks the primary keys of its rows against the table — also
right after a reopen, when the in-memory key cache is empty: a key a row holds
fails the call as a duplicate before anything is written, a key that cannot be
stored (see [Primary keys](./03-sql-operations.md#primary-keys)) is refused
with the same message as everywhere else. Before 0.18.8 the batch paths
trusted the cache alone and wrote over a row whose key they inserted again.

### batch_insert_map

Batch insert rows (using HashMap; 10-20x faster than row-by-row insertion).

```rust
pub fn batch_insert_map(
    &self,
    table_name: &str,
    sql_rows: Vec<SqlRow>
) -> Result<Vec<RowId>>
```

**Parameters**:
- `table_name`: Table name
- `sql_rows`: `Vec<HashMap<String, Value>>`

**Returns**: List of inserted row IDs

**Example**:
```rust
let mut rows = Vec::new();
for i in 0..1000 {
    let mut row = HashMap::new();
    row.insert("id".to_string(), Value::Integer(i));
    row.insert("name".to_string(), Value::Text(format!("User{}", i).into()));
    rows.push(row);
}

let row_ids = db.batch_insert_map("users", rows)?;
```

### batch_insert_with_vectors_map

Batch insert rows with vectors (automatically builds vector indexes).

```rust
pub fn batch_insert_with_vectors_map(
    &self,
    table_name: &str,
    sql_rows: Vec<SqlRow>,
    vector_columns: &[&str]
) -> Result<Vec<RowId>>
```

**Example** (table `documents` with an `embedding VECTOR(128)` column):
```rust
use motedb::types::ArcVec;

let mut rows = Vec::new();
for i in 0..1000 {
    let mut row = HashMap::new();
    row.insert("id".to_string(), Value::Integer(i));
    row.insert("embedding".to_string(), Value::Vector(ArcVec::new(vec![0.1; 128])));
    rows.push(row);
}

let row_ids = db.batch_insert_with_vectors_map(
    "documents",
    rows,
    &["embedding"]
)?;
```

### Python: `insert_arrays` / `fetch_arrays`

The Python binding's columnar fast paths (Node mirrors them as `insertArrays`;
the docstrings in `bindings/python/src/lib.rs` carry the same text, see
`help(motedb.Database.insert_arrays)`).

**`insert_arrays(table, columns) -> int`** — `columns` is a dict
`{column_name: numpy array or list}` (or a sequence of `(column_name, values)`
pairs), all of the same length. Names match the schema case-insensitively;
omitted columns are inserted as NULL, an omitted auto-increment primary key
gets its auto id. 1-D numpy arrays of `i1`–`i8`, `u1`–`u8`, `f4`, `f8` give one
scalar per row, 1-D unicode arrays give TEXT, 2-D float or integer arrays give
one VECTOR per row; lists of `str`, `int` or `float` work too, mixed lists are
converted per value (`None` → NULL). numpy arrays are read with one
`tobytes()` copy, without per-element Python objects; big-endian dtypes raise
`ValueError`. Returns the number of inserted rows.

**`fetch_arrays(sql, params=None) -> (columns, dict)`** — runs a SELECT and
returns `{column_name: values}`. Homogeneous columns without NULLs come back as
numpy arrays: INTEGER / TIMESTAMP → `'<i8'` (TIMESTAMP in microseconds),
FLOAT → `'<f8'`, BOOLEAN → `'bool'`; without numpy they are `bytes` objects
for `np.frombuffer`. TEXT columns are lists of `str`; columns with NULLs, mixed
types, VECTOR or SPATIAL values are lists of Python objects (`None` for NULL).

## Index Management

### create_column_index

Create a column index on a column — the same index as
`CREATE INDEX users.email ON users (email)`. It is registered under the name
`users.email`: `SHOW INDEXES FROM users` lists it and `DROP INDEX "users.email"`
removes it. Called for a column that already has a column index, it does
nothing. The column can be of any type but BLOB, VECTOR and GEOMETRY; a
column of one of them, or a table or a column that does not exist, is an error and leaves
nothing behind. (Before 0.18.7 a missing table or column returned `Ok` and
created nothing, and an index on a BOOLEAN, TIMESTAMP or DATE column was
created without the rows the table already had.)

```rust
pub fn create_column_index(&self, table_name: &str, column_name: &str) -> Result<()>
```

**Example**:
```rust
db.create_column_index("users", "email")?;

// Reads the index
let row_ids = db
    .query_by_column("users", "email", &Value::Text("alice@example.com".into()))?;
```

The index answers queries as soon as the call returns, and every later write
maintains it. When a write cannot update it, the row is stored all the same
and the index is taken out of service until it has been rebuilt from the
table — at the next checkpoint, at `close()` or at the next `open()`; until
then `query_by_column` returns its "not found" error and SQL falls back to a
scan. [Column Index](./07-column-index.md) has the details.

### create_vector_index

Create a vector index (for KNN similarity search).

```rust
// Database
pub fn create_vector_index(&self, index_name: &str, dimension: usize) -> Result<()>

// MoteDB — the metric is None (L2) or Some("cosine")
pub fn create_vector_index(
    &self,
    index_name: &str,
    dimension: usize,
    metric: Option<&str>
) -> Result<()>
```

The name follows the `{table}_{column}` convention — that is how the table and
the column are resolved; the longest table name wins, so table names with
underscores work. Like the SQL form, the index is registered: `SHOW INDEXES`
lists it and `DROP INDEX` removes it.

**Example** (table `docs` with an `embedding VECTOR(128)` column):
```rust
db.create_vector_index("docs_embedding", 128)?;

// SQL vector search; the query vector has the column's dimension
let query: Vec<f32> = (0..128).map(|i| i as f32 / 128.0).collect();
let literal: Vec<String> = query.iter().map(|x| x.to_string()).collect();
let results = db.query(&format!(
    "SELECT * FROM docs ORDER BY embedding <-> [{}] LIMIT 10",
    literal.join(",")
))?;
```

Tuning and the rebuild rules: [Vector Index](./08-vector-index.md).

### create_text_index

Create a full-text index (for BM25 text search).

```rust
pub fn create_text_index(&self, index_name: &str) -> Result<()>
```

The name follows the `{table}_{column}` convention — that is how the table and
the column are resolved. The rows the table already has are indexed, as with
the statement; the index is registered, so `SHOW INDEXES` lists it and
`DROP INDEX` removes it. Calling it for a name that already exists does
nothing. A name that matches no table and column gives an index of its own,
maintained by hand with `insert_text` / `delete_text`; it is not registered,
and it is gone after a reopen.

**Example** (table `articles` with a `content TEXT` column):
```rust
db.create_text_index("articles_content")?;

let results = db.query(
    "SELECT * FROM articles WHERE MATCH(content, 'rust database')"
)?;
```

### create_text_index_with_tokenizer

Create a full-text index with a tokenizer of its own — the Rust form of
`CREATE TEXT INDEX … USING TOKENIZER …`.

```rust
pub fn create_text_index_with_tokenizer(
    &self,
    index_name: &str,
    tokenizer: Option<(String, Option<usize>)>,
) -> Result<()>
```

`Some(("ngram".into(), Some(2)))` is `ngram(2)`, `Some(("whitespace".into(),
None))` is `whitespace`; `None` is the default tokenizer, as
`create_text_index`. Everything else is as there.

The tokenizer is stored with the index (`indexes/<name>.tokenizer`): every
`open()` loads the index with it, and an index that has to be built again at
`open()` is built again with it. Before 0.18.8 it existed for the one run
that created the index — after a reopen the index was loaded with the default
tokenizer, `MATCH` tokenized the query with it, and rows written later were
indexed with it too, so a `ngram(2)` index answered a `MATCH` with one row
before a reopen and with none after. An index made by 0.18.7 or an
earlier release with `USING TOKENIZER` carries no record of its tokenizer and
is read with the default one, as those releases did after a reopen: drop it
and create it again to have it work in its own tokenizer. See
[Text Index](./09-text-index.md#tokenizer-configuration).

**Example**:
```rust
db.create_text_index_with_tokenizer("zh_content", Some(("ngram".into(), Some(2))))?;

let results = db.query("SELECT * FROM zh WHERE MATCH(content, '机器人')")?;
```

Tokenizers and the statement form: [Text Index](./09-text-index.md).

### create_ioctree_index

Create a spatial (i-Octree) index for a column of 3D points. The name follows
the `{table}_{column}` convention — that is how the table and the column are
resolved. The SQL form `CREATE SPATIAL INDEX name ON table (column)` takes an
explicit name and column and is what most applications use.

```rust
pub fn create_ioctree_index(&self, index_name: &str) -> Result<()>
```

**Example** (table `locations`, `GEOMETRY` column `coords`):
```rust
db.create_ioctree_index("locations_coords")?;

let results = db.query(
    "SELECT * FROM locations WHERE ST_KNN_3D(coords, 116.0, 39.0, 0.0, 10)"
)?;
```

The queries are listed in [Spatial Index](./10-spatial-index.md).

### drop an index

There is no Rust method for this; use SQL:

```rust
db.execute("DROP INDEX users_email")?;   // ON <table> may follow the name
```

`DROP INDEX` removes the index, its entry in the index registry and its files
under `indexes/`; an index created again under that name starts empty. It
cannot run inside a transaction.

## Query API

### query_by_column

Query by column value (uses column index for equality lookups).

```rust
pub fn query_by_column(
    &self,
    table_name: &str,
    column_name: &str,
    value: &Value
) -> Result<Vec<RowId>>
```

Both this and `query_by_column_range` read the column index of the column:
create one first (`create_column_index` or `CREATE INDEX`), otherwise they
return an error. The same error is returned while an index is out of service —
between a write that could not update it and its rebuild at the next
checkpoint.

**Example**:
```rust
db.create_column_index("users", "email")?;

let row_ids = db.query_by_column(
    "users",
    "email",
    &Value::Text("alice@example.com".into())
)?;
```

### query_by_column_range

Query by column range (uses column index). Both bounds are inclusive, and
they follow the order of the values: a negative number comes before zero, a
timestamp before 1970 before 1970. Before 0.18.7 a range that crossed zero
on an `INT` column, or 1970 on a `TIMESTAMP` or `DATE` column, returned no
row ids; an index file from such a release is rebuilt the first time it is
opened with 0.18.7.

```rust
pub fn query_by_column_range(
    &self,
    table_name: &str,
    column_name: &str,
    start: &Value,
    end: &Value
) -> Result<Vec<RowId>>
```

**Example**:
```rust
db.create_column_index("users", "age")?;

let row_ids = db.query_by_column_range(
    "users",
    "age",
    &Value::Integer(20),
    &Value::Integer(30)
)?;
```

### vector_search

Vector KNN search.

```rust
pub fn vector_search(
    &self,
    index_name: &str,
    query: &[f32],
    k: usize
) -> Result<Vec<(RowId, f32)>>
```

**Returns**: List of `(row_id, distance)` tuples

**Example**:
```rust
let query_vec = vec![0.1; 128];
let results = db.vector_search("docs_embedding", &query_vec, 10)?;

for (row_id, distance) in results {
    println!("RowID: {}, Distance: {}", row_id, distance);
}
```

### text_search_ranked

Full-text search (BM25 ranked).

```rust
pub fn text_search_ranked(
    &self,
    index_name: &str,
    query: &str,
    top_k: usize
) -> Result<Vec<(RowId, f32)>>
```

**Returns**: List of `(row_id, bm25_score)` tuples

**Example**:
```rust
let results = db.text_search_ranked("articles_content", "rust database", 10)?;

for (row_id, score) in results {
    println!("RowID: {}, BM25 Score: {}", row_id, score);
}
```

### query_timestamp_range

Time-series range query.

```rust
pub fn query_timestamp_range(
    &self,
    start: i64,
    end: i64
) -> Result<Vec<RowId>>
```

**Example** (`TIMESTAMP` values are microseconds since the Unix epoch):
```rust
let start_ts = 1_609_459_200_000_000;  // 2021-01-01 00:00:00 UTC
let end_ts = 1_640_995_200_000_000;    // 2022-01-01 00:00:00 UTC
let row_ids = db.query_timestamp_range(start_ts, end_ts)?;
```

Both bounds are inclusive and may be negative: timestamps before 1970 are
indexed like any other, and a range that crosses the epoch — up to
`i64::MIN..=i64::MAX` — returns every row in it. Before 0.18.7 such a range
returned no rows.

The index is the database's — one file — and holds row ids without a table:
the ids of rows of every table with a `TIMESTAMP` column, whichever table
they belong to. A range returns an id once, however many of those tables have
a row under it, so read the rows from the table in question
(`get_row(table, id)`), and expect `None` from the others. SQL does not use
this index: a range predicate on a `TIMESTAMP` column is answered from the
table's own order.

An entry belongs to a table only through the row under its id, which is why
the index waits for the whole database to drop what is gone. A `DELETE` takes
its row's entry out at once, and so (v0.18.8) do the other two ways a row
goes: `DROP TABLE` takes the table's entries out, and `forget_missing_segments`
takes out the entries of the rows it gave up — once no table has a segment
that cannot be read; until then they stay, because a row in a segment that
cannot be read is not a dead one. Before 0.18.8 those entries stayed for
good, and after a reopen, when the row ids were handed out again, the range
answered with the new rows.

## Statistics

### vector_index_stats

Get vector index statistics.

```rust
pub fn vector_index_stats(
    &self,
    index_name: &str
) -> Result<VectorIndexStats>
```

Returns an error when no vector index of that name is loaded (dropped, or failed to
load at open).

**Returns**:
```rust
pub struct VectorIndexStats {
    pub total_vectors: usize,
    pub dimension: usize,
    pub cache_hit_rate: f32,
    pub memory_usage: usize,
    pub disk_usage: usize,
}
```

`memory_usage` and `disk_usage` are in bytes.

**Example**:
```rust
let stats = db.vector_index_stats("docs_embedding")?;
println!("Total vectors: {}", stats.total_vectors);
println!("Memory usage: {} bytes", stats.memory_usage);
```

### transaction_stats

Get transaction statistics.

```rust
pub fn transaction_stats(&self) -> TransactionStats
```

**Returns**:
```rust
pub struct TransactionStats {
    pub active_transactions: u64,
    pub total_committed: u64,
    pub total_versions: u64,
    pub total_rows_with_versions: u64,
    pub avg_versions_per_row: f64,
}
```

**Example**:
```rust
let stats = db.transaction_stats();
println!("Active transactions: {}", stats.active_transactions);
println!("Committed transactions: {}", stats.total_committed);
```

### doctor

Check the running database: one PASS / WARN / FAIL verdict per item. Read-only —
it takes no lock for longer than a cache read, so it is safe on a live
database. `motedb-cli doctor <path>` prints the same report.

```rust
pub fn doctor(&self) -> DoctorReport
```

```rust
/// What `doctor_with_options` does beyond `doctor`.
pub struct DoctorOptions {
    /// Read every segment file and check each block against its checksum.
    pub verify_segment_files: bool,
}

pub fn doctor_with_options(&self, options: &DoctorOptions) -> DoctorReport
```

`doctor_with_options` with `verify_segment_files` reads every block of every
segment file — as many bytes as the tables hold — and treats what it finds as
the read that would have reached it does; `doctor` reports only what a read
has already found. `motedb-cli doctor <path> --verify-segments` is the same
check from the command line.

**Returns**:
```rust
pub struct DoctorReport {
    pub version: String,
    pub db_path: String,
    pub checks: Vec<DoctorCheck>,
}
pub struct DoctorCheck {
    pub name: String,
    pub status: DoctorStatus, // Pass | Warn | Fail
    pub detail: String,
}

impl DoctorReport {
    /// FAIL if any check failed, else WARN if any warned, else PASS.
    pub fn worst(&self) -> DoctorStatus;
    pub fn format_text(&self) -> String;
}
```

`motedb-cli doctor <path> --json` prints the same report as one JSON object, with
the exit codes unchanged (0 PASS, 1 WARN, 2 FAIL). `--json` and
`--verify-segments` may come before or after the path:

```json
{
  "status": "PASS",
  "version": "0.18.8",
  "db_path": "db.mote",
  "checks": [{"name": "table.t.layout", "status": "PASS", "detail": "..."}],
  "summary": {"pass": 1, "warn": 0, "fail": 0}
}
```

`status` is the verdict (`PASS`, `WARN` or `FAIL`); each check's `status` uses
the same labels. The check names are those of the table below.

The checks, by name:

| Name | Verdict | What it reports |
|---|---|---|
| `table.<t>.layout` | WARN above 8 segments | Storage records, segments, unflushed rows of table `t` |
| `table.<t>.segments` | FAIL | A segment file of table `t` that cannot be opened or is damaged, or that the manifest lists but is missing — the table then takes no new rows. See [Transactions](./05-transactions.md#a-segment-file-that-cannot-be-opened) |
| `table.<t>.checksums` | WARN | Segment files of table `t` written before 0.18.8, which carry no checksums; `PASS` when every file has them |
| `table.<t>.given_up` | WARN | A segment file that is back after its segment was given up with `forget_missing_segments`: it is not part of the table, remove it |
| `table.<t>.keys` | FAIL | Only with `verify_segment_files`: rows of table `t` that a lookup by primary key finds wrong or not at all. With an integer primary key: stored under another key by an `UPDATE` before 0.18.8, or under the low bits of a key beyond 32 bits by an earlier release — copy them out and insert them again under their key. With any other primary key: a key that is on more than one row, as duplicates that went in after a reopen before 0.18.8 — copy them out, delete the extras, insert them again |
| `row_ids.space` | WARN under a twentieth left, FAIL at none | The tables that keep their rows under internal ids (no `INT` primary key) and how far the highest id in use is along the 4294967296 ids they share. Ids are not reused while the database is open; opening it starts above the highest one in use. WARN: plan for it — a table with an `INT` primary key is stored under its keys and does not draw from the counter. FAIL: after a reopen those tables take no more rows |
| `durability.<t>.write_buffer` | WARN | More than 10,000 rows only in the write buffer |
| `memory.<t>.col_cache` | WARN | The column cache of table `t` near its budget |
| `index.<name>.coverage` | WARN when behind | Entries of a vector index against the rows of its table |
| `index.<name>.integrity` | FAIL / WARN | Structural problems in an index file; orphan pages |
| `index.build_errors` | WARN | Background index builds that failed |
| `index.files_integrity` | FAIL / WARN | Rollup of the index file audits |
| `memory.col_cache_total`, `disk.layout` | PASS | Decoded column cache in use; size of each directory |

A healthy database reports PASS throughout. A value inside a segment file
written before 0.18.8 that cannot be read is not listed: it reads as `NULL`,
and `VACUUM` reports it when a merge reaches it. A bad block in a file with
checksums is found by the read that reaches it and is reported from then on
like a file that cannot be opened; `verify_segment_files` finds it before any
read does. See [Checksums](./05-transactions.md#checksums).

**Example**:
```rust
let report = db.doctor();
println!("{}", report.format_text());
if report.worst() == DoctorStatus::Fail {
    // look at the FAIL lines before writing to the tables they name
}
```

### forget_missing_segments

Give up the segments of a table that the manifest lists and whose files are
missing — the Rust form of `ALTER TABLE t FORGET MISSING SEGMENTS`.

```rust
pub fn forget_missing_segments(&self, table_name: &str) -> Result<Vec<u64>>
```

While such a segment is unsettled the table takes no new rows. This writes
the manifest and nothing else: those segments are no longer part of the
table, their rows are gone for good, every index of the table is built again
from the rows that remain, and the table takes writes. The entries of those
rows leave the timestamp index as well (see `query_timestamp_range`) once no
table has a segment that cannot be read. Do not put one of the files back
afterwards. Returns the ids of the segments it gave up, lowest
first; nothing to give up is an empty `Vec`, so it is safe to call again.

It fails on a database opened read-only and on a table that does not exist.
It is not for a segment whose file is there and does not open: restore that
file, or delete it, reopen and call this. A missing segment's file that comes
back while the database is open is neither loaded nor given up — the call has
nothing to give up and logs a warning; close and open the database to load
it.

**Example**:
```rust
for id in db.forget_missing_segments("events")? {
    eprintln!("gave up segment {id} of 'events'");
}
```

## CRUD Operations

### insert_row_map

Insert a row (using HashMap).

```rust
pub fn insert_row_map(
    &self,
    table_name: &str,
    sql_row: SqlRow
) -> Result<RowId>
```

**Example**:
```rust
let mut row = HashMap::new();
row.insert("id".to_string(), Value::Integer(1));
row.insert("name".to_string(), Value::Text("Alice".into()));

let row_id = db.insert_row_map("users", row)?;
```

### get_row_map

Get a row by its row id (returns HashMap format). For a table with an integer
primary key the row id is the key, and a row is returned only when its
primary key is that key (v0.18.8): before, a row an earlier release had
stored under the low bits of a larger key came back for that larger key.
`get_row` reads the same way.

```rust
pub fn get_row_map(
    &self,
    table_name: &str,
    row_id: RowId
) -> Result<Option<SqlRow>>
```

**Example**:
```rust
if let Some(row) = db.get_row_map("users", 1)? {
    println!("Name: {:?}", row.get("name"));
}
```

### update_row

Update a row by its row id. The row must be stored under `row_id` — as
`get_row` reads it — or the call fails with `Row not found`. When the new row's
integer primary key differs from the old one's the row moves to the key of the
new one, and a key another row holds is refused as a duplicate (v0.18.8;
before, an `AUTO_INCREMENT` row stayed under its old id with the new one
inside). `delete_row` reads the row the same way before it deletes it.

```rust
pub fn update_row(
    &self,
    table_name: &str,
    row_id: RowId,
    new_row: Row
) -> Result<()>
```

**Example**:
```rust
// `Row` is `Vec<Value>` in column order: (id, name)
let new_row = vec![Value::Integer(1), Value::Text("Bob".into())];

db.update_row("users", 1, new_row)?;
```

## Data Types

### Value

```rust
pub enum Value {
    Null,
    Integer(i64),
    Float(f64),
    Text(ArcString),
    Bool(bool),
    Vector(ArcVec),
    Tensor(Box<Tensor>),
    Spatial(Box<Geometry>),
    TextDoc(Box<Text>),
    Blob(ArcBytes),
    Timestamp(Timestamp),
    Date(Date),
}
```

`Text`, `Vector` and `Blob` hold their data behind an `Arc`. The usual way
to build them:

```rust
use motedb::types::{ArcVec, Geometry, Point3D, Value};

Value::Text("Alice".into());                        // &str or String
Value::Vector(ArcVec::new(vec![0.1, 0.2, 0.3]));
Value::Spatial(Box::new(Geometry::Point3D(Point3D::new(1.0, 2.0, 3.0))));
```

### SqlRow

```rust
pub type SqlRow = HashMap<String, Value>;
```

A row keyed by column name — the format of `insert_row_map`,
`batch_insert_map` and `get_row_map`. `update_row` takes the row as a
`Vec<Value>` in column order instead.

### BoundingBox

```rust
pub struct BoundingBox {
    pub min_x: f64,
    pub min_y: f64,
    pub max_x: f64,
    pub max_y: f64,
}
```

### QueryResult

What `execute(sql)?.materialize()?` returns:

```rust
pub enum QueryResult {
    Select {
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
    },

    Modification { affected_rows: usize },

    Definition { message: String },
}
```

`result.affected_rows()` is the number of rows a write changed (0 for
anything else), `result.select_rows()` is `Some((&columns, &rows))` for a
`SELECT`, and `result.row_count()` is the number of rows returned or
changed.

## DBConfig

```rust
pub struct DBConfig {
    pub read_only: bool,
    pub strict_clean_open: bool,
    pub wal_config: WALConfig,
    pub num_partitions: u8,
    pub lsm_config: LSMConfig,
    pub row_cache_size: Option<usize>,
    pub pk_lookup_capacity: usize,
    pub column_index_buffer_size: usize,
    pub max_result_rows: Option<usize>,
    pub compact_storage: bool,
    pub index_update_strategy: IndexUpdateStrategy,
    pub query_timeout_secs: Option<u64>,
    pub auto_checkpoint: Option<AutoCheckpointConfig>,
    pub columnar_config: ColumnarConfig,
    pub col_cache_budget_mb: Option<usize>,
    pub vector_cache_budget_mb: Option<usize>,
}
```

Build one with a struct literal and `..Default::default()`, or start from a
preset — `for_financial`, `for_general`, `for_testing`, `for_edge`,
`for_robotics` and `for_embodied`.

| Field | Default | Description |
|---|---|---|
| `wal_config` | group commit | `WALConfig`; `durability_level` and `max_wal_size` are the parts the engine reads |
| `num_partitions` | `4` | Number of write partitions; must be a power of two. Open a database with at least as many as its log has files: a lower setting is refused until a checkpoint has cut the log, and the error names the smallest setting that opens it ([Transactions](./05-transactions.md#wal-partitions-and-the-order-of-a-replay)) |
| `lsm_config` | `LSMConfig::default()` | `memtable_size_limit` (4 MiB), bloom filter and SSTable compression settings |
| `row_cache_size` | `Some(2000)` | Rows held in the row cache; `None` = 10,000 |
| `pk_lookup_capacity` | `5_000` | Primary-key → row id entries held per table |
| `column_index_buffer_size` | `4 * 1024 * 1024` | Write buffer of each column index, in bytes |
| `max_result_rows` | `Some(100_000)` | Rows a single `SELECT` returns at most; `None` = no limit |
| `compact_storage` | `false` | zstd-compress segment files |
| `col_cache_budget_mb` | `None` (64 MB) | Decoded column data held in memory, per table |
| `vector_cache_budget_mb` | `None` (64 MB) | Decoded `VECTOR` columns held in memory, per table |
| `auto_checkpoint` | `Some(AutoCheckpointConfig::default())` | When a checkpoint runs by itself; `None` switches it off |
| `columnar_config` | `ColumnarConfig::default()` | Columnar store that `TIMESERIES` tables are written to |
| `index_update_strategy` | `BatchOnly` | Which index kinds a write updates at once: `BatchOnly`, `Hybrid { realtime_index_types }`, `Realtime` |
| `read_only`, `strict_clean_open` | `false` | Set by `open_readonly` and `open_shared_readonly`; leave them at the default |
| `query_timeout_secs` | `None` | Not enforced — see below |

**Accepted, but not read by the engine in 0.18**: `query_timeout_secs` — no
query is cancelled, there is no timeout error — and the `WALConfig` fields
`wal_dir` and `enable_compression`; the WAL always lives in
`<database>/wal`, and its records are not compressed. They are kept so that
struct literals written against older releases keep compiling. Opening a
database with one of them set logs a warning through the `log` crate.

`wal_config.max_wal_size` is read since 0.18.7. It is the same switch as
`auto_checkpoint.max_wal_size_bytes`: a checkpoint runs once the WAL has
grown to the smaller of the two. `0` leaves it to `auto_checkpoint`.

## WALConfig

```rust
pub struct WALConfig {
    pub durability_level: DurabilityLevel,
    pub wal_dir: String,
    pub max_wal_size: u64,
    pub enable_compression: bool,
}
```

`WALConfig::for_financial()`, `for_general()`, `for_logging()` and
`for_testing()` return the synchronous, group-commit, periodic (100 ms) and
no-sync settings. The levels are explained under
[DurabilityLevel](#durabilitylevel).

Of the four fields the engine reads `durability_level` and `max_wal_size`
(the checkpoint trigger, see [AutoCheckpointConfig](#autocheckpointconfig)).
`wal_dir` and `enable_compression` are accepted and ignored; setting either
to something other than the default logs a warning when the database opens.

## DurabilityLevel

```rust
pub enum DurabilityLevel {
    Synchronous,
    GroupCommit {
        max_batch_size: usize,
        max_wait_us: u64,
    },
    Periodic {
        interval_ms: u64,
    },
    NoSync,
}
```

The default is `GroupCommit { max_batch_size: 1000, max_wait_us: 1000 }`.

| Level | A committed write is … | A crash loses |
|---|---|---|
| `Synchronous` | fsynced before it is acknowledged | nothing that was acknowledged |
| `GroupCommit` | fsynced together with the writes committed alongside it | nothing that was acknowledged |
| `Periodic` | synced every `interval_ms` | up to `interval_ms` of writes |
| `NoSync` | handed to the operating system only | whatever it has not written — tests and benchmarks |

Throughput of single-row `INSERT` statements into one table, release build
on an Apple M4 (`expected_throughput()` returns these numbers):

| Level | 1 thread | 8 threads |
|---|---|---|
| `Synchronous` | ~260 rows/s | ~260 rows/s |
| `GroupCommit` | ~270 rows/s | ~300 rows/s |
| `Periodic { interval_ms: 100 }` | ~280,000 rows/s | ~170,000 rows/s |
| `NoSync` | ~520,000 rows/s | ~280,000 rows/s |

The two synchronous levels are bounded by one fsync per commit, so the
numbers follow the disk more than the engine; `GroupCommit` does not merge
concurrent committers on this machine. The other two levels do not wait for
the disk, and the figures are an order of magnitude only. A multi-row
`INSERT` is two to three orders of magnitude faster still
([Batch Operations](./04-batch-operations.md)).

## AutoCheckpointConfig

```rust
pub struct AutoCheckpointConfig {
    pub max_wal_size_bytes: u64,   // default 16 MiB
    pub min_interval_secs: u64,    // default 60
    pub max_segment_count: usize,  // default 32
}
```

Every `min_interval_secs` seconds a checkpoint runs when the WAL directory
has grown to `max_wal_size_bytes`, or the tables hold `max_segment_count`
segments in total. The size is checked no more often than once every 10
seconds, so a smaller `min_interval_secs` has no effect. When
`wal_config.max_wal_size` is smaller than `max_wal_size_bytes`, that value
is the trigger.

---

**Previous**: [Data Types](./13-data-types.md)
**Next**: [Best Practices](./15-best-practices.md)
