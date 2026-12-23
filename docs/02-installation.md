# Installation & Configuration

Detailed installation instructions and database configuration guide.

## System Requirements

- **Rust**: 1.87 or later (the crate's `rust-version`; CI tests stable)
- **Operating System**: Linux (glibc; musl via source build), macOS (arm64 / x64); Windows via source build (Node prebuilt win32 pending)
- **Memory**: 512MB or more recommended
- **Disk**: Depends on data volume

## Installation Methods

MoteDB ships on three registries — same engine, same storage format:

| Language | Install | Notes |
|---|---|---|
| Rust | `cargo add motedb` | crates.io `motedb` |
| Python | `pip install motedb-python` | PyPI package `motedb-python`, imported as `import motedb`; prebuilt wheels for Linux x64/arm64, macOS arm64/x64, Windows x64 (Python ≥ 3.9, abi3). Note: the Rust crate itself (and thus Node) has no Windows prebuilt yet — Python wheels are unaffected |
| Node.js | `npm install motedb` | prebuilt per-platform binaries for glibc Linux x64/arm64, macOS arm64/x64; Windows and musl (Alpine) via source build for now |
| Go | see `bindings/go/README.md` | cgo against the static lib, build from source |

If an install fails, start at [18-install-troubleshooting.md](./18-install-troubleshooting.md).

### Method 1: Using Cargo (Recommended)

Add the dependency in your project's `Cargo.toml`:

```toml
[dependencies]
motedb = "0.18"
```

### Method 2: Build from Source

```bash
# Clone the repository
git clone https://github.com/motedb/motedb.git
cd motedb

# Build the project
cargo build --release

# Run tests
cargo test

# Run the examples
cargo run --example hello_world
cargo run --example crud
```

## Basic Configuration

### Default Configuration

Create a new database, or open an existing one:

```rust
use motedb::Database;

// Creates a new database
let db = Database::create("myapp.mote")?;

// Opens a database that exists
let db = Database::open("myapp.mote")?;
```

The path names the database directory. A path that ends in `.mote` is used
as it is, an existing directory that already holds a database is opened in
place, and any other path resolves to `<name>.mote` next to it (`data` →
`data.mote`). `Database::create` also accepts an existing empty directory
and puts the database inside it.

### Custom Configuration

Customize the database configuration using `DBConfig`. Every field has a
default, so a struct literal names only what it changes:

```rust
use motedb::{Database, DBConfig};

let config = DBConfig {
    // Rows kept in the row cache (default: 2,000)
    row_cache_size: Some(10_000),
    // Rows a single SELECT returns at most (default: 100,000)
    max_result_rows: Some(500_000),
    ..Default::default()
};

let db = Database::create_with_config("myapp.mote", config)?;
```

`open_with_config` passes a configuration to an existing database in the same
way:

```rust
let db = Database::open_with_config("myapp.mote", DBConfig::for_edge())?;
```

### Presets

| Preset | Aimed at | WAL durability | Partitions | Memtable | Row cache | Compact storage | Max result rows |
|---|---|---|---|---|---|---|---|
| `DBConfig::default()` | general use | group commit | 4 | 4 MiB | 2,000 | off | 100,000 |
| `DBConfig::for_financial()` | every write is fsynced before it is acknowledged | synchronous | 4 | 4 MiB | 2,000 | off | 100,000 |
| `DBConfig::for_general()` | the default settings | group commit | 4 | 4 MiB | 2,000 | off | 100,000 |
| `DBConfig::for_edge()` | embedded devices and IoT sensors: least memory | periodic, 50 ms | 1 | 1 MiB | 200 | on | 50,000 |
| `DBConfig::for_robotics()` | high-frequency sensor ingestion | periodic, 50 ms | 2 | 4 MiB | 500 | on | 100,000 |
| `DBConfig::for_embodied()` | vector search and sensor fusion on edge devices | periodic, 10 ms | 1 | 2 MiB | 200 | on | 10,000 |
| `DBConfig::for_testing()` | benchmarks only — writes are not synced | none | 4 | 4 MiB | 2,000 | off | 100,000 |

Start from a preset and override what you need:

```rust
let config = DBConfig {
    row_cache_size: Some(5_000),
    ..DBConfig::for_edge()
};
```

`num_partitions` must be a power of two (1, 2, 4, …), `lsm_config.memtable_size_limit`
must be greater than zero, and `row_cache_size` must be greater than zero when it is
set; `create_with_config` and `open_with_config` return an error for anything else.
A database is opened with at least as many partitions as its log has files:
`open_with_config` refuses a lower `num_partitions` until a checkpoint has cut the
log, and its message names the smallest setting that opens it (see
[WAL partitions and the order of a replay](./05-transactions.md#wal-partitions-and-the-order-of-a-replay)).

## Configuration Parameters in Detail

### Memory

| Parameter | Default | Description |
|---|---|---|
| `row_cache_size` | `Some(2000)` | Rows held in the row cache; `None` = 10,000 |
| `pk_lookup_capacity` | `5_000` | Primary-key → row id entries held per table (about 80 bytes each) |
| `lsm_config.memtable_size_limit` | `4 * 1024 * 1024` | Size limit of the LSM memtable, in bytes |
| `column_index_buffer_size` | `4 * 1024 * 1024` | Write buffer of each column index, in bytes |
| `col_cache_budget_mb` | `None` (64 MB) | Decoded column data held in memory, per table |
| `vector_cache_budget_mb` | `None` (64 MB) | Decoded `VECTOR` columns held in memory, per table |
| `compact_storage` | `false` | zstd-compress segment files: about 40–50% less disk space; the first read of a column decodes it |
| `max_result_rows` | `Some(100_000)` | Rows a single `SELECT` returns at most; `None` = no limit |

`columnar_config` (a `ColumnarConfig`) holds the settings of the columnar
store that `TIMESERIES` tables are written to: `buffer_row_capacity` (8192)
and `buffer_byte_capacity` (4 MiB) bound the write buffer,
`segment_target_rows` (100,000) the size of a segment file.

#### Example: Low Memory Environment

```rust
let config = DBConfig {
    row_cache_size: Some(1_000),
    col_cache_budget_mb: Some(16),
    vector_cache_budget_mb: Some(32),
    max_result_rows: Some(50_000),
    ..DBConfig::for_edge()
};
```

#### Example: More Cache for a Read-Heavy Service

```rust
let config = DBConfig {
    row_cache_size: Some(50_000),
    col_cache_budget_mb: Some(512),
    vector_cache_budget_mb: Some(1024),
    ..Default::default()
};
```

### Persistence

#### DurabilityLevel

`wal_config.durability_level` decides when a committed write is synced to
disk:

```rust
use motedb::DurabilityLevel;

// fsync before each write is acknowledged
DurabilityLevel::Synchronous;

// concurrent writers share one fsync — the default
DurabilityLevel::GroupCommit { max_batch_size: 1000, max_wait_us: 1000 };

// synced every interval_ms milliseconds
DurabilityLevel::Periodic { interval_ms: 100 };

// handed to the operating system only — benchmarks and tests
DurabilityLevel::NoSync;
```

The constructors `DurabilityLevel::synchronous()`, `group_commit()`,
`periodic(interval_ms)` and `no_sync()` return the same values.

| Level | Sync | A crash loses | Use |
|---|---|---|---|
| `Synchronous` | fsync before each write is acknowledged | nothing that was acknowledged | financial records |
| `GroupCommit` | one fsync per batch of concurrent writes | nothing that was acknowledged | most applications (default) |
| `Periodic` | every `interval_ms` | up to `interval_ms` of writes | logs, metrics |
| `NoSync` | not by MoteDB | whatever the operating system has not written | benchmarks, tests |

Measured with 10,000 single-row `INSERT` statements from one thread (release
build on an Apple M4): `Synchronous` 38 s — 260 rows per second;
`GroupCommit` 39 s — 256, since it shares fsyncs among concurrent writers
and there is one here; `Periodic` at 50 ms or 100 ms 0.04 s — about 230,000
rows per second; `NoSync` 0.03 s — about 330,000. All 10,000 rows were there
after a reopen in every case.

#### Configuration Examples

```rust
use motedb::{DurabilityLevel, WALConfig};

// Production: committed writes are on disk (the default settings)
let config = DBConfig::for_general();

// Strictest: one fsync per write
let config = DBConfig::for_financial();
// ... which is:
let config = DBConfig {
    wal_config: WALConfig {
        durability_level: DurabilityLevel::synchronous(),
        ..Default::default()
    },
    ..Default::default()
};

// Logging: writes are synced every 100 ms, a crash loses up to 100 ms of them
let config = DBConfig {
    wal_config: WALConfig::for_logging(),
    ..Default::default()
};
```

### Automatic Checkpoint

`auto_checkpoint` starts a background thread. Every `min_interval_secs`
seconds (10 at the least) it runs a checkpoint when the WAL directory has
grown to `max_wal_size_bytes`, or when the tables hold `max_segment_count`
segments in total. The defaults are 16 MiB, 32 segments and 60 seconds.
`wal_config.max_wal_size` is the same limit seen from the `WALConfig` side:
the trigger is the smaller of the two.
`None` switches it off — run `CHECKPOINT` yourself:

```rust
use motedb::AutoCheckpointConfig;

let config = DBConfig {
    auto_checkpoint: Some(AutoCheckpointConfig {
        max_wal_size_bytes: 8 * 1024 * 1024,
        min_interval_secs: 10,
        max_segment_count: 16,
    }),
    ..Default::default()
};

// No automatic checkpoint
let config = DBConfig {
    auto_checkpoint: None,
    ..Default::default()
};
```

What a checkpoint rewrites is described in
[Transaction Management](./05-transactions.md#wal--checkpoint).

### LSM-Tree Configuration

`lsm_config` is an `LSMConfig`; the fields most often changed are:

| Parameter | Default | Description |
|---|---|---|
| `lsm_config.memtable_size_limit` | `4 * 1024 * 1024` | Size limit of the memtable, in bytes |
| `lsm_config.bloom_bits_per_key` | `10` | Bits per key in the SSTable bloom filters: more bits, fewer false positives, more memory |
| `lsm_config.enable_compression` | `None` (on) | zstd compression of SSTable blocks |
| `lsm_config.compression_algorithm` | `None` (zstd) | `CompressionAlgorithm::Zstd`, `Snappy` or `None` |

```rust
let config = DBConfig {
    lsm_config: motedb::LSMConfig {
        memtable_size_limit: 16 * 1024 * 1024,
        bloom_bits_per_key: 12,
        ..Default::default()
    },
    ..Default::default()
};
```

### Index Configuration

#### Column Index

```rust
db.execute("CREATE INDEX users_email ON users(email)")?;

// The Rust API takes the table and the column and names the index "users.email"
db.create_column_index("users", "email")?;
```

#### Vector Index

```rust
// Default settings: R = 32, L = 50, alpha = 1.2
db.execute("CREATE VECTOR INDEX docs_embedding ON documents(embedding)")?;
```

Tuning (`WITH (max_degree = …, build_search_list = …, search_list = …)`),
the metrics and the rebuild rules are in
[Vector Index](./08-vector-index.md).

#### Text Index

```rust
db.execute("CREATE TEXT INDEX docs_body ON documents(body)")?;
```

Tokenizers and `MATCH` are in [Text Index](./09-text-index.md).

#### Spatial Index

Spatial columns are `GEOMETRY` columns. There is no bounds argument: the
index covers the whole coordinate space.

```rust
db.execute("CREATE TABLE locations (
    id INT PRIMARY KEY,
    name TEXT,
    coords GEOMETRY
)")?;

db.execute("CREATE SPATIAL INDEX locations_coords ON locations(coords)")?;
```

Queries and the Rust write example are in
[Spatial Index](./10-spatial-index.md).

## Performance Tuning

### Scenario 1: Write-Heavy Workloads

```rust
let config = DBConfig {
    // Writes are synced every 100 ms
    wal_config: motedb::WALConfig::for_logging(),
    // More room before the memtable is written out
    lsm_config: motedb::LSMConfig {
        memtable_size_limit: 32 * 1024 * 1024,
        ..Default::default()
    },
    // Smaller cache
    row_cache_size: Some(1_000),
    ..Default::default()
};
```

Insert in batches (`INSERT INTO … VALUES (…), (…), …` or
`db.batch_insert_map`) rather than row by row.

### Scenario 2: Read-Heavy Workloads

```rust
let config = DBConfig {
    // Larger cache
    row_cache_size: Some(50_000),
    col_cache_budget_mb: Some(512),
    vector_cache_budget_mb: Some(1024),
    ..Default::default()
};
```

### Scenario 3: Balanced Mode (Recommended)

```rust
// The default settings are the balanced mode
let config = DBConfig::default();
```

## File Structure

A database is a directory. With a table `users` that has a column index, and
a table `docs` with one index of each other kind, it looks like this:

```
myapp.mote/
├── meta.bin               # Database metadata
├── .lock                  # Held while the database is open
├── wal/                   # Write-ahead log
├── lsm/                   # LSM-tree SSTables
├── columnar_ms/           # Table data, one directory per table
│   ├── MANIFEST
│   ├── users/
│   │   └── 0000000001.sst # A segment: the rows, stored column by column
│   └── docs/
│       └── 0000000001.sst
└── indexes/
    ├── column_users_email.idx          # Column index
    ├── vector_docs_emb/                # Vector index
    │   ├── graph.bin, graph.idx        #   the search graph
    │   ├── vectors_sq8.bin, vectors_sq8.idx, quantizer.sq8
    │   └── medoid.bin                  #   the entry point
    ├── text_docs_body.fts.d/           # Text index
    │   ├── postings.gbtree
    │   ├── doclengths.incremental.bin
    │   └── index_meta.bin
    ├── text_docs_body.dict.d/          #   its dictionary
    └── ioctree_docs_loc/               # Spatial index
        ├── ioctree.bin
        └── leaf_data.bin
```

`indexes/` is derived from index names: give indexes names that are unique
across the whole database, and avoid dots in them.

## Environment Variables

Configuration goes through `DBConfig`; a few environment variables switch
execution paths for experiments:

| Variable | Effect |
|---|---|
| `MOTE_VEC=off` | Runs the vectorized executor's queries on the row-by-row path instead (`0` and `false` mean the same); default: on |
| `MOTE_VEC_INDEX_MIN_ROWS` | Tables below this many live rows are scanned instead of searched through the vector index; default 20,000 — see [Vector Index](./08-vector-index.md) |
| `MOTE_VEC_REBUILD_RATIO` | A vector search over a table with more than this fraction of changed rows triggers a rebuild; default 0.05 |
| `MOTE_TRACE_KNN`, `MOTE_TRACE_FTS`, `MOTE_TRACE_ANN` | Diagnostics of the nearest-neighbour, full-text and approximate-nearest-neighbour search paths, printed to stderr |

## Common Configuration Issues

### Q1: How to reduce memory usage?

```rust
let config = DBConfig {
    row_cache_size: Some(1_000),
    col_cache_budget_mb: Some(16),
    vector_cache_budget_mb: Some(32),
    ..Default::default()
};
```

or start from `DBConfig::for_edge()`, which also shrinks the memtable and
the write buffers.

### Q2: How to improve write performance?

```rust
let config = DBConfig {
    wal_config: motedb::WALConfig::for_logging(),
    lsm_config: motedb::LSMConfig {
        memtable_size_limit: 32 * 1024 * 1024,
        ..Default::default()
    },
    ..Default::default()
};

// Insert in batches
db.batch_insert_map("users", rows)?;

// Create secondary indexes after the bulk load, not before
db.execute("CREATE INDEX users_email ON users(email)")?;
```

### Q3: How to ensure data safety?

```rust
let config = DBConfig {
    wal_config: motedb::WALConfig {
        durability_level: motedb::DurabilityLevel::synchronous(),
        ..Default::default()
    },
    ..Default::default()
};
```

With this setting a write that was acknowledged has been fsynced; after a
power loss, reopening the database replays the WAL. `db.flush()` writes the
buffered data to disk; `close()` does the same and releases the database.

## Verify Installation

Run the following code to verify the installation:

```rust
use motedb::{Database, Result};

fn main() -> Result<()> {
    let db = Database::create("test.mote")?;
    db.execute("CREATE TABLE test (id INT, name TEXT)")?;
    db.execute("INSERT INTO test VALUES (1, 'Hello MoteDB')")?;
    let results = db.query("SELECT * FROM test")?;

    assert_eq!(results.len(), 1);
    println!("MoteDB installed successfully!");

    Ok(())
}
```

## Next Steps

- [Quick Start](./01-quick-start.md) - Learn basic usage
- [SQL Operations](./03-sql-operations.md) - Learn the SQL syntax
- [Performance Tuning](./12-performance.md) - Deep dive into performance optimization

---

**Previous**: [Documentation Home](./README.md)
**Next**: [Quick Start](./01-quick-start.md)
