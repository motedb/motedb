# Performance Tuning Guide

A summary of key configurations and operational patterns that affect MoteDB performance, targeted at high-concurrency and high-throughput deployment scenarios.

## 1. Data Ingestion

### Prefer Batch Operations

| Mode | Use Case | Characteristics |
|------|----------|-----------------|
| `batch_insert_map()` | Many rows built in Rust | 10,000 rows in 12 ms; a statement per row takes 38 s (Apple M4, release build) |
| `batch_insert_with_vectors_map()` | Rows with `VECTOR` columns | Same, with the vector columns named in the last argument |

**Recommendation**: Use batches of 1k~10k rows and build indexes after insertion.

### Write Buffer and Flush

- Rows are buffered in memory and written to the table's files when the buffer is full, at `db.flush()`, and at a checkpoint
- `lsm_config.memtable_size_limit` is the size limit of the LSM memtable (bytes; default 4 MiB)
- `auto_checkpoint` decides when a checkpoint runs by itself; `None` if you run `CHECKPOINT` yourself
- Call `db.flush()?` to write the buffer out at a point of your choosing

## 2. Read Queries

### Row Cache

- `row_cache_size` (rows; default 2,000): raise it for a hot working set
- `col_cache_budget_mb` and `vector_cache_budget_mb`: decoded column data held in memory per table (64 MB each by default)

### Indexes

- Column indexes: `query_by_column` and `SELECT COUNT(*) … WHERE col = ?` read them; fetching rows by a predicate is a columnar scan either way — 5–15 ms on a table of one million rows, with or without an index ([Column Index](./07-column-index.md))
- Vector indexes: see [Vector Index](./08-vector-index.md) for the knobs that trade recall against latency
- `SHOW INDEXES FROM <table>` lists the indexes a table has

## 3. Data Types and Encoding

- Use `Value::Integer` instead of `Text` for enums and booleans
- A `GEOMETRY` column with `POINT3D(x, y, z)` values for spatial data — a `VECTOR` column is not indexed by the spatial index

## 4. Concurrent Transactions

- Split large transactions into multiple batch operations
- Use `transaction_stats()` to observe conflicts and identify hotspots
- For a bulk load, open the database with `wal_config: WALConfig::for_logging()` (writes are synced every 100 ms instead of before each acknowledgement) and reopen it with the default afterwards

## 5. Index Maintenance

| Operation | When | Effect |
|-----------|------|--------|
| `VACUUM` | After many `UPDATE` / `DELETE` on a large table | Every table becomes one segment again; superseded row versions and tombstones are dropped |
| `CREATE INDEX …` again under a dropped name | To rebuild an index | The index is built from the rows that are in the table at that point |

Any statement that starts with `VACUUM` runs the whole-database `VACUUM` — there is no
`VACUUM INDEX`, `VACUUM TEXT INDEX`, `REBUILD TEXT INDEX` or `ANALYZE` statement. See
"What a checkpoint rewrites" in [Transactions](./05-transactions.md).

## 6. Monitoring Metrics

```rust
let txn = db.transaction_stats();
let vec_stats = db.vector_index_stats("docs_embedding")?;
```

Key metrics:
- `txn.active_transactions`: should be below CPU cores x 2
- `vec_stats.total_vectors`: nodes in the index — the number of rows that have a vector
- `vec_stats.cache_hit_rate`: hit rate of the index's caches
- `vec_stats.memory_usage` / `vec_stats.disk_usage`: bytes, in that order

## 7. Hardware Recommendations

- NVMe SSD (>2GB/s) for better flush performance
- When memory is abundant, increase `row_cache_size`, `col_cache_budget_mb` and `vector_cache_budget_mb`; `compact_storage: true` zstd-compresses the segment files
- For vector workloads, prefer CPUs with AVX512/NEON support

## 8. Tuning Workflow

1. Run benchmarks with `cargo bench` and the programs under `examples/bench_*.rs`
2. Enable tracing: install a logger in the application (`env_logger::init()`) and run with `RUST_LOG=motedb=debug`
3. Adjust `DBConfig` parameters one at a time and record metrics
4. Finalize the configuration and write it into README/deployment scripts

---

- Related docs: [05 Transaction Management](./05-transactions.md), [07~11 Index Topics](./07-column-index.md)


## Durability vs. write throughput

Write latency is dominated by fsync (measured 3.3ms on the reference SSD).
Pick the shape that matches your durability needs:

| Pattern | Measured | Durability |
|---|---|---|
| Single-row `INSERT` (default GroupCommit) | ~fsync latency/row (~3.3ms) | Durable on ack |
| Multi-row `VALUES` (100 rows/stmt) | 45.9µs/row | Durable on ack |
| Explicit transaction, N-row COMMIT | 309µs/row (50-row txns) | Durable on COMMIT |
| `Periodic` durability | 1.1µs/row | Up to interval loss |
| `NoSync` | fastest | No guarantee until flush |

Notes:
- Multi-row `VALUES` and transaction `COMMIT` batch all WAL records into a
  single fsync — prefer them for bulk loads.
- Autocommit writes are serialized by a database-level write lock (lost-update
  protection); WAL group-commit batching engages for explicit transactions and
  batch APIs.
- `DurabilityLevel::periodic(ms)` trades bounded loss windows for ~3500×
  single-row throughput — suitable for sensor telemetry where the source can
  re-send.
