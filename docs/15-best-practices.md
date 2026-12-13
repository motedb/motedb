# Best Practices

A summary of lessons learned from deploying MoteDB in production, covering schema design, performance, and maintainability.

## 1. Architecture and Schema

- **Primary keys**: Always explicitly create a `PRIMARY KEY` or unique column index for efficient point lookups
- **Multi-modal fields**: Separate text, vector, and spatial fields to avoid oversized single-table columns
- **Schema versioning**: Change the schema with `ALTER TABLE`, never by editing the files, and keep those statements in version control

## 2. Data Ingestion

- For a few rows, an `INSERT` statement with several value tuples; for many rows built in Rust, `batch_insert_map()`
- A committed write is in the write-ahead log; a handle that is dropped — or `close()`d — writes everything out. Call `db.flush()?` when the files must be complete at a point you choose
- Checkpoints run by themselves (`auto_checkpoint`), and the default `DurabilityLevel::GroupCommit` fsyncs a write before it is acknowledged

## 3. Queries and Indexes

- Create a column index for `query_by_column` / `query_by_column_range` and for `SELECT COUNT(*) … WHERE col = ?`; fetching rows by a predicate is a columnar scan either way ([Column Index](./07-column-index.md))
- Create a vector, text or spatial index for every column you search by similarity, `MATCH` or a spatial predicate — without one those queries scan the whole table

## 4. Transaction Strategy

- Open only one explicit transaction per business operation and `COMMIT` immediately when done
- Use savepoints only for partially rollable batch operations
- Monitor active transactions with `transaction_stats()` and keep the count below 2 x CPU cores

## 5. Resource Management

- `row_cache_size` (rows kept in the row cache, default 2,000): raise it for a hot working set
- `col_cache_budget_mb` and `vector_cache_budget_mb` bound the decoded column data held in memory per table (64 MB each by default)
- `DBConfig::for_edge()`, `for_robotics()` and `for_embodied()` start from smaller budgets; override single fields on top of a preset

## 6. Operations and Maintenance

- Run `VACUUM` after a large table has accumulated many `UPDATE` / `DELETE`: every table becomes one segment again and the old row versions and tombstones are dropped
- To rebuild an index, `DROP INDEX` it and create it again (the same name is fine); there is no `REBUILD … INDEX` statement
- Before upgrading, run `cargo test` + `cargo bench` to confirm no performance regression

## 7. Monitoring Metrics

| Metric | Description | Threshold |
|--------|-------------|-----------|
| `transaction_stats().active_transactions` | Open transactions | Keep it well below 2 x CPU cores |
| `vector_index_stats(name).total_vectors` | Vectors in the index: the rows that have a vector | The table's row count, once the index is current |
| `vector_index_stats(name).memory_usage` | Vector index memory usage, in bytes | — |

## 8. Security and Durability

- The default `DurabilityLevel::GroupCommit` fsyncs before a write is acknowledged; `DBConfig::for_financial()` syncs each write on its own
- Back up with `db.backup_to(path)` — a consistent snapshot of a running database — or copy the `.mote` directory while it is closed
- Run `CHECKPOINT` before a version upgrade

## 9. Debugging Tips

- `EXPLAIN SELECT ...` shows the plan of a query; `SHOW INDEXES FROM <table>` lists a table's indexes
- For the engine's logs install a logger in the application (`env_logger::init()`) and run with `RUST_LOG=motedb=debug`; `MOTE_TRACE_KNN`, `MOTE_TRACE_FTS` and `MOTE_TRACE_ANN` print what the search paths do
- `MOTE_VEC=off` runs a query on the row-by-row path instead of the vectorized executor — a quick way to tell the two apart when a result looks wrong

## 10. Upgrade Path

1. Restore a production snapshot in a staging environment
2. Compile the new version + run `cargo test` + `cargo bench`
3. Run the examples (`cargo run --example hello_world`, `cargo run --example crud`) to check the API
4. Switch production; keep the old version available for rollback

---

- Related docs: [12 Performance Tuning](./12-performance.md), [16 FAQ](./16-faq.md)
