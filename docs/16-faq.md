# Frequently Asked Questions (FAQ)

## Writes & Transactions

**Q: Why is batch insertion faster?**
A: One call writes all the rows and syncs the write-ahead log once, where a statement per row syncs it once per statement. For 10,000 rows: 38 s as single-row statements, 15 ms as one statement with 10,000 value tuples, 12 ms through `batch_insert_map()` (Apple M4, release build).

**Q: What should I do if a transaction is stuck?**
A: `db.transaction_stats().active_transactions` counts them; roll one back with `db.rollback_transaction(tx_id)`. A transaction that overlaps another one's writes is rolled back at commit time — retry it.

## Indexes

**Q: Queries are still slow after creating an index?**
A: Run `EXPLAIN SELECT` to inspect the execution plan and confirm that the WHERE columns match the indexed columns; `SHOW INDEXES FROM <table>` lists the indexes a table has. (There is no `ANALYZE` statement: the index statistics the planner uses are taken from the data as needed.)

**Q: Low recall from vector index?**
A: Ensure the `Vector` dimensions match those used at index creation time. Increase `R/L` parameters or add a reranking step at the SQL layer.

**Q: Full-text index is too large?**
A: Index only the columns you search. An `ngram` index stores an entry for every n-gram of every text, so it is larger than a word-based one; use it only for text that has no word boundaries. There is no `VACUUM TEXT INDEX` statement — any statement that starts with `VACUUM` runs the whole-database `VACUUM`, which rewrites tables.

**Q: I dropped an index and created it again under the same name — why did `MATCH` still find rows by their old text?**
A: That was a bug in releases before 0.18.7: `DROP INDEX` left the index's files on disk and the new index opened them, together with the postings it had when they were last written. Since 0.18.7 dropping an index removes its files and an index created under that name starts empty. On an earlier release, create the index under a new name.

## Queries

**Q: In what order do rows come back without ORDER BY?**
A: In ascending order of the internal row key; for a table with an `INTEGER PRIMARY KEY` that is primary-key order. Since 0.18.6 this holds whether the table is stored in one segment or several, and it does not change across a restart, a checkpoint or an `UPDATE` — `LIMIT`/`OFFSET` therefore select the same rows every time. Grouped queries follow the same convention: `GROUP BY` without `ORDER BY` returns its rows in ascending order of the grouping columns (NULL first), including after a join, so `GROUP BY … LIMIT n` selects the same groups every time — the result is row-for-row what `ORDER BY <grouping columns>` gives. These guarantees cover plain queries and grouping only: add `ORDER BY` whenever the order or the exact set of rows matters for `DISTINCT` and for joins without `GROUP BY` — without `ORDER BY` those come back in an unspecified order.

## Data Types

**Q: How do I insert a timestamp?**
A: Use `Value::Timestamp(Timestamp::from_secs(...))` or an integer epoch value in SQL. Internally, all values are normalized to microseconds.

**Q: What type should I use for coordinates?**
A: A `GEOMETRY` column holding 3D points (`Value::Spatial(Box::new(Geometry::Point3D(…)))`), with `CREATE SPATIAL INDEX name ON table (column)`. The spatial index is an i-Octree for 3D points; a `VECTOR` column is rejected with "requires SPATIAL column".

## Persistence

**Q: What is the difference between flush and checkpoint?**
A: `db.flush()` writes the rows that are still in the write buffer out to the tables' files. `CHECKPOINT` does that for the whole database, lets the old WAL files go, and merges the tail segments of each table (see "What a checkpoint rewrites" in [Transactions](./05-transactions.md)).

**Q: Does a checkpoint rewrite the whole table?**
A: No. A checkpoint merges only the segments written since the last merge; the bulk of a large table stays as it is, so the cost of a checkpoint after a small write does not grow with the size of the table. Superseded row versions and delete tombstones in that bulk are reclaimed when the newer segments grow to half its size, or by `VACUUM` (which rewrites each table into one segment). Queries do not rewrite the table either, and `close()` does what a checkpoint does. Before 0.18.7 a checkpoint, `close()` and many kinds of query rewrote every segment of the table. See "What a checkpoint rewrites" in [Transactions](./05-transactions.md).

**Q: Can I disable WAL?**
A: No — there is no switch for it; every write goes to `<database>/wal`. What you can choose is when it is synced, with `wal_config.durability_level`: `GroupCommit` (the default) fsyncs before a write is acknowledged, `Periodic` every `interval_ms`, and `NoSync` never fsyncs — benchmarks only.

## Debugging

**Q: How can I verify that an index is being used?**
A: Run `SHOW INDEXES FROM <table>` to list indexes. Use `EXPLAIN` to display which index names are used in the query plan.

**Q: How can I check current memory and index status?**
A: `db.vector_index_stats(name)` returns the number of vectors, the dimension, the cache hit rate and the memory and disk usage of a vector index; `db.transaction_stats()` returns the transaction counters. There is no statistics call for spatial, full-text or column indexes.

## Deployment

**Q: What is the recommended deployment approach?**
A: For single-machine setups, embed MoteDB directly in your application. For HA requirements, use an upper-layer replication framework. Memory <10MB is sufficient to start; organize disk by table directories.

**Q: How do I back up?**
A: Quiesce the application -> `db.flush()?` -> copy the entire `.mote` directory + `manifest` + `wal/`.

---

If your question is not covered here, please open an issue with reproduction steps or refer to the `examples/` directory.
