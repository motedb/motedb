# MoteDB Documentation

The world's first AI-native embedded database designed for embodied intelligence scenarios.

It is an embedded database purpose-built for edge devices such as home robots, AR glasses, and industrial robotic arms, with native support for unified storage and querying of vectors, text, time series, and spatial coordinates. MoteDB treats multimodal data types as first-class citizens, providing low-latency online retrieval, strongly consistent data semantics, and query extensions tailored for embodied intelligence perception and decision-making.
## 📚 Documentation Index

### Getting Started
- **Quick Start Guide**: [./01-quick-start.md](./01-quick-start.md) - Get started with MoteDB in 5 minutes
- **Installation & Configuration**: [./02-installation.md](./02-installation.md) - Installation, configuration, and deployment parameters

### Core Features
- **SQL Operations**: [./03-sql-operations.md](./03-sql-operations.md) - Complete SQL syntax and query templates
- **Batch Operations**: [./04-batch-operations.md](./04-batch-operations.md) - High-performance batch writes
- **Transaction Management**: [./05-transactions.md](./05-transactions.md) - MVCC, WAL, and savepoint usage
- **API Reference**: [./14-api-reference.md](./14-api-reference.md) - All public APIs with examples

### Index System
- **Index Overview**: [./06-indexes-overview.md](./06-indexes-overview.md) - The four index types, and time ranges
- **Column Index**: [./07-column-index.md](./07-column-index.md) - `query_by_column` and equality counts, with measurements
- **Vector Index**: [./08-vector-index.md](./08-vector-index.md) - FreshDiskANN & rerank
- **Full-Text Index**: [./09-text-index.md](./09-text-index.md) - BM25 and tokenization plugins
- **Spatial Index**: [./10-spatial-index.md](./10-spatial-index.md) - i-Octree: 3D k-nearest, radius and box queries
- **Timestamp Index**: [./11-timestamp-index.md](./11-timestamp-index.md) - Range predicates on `TIMESTAMP` columns

### Advanced Topics
- **Performance Tuning**: [./12-performance.md](./12-performance.md) - Configuration, tuning, and monitoring
- **Data Types**: [./13-data-types.md](./13-data-types.md) - `Value` enum and schema design
- **Hybrid Search & Arrow/pandas Interop**: [./17-hybrid-arrow.md](./17-hybrid-arrow.md) - RRF fusion, `query_arrow()` / `query_pandas()`

### Best Practices
- **Production Experience**: [./15-best-practices.md](./15-best-practices.md) - Architecture, writes, and indexing strategies
- **FAQ**: [./16-faq.md](./16-faq.md) - Debugging, deployment, and troubleshooting
- **Install Troubleshooting**: [./18-install-troubleshooting.md](./18-install-troubleshooting.md) - Package names per registry, platform coverage, loader errors
- **Training DataLoader**: [./19-training-dataloader.md](./19-training-dataloader.md) - PyTorch `MoteDataset`, LeRobot round-trip shape
- **MCP Server**: [./20-mcp.md](./20-mcp.md) - Expose a database to AI agents (read-only, stdio)
- **MCAP Import**: [./21-mcap-import.md](./21-mcap-import.md) - `ros2 bag` / Foxglove recordings → queryable tables (CLI, Python decode hooks, Rust)
- **Benchmark Report**: [./benchmark_report_2026-10-21.md](./benchmark_report_2026-10-21.md) - Multi-engine vector comparison (`make bench-industry`)

### Internal / Archives
- [Benchmark methodology](./benchmark_methodology.md) - how every report is measured
- [Design archive](./design/) - dated internal design docs (0.18 unification, columnar store, roadmap)
- [Paper draft](./paper/) - academic write-up (LaTeX)

## 🚀 Core Features

### 1. **SQL Engine**
Full SQL support, including subqueries, aggregation, JOINs, and index management.

```rust
let db = Database::create("data.mote")?;
db.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT, email TEXT)")?;
db.execute("INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')")?;
let results = db.query("SELECT * FROM users WHERE id = 1")?;
```

### 2. **Multimodal Indexes**
Four index types, and time range queries that need none:

| Index Type | Answers |
|---------|------|
| Column Index (COLUMN) | `query_by_column`, and `COUNT(*)` with an equality predicate |
| Vector Index (VECTOR) | Nearest neighbours by similarity |
| Full-text Index (TEXT) | `MATCH`, ranked by BM25 |
| Spatial Index (SPATIAL) | 3D k-nearest, radius and box queries |
| TIMESTAMP columns | Time range queries, as part of the table scan |

### 3. **High-Performance Batch Operations**
One call for many rows is as fast as an `INSERT` statement with many value
tuples, and three orders of magnitude faster than a statement per row:

```rust
// Batch insert 10,000 records
let mut rows = Vec::new();
for i in 0..10000 {
    let mut row = HashMap::new();
    row.insert("id".to_string(), Value::Integer(i));
    row.insert("name".to_string(), Value::Text(format!("User{}", i).into()));
    rows.push(row);
}

let row_ids = db.batch_insert_map("users", rows)?;
// 10,000 rows in 12 ms: 850,000 rows per second
```

### 4. **MVCC Transactions**
Full transaction support, including savepoints:

```rust
let tx_id = db.begin_transaction()?;

db.execute("INSERT INTO users VALUES (1, 'Alice', 25)")?;
db.savepoint(tx_id, "sp1")?;

db.execute("INSERT INTO users VALUES (2, 'Bob', 30)")?;
db.rollback_to_savepoint(tx_id, "sp1")?; // Only rolls back Bob

db.commit_transaction(tx_id)?; // the table holds Alice
```

## 🎯 Use Cases

- **Embedded AI Applications**: Robots, edge computing devices
- **Vector Database**: RAG, semantic search, recommendation systems
- **Spatiotemporal Data**: Geospatial locations, sensor data
- **Full-Text Search**: Document retrieval, log analysis
- **Real-Time Analytics**: Time series data

## 📊 Performance Metrics

Measured in release builds on an Apple M4; each guide says how:

- **Batch insert**: 10,000 rows in 12 ms — 850,000 rows per second ([Batch Operations](./04-batch-operations.md))
- **Time range queries**: `COUNT(*)` over an hour of a one-million-row table in 1.1 ms ([Timestamp Index](./11-timestamp-index.md))
- **Column index**: `query_by_column` returns 1,000 row ids in 0.003 ms on that table ([Column Index](./07-column-index.md))
- **Vector and full-text search**: recall, latency and index size for defined corpora are in their guides

## 💡 Recommended Usage

1. **Use the SQL API primarily** - concise, powerful, and easy to use
2. **Prefer batch operations** - use `batch_insert_map()` instead of row-by-row inserts
3. **Use indexes wisely** - choose the appropriate index type based on your query patterns
4. **Enable transactions** - ensure data consistency

## 🔗 Quick Links

- [GitHub Repository](https://github.com/motedb/motedb)
- [API Documentation](https://docs.rs/motedb)
- [Website](https://motedb.github.io/)

## 📝 Version Information

The documented version is the crate version in `Cargo.toml`; the
`motedb = "…"` dependency lines in these pages follow it.
Last updated: 2026-12-13

---

**Next**: Read the [Quick Start Guide](./01-quick-start.md) to begin using MoteDB
