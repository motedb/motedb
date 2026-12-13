# Index System Overview

MoteDB has four kinds of index — column, vector, full-text and spatial — and
answers time range predicates on a `TIMESTAMP` column without one. Each guide
says what its index changes, with measurements on a stated table (release
build on an Apple M4 unless the guide says otherwise).

## Index Types Summary

| Index Type | Answers | Applicable Scenarios |
|---------|------|---------|---------|
| [Column Index](#column-index-column) | `query_by_column`, and `COUNT(*)` with an equality predicate | Lookups by value |
| [Vector Index](#vector-index-vector) | Nearest neighbours by similarity | RAG, recommendation systems |
| [Full-text Index](#full-text-index-text) | `MATCH`, ranked by BM25 | Document retrieval, log analysis |
| [Spatial Index](#spatial-index-spatial) | 3D k-nearest, radius and box queries | Robotics, point clouds |
| [Time Ranges](#time-ranges-timestamp) | Range predicates on a `TIMESTAMP` column | Logs, sensor data |

## Column Index (COLUMN)

### Overview

A B+-Tree from a column's values to the row ids that hold them.

### Creating an Index

```rust
// Method 1: SQL
db.execute("CREATE INDEX users_email ON users(email)")?;

// Method 2: API
db.create_column_index("users", "email")?;
```

Either way the index is registered: `SHOW INDEXES` lists it, `DROP INDEX`
removes it, and `DROP TABLE` removes it with the table. The API names the
index after the table and the column — `users.email` — so dropping it by
name takes the name in quotes: `DROP INDEX "users.email"`.

### What the Index Changes

On a table of one million rows:

- `query_by_column` returns the 1,000 row ids of a value in 0.003 ms. It
  needs the index; without one it returns an error.
- `SELECT COUNT(*) … WHERE cat = 'c500'` is answered from the index.
- Fetching rows by a predicate — equality, a range, `IN`, a join, `GROUP BY`
  — is a scan of the columnar storage, 5–15 ms with an index and without.

**Detailed documentation**: [Column Index Guide](./07-column-index.md)

## Vector Index (VECTOR)

### Overview

An approximate nearest neighbour index — a DiskANN-based graph — for a
`VECTOR` column.

### Creating an Index

```rust
// Method 1: SQL
db.execute("CREATE VECTOR INDEX docs_embedding ON documents(embedding)")?;

// Method 2: API — the name is the table and the column
db.create_vector_index("docs_embedding", 128)?;
```

### Use Cases

```rust
// The 10 most similar rows
db.query("
    SELECT * FROM documents
    ORDER BY embedding <-> [0.1, 0.2, ..., 0.5]
    LIMIT 10
")?;

// Three distance metrics
// <->  L2 Distance (Euclidean)
// <#>  Inner Product — the inner product itself, so larger is closer:
//      order DESC to list the most similar rows first
// <=>  Cosine Distance
```

### Performance Data

1,000 rows with a 128-dimensional vector: 9 ms through
`batch_insert_with_vectors_map`, the same through `batch_insert_map`. Recall
and query latency depend on the data: the guide has them for a defined
corpus.

**Detailed documentation**: [Vector Index Guide](./08-vector-index.md)

## Full-text Index (TEXT)

### Overview

A BM25 index with pluggable tokenizers — whitespace, n-gram and Jieba for
Chinese text.

### Creating an Index

```rust
// Method 1: SQL
db.execute("CREATE TEXT INDEX articles_content ON articles(content)")?;

// Method 2: API — the name is the table and the column
db.create_text_index("articles_content")?;
```

The index is built over the rows that are in the table when it is created;
rows written later are indexed as they are written.

### Use Cases

```rust
// Rows that match
db.query("
    SELECT * FROM articles
    WHERE MATCH(content, 'rust database')
")?;

// Ranked by BM25 score
db.query("
    SELECT *, BM25_SCORE(content, 'rust database') as score
    FROM articles
    WHERE MATCH(content, 'rust database')
    ORDER BY score DESC
    LIMIT 20
")?;
```

**Detailed documentation**: [Full-text Index Guide](./09-text-index.md)

## Spatial Index (SPATIAL)

### Overview

An i-Octree over the 3D points of a `GEOMETRY` column. `SPATIAL` and `OCTREE`
name the same index; it takes no bounds.

### Creating an Index

```rust
// `coords` must be a GEOMETRY column (a VECTOR column is rejected with
// "requires SPATIAL column")
db.execute("CREATE SPATIAL INDEX locations_coords ON locations(coords)")?;
```

`CREATE … INDEX` on a name that already has an index fails with "already
exists" before anything is touched; `CREATE … INDEX IF NOT EXISTS …` creates
it only when it does not exist yet.

### Use Cases

```rust
// Bounding box
db.query("
    SELECT * FROM locations
    WHERE ST_WITHIN_3D(coords, 116.0, 39.0, 0.0, 117.0, 40.0, 10.0)
")?;

// The 10 nearest points
db.query("
    SELECT * FROM locations
    WHERE ST_KNN_3D(coords, 116.4, 39.9, 0.0, 10)
")?;
```

**Detailed documentation**: [Spatial Index Guide](./10-spatial-index.md)

## Time Ranges (TIMESTAMP)

### Overview

A range predicate on a `TIMESTAMP` column is evaluated as part of the table's
columnar scan. There is no index to create.

### Creating an Index

```rust
// Nothing to create: a table with a TIMESTAMP column answers time range
// queries as soon as it has rows. `timestamp` is a keyword — name the
// column `ts` or `created_at`.
db.execute("CREATE TABLE sensor_data (
    id INT PRIMARY KEY,
    sensor_id INT,
    value FLOAT,
    ts TIMESTAMP
)")?;
```

### Use Cases

```rust
// Time range
db.query("
    SELECT * FROM sensor_data
    WHERE ts >= '2021-01-01 00:00:00'
      AND ts <= '2021-01-02 00:00:00'
")?;

// Combined with aggregation
db.query("
    SELECT
        sensor_id,
        AVG(value) as avg_value,
        COUNT(*) as count
    FROM sensor_data
    WHERE ts >= '2021-01-01 00:00:00'
      AND ts <= '2021-01-02 00:00:00'
    GROUP BY sensor_id
")?;
```

### Performance Data

On a table of one million rows — one row per second — a `COUNT(*)` over an
hour or a day takes 1.1 ms and `GROUP BY sensor_id` with `AVG(value)` over
the same windows 5.1–5.6 ms.

**Detailed documentation**: [Timestamp Index Guide](./11-timestamp-index.md)

## Index Selection Guide

### Scenario 1: User Management System

```rust
db.execute("CREATE TABLE users (
    id INT PRIMARY KEY,
    email TEXT,
    age INT,
    created_at TIMESTAMP
)")?;

// Rows by email are a scan of the table — a few milliseconds per million
// rows. A column index is for code that calls `query_by_column`:
db.create_column_index("users", "email")?;
```

### Scenario 2: Document Retrieval System (RAG)

```rust
db.execute("CREATE TABLE documents (
    id INT PRIMARY KEY,
    title TEXT,
    content TEXT,
    embedding VECTOR(768),
    created_at TIMESTAMP
)")?;

// Vector index (semantic search)
db.execute("CREATE VECTOR INDEX docs_embedding ON documents(embedding)")?;

// Full-text index (keyword search)
db.execute("CREATE TEXT INDEX docs_content ON documents(content)")?;
```

### Scenario 3: LBS Application

```rust
db.execute("CREATE TABLE pois (
    id INT PRIMARY KEY,
    name TEXT,
    category TEXT,
    coords GEOMETRY
)")?;

// Spatial index (k-nearest, radius and box queries)
db.execute("CREATE SPATIAL INDEX pois_coords ON pois(coords)")?;
```

### Scenario 4: IoT Sensor Data

```rust
db.execute("CREATE TABLE sensor_readings (
    id INT PRIMARY KEY,
    sensor_id INT,
    value FLOAT,
    location GEOMETRY,
    ts TIMESTAMP
)")?;

// Spatial index (query by location)
db.execute("CREATE SPATIAL INDEX readings_location ON sensor_readings(location)")?;

// Time range queries need no index
```

## Index Management

### View Indexes

```rust
let result = db.query("SHOW INDEXES FROM users")?;
```

### Drop an Index

```rust
db.execute("DROP INDEX users_email ON users")?;
```

`DROP INDEX` removes the index, its registry entry and its files under `indexes/`;
creating an index again under the same name builds it from the rows that are in the
table at that point. `DROP TABLE` does the same for every index of the table.

### Index Statistics

```rust
// Vector index statistics
let stats = db.vector_index_stats("docs_embedding")?;
println!("Total vectors: {}", stats.total_vectors);

println!("Dimension: {}", stats.dimension);
println!("Memory usage: {} bytes", stats.memory_usage);
```

`vector_index_stats()` returns an error when no vector index of that name is loaded.
There is no statistics call for column, full-text or spatial indexes.

## Bulk Insert Performance

10,000 rows of four columns take 12 ms through `batch_insert_map()` — 850,000
rows per second; a statement per row takes 38 s. 1,000 rows with a
128-dimensional vector take 9 ms through `batch_insert_with_vectors_map()`.
[Batch Operations](./04-batch-operations.md) has the comparison.

## Best Practices

1. **Insert data first, create indexes later**: an index is built over the table in one pass instead of being updated row by row
2. **Create the index a search needs**: vector, full-text and spatial searches scan the whole table without one; a column index is for `query_by_column` and equality counts
3. **Prefer batch operations**: use `batch_insert_map()` and its variants

## Next Steps

- [Column Index Guide](./07-column-index.md)
- [Vector Index Guide](./08-vector-index.md)
- [Full-text Index Guide](./09-text-index.md)
- [Spatial Index Guide](./10-spatial-index.md)
- [Timestamp Index Guide](./11-timestamp-index.md)

---

**Previous**: [Transaction Management](./05-transactions.md)
**Next**: [Column Index](./07-column-index.md)
