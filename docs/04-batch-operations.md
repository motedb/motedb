# Batch Operations

Bulk inserts: one call for many rows is as fast as an `INSERT` statement with many value tuples, and three orders of magnitude faster than a statement per row.

## Core API

```rust
// Batch insert (rows keyed by column name — recommended):
// batch_insert_map(table_name: &str, sql_rows: Vec<SqlRow>) -> Result<Vec<RowId>>
let row_ids = db.batch_insert_map("users", rows)?;

// Batch insert with vector data — the last argument names the vector columns:
// batch_insert_with_vectors_map(table_name, sql_rows, vector_columns: &[&str])
let row_ids = db.batch_insert_with_vectors_map("documents", rows, &["embedding"])?;
```

`SqlRow` is `HashMap<String, Value>`. `Text` and `Vector` values hold their
data behind an `Arc` — build them with `.into()` and `ArcVec::new(…)` as in
the examples below.

## Performance Comparison

10,000 rows of four columns, release build on an Apple M4:

| Method | Time | Throughput |
|-----|------------|--------|---------|
| One `INSERT` statement per row | 38 s | 264 rows/sec |
| One `INSERT` statement with 10,000 value tuples | 14.6 ms | 690,000 rows/sec |
| `batch_insert_map` | 11.8 ms | 850,000 rows/sec |

Median of 5 runs for the last two (best 13.7 ms and 10.1 ms), 35–39 s over
three runs for the first. A statement per row syncs the write-ahead log once per statement — the
default durability level syncs before it acknowledges a write; one statement
with many rows, and one call of `batch_insert_map`, sync once. More threads
do not change that: eight threads each inserting one row at a time reach
about 300 rows per second under the default level. The figures per durability
level, for one thread and eight, are in the
[API reference](./14-api-reference.md#durabilitylevel).

## Basic Batch Insert

### Example 1: Simple Data

```rust
use motedb::{Database, types::{ArcVec, SqlRow, Value}};

let db = Database::create("data.mote")?;

// Create table
db.execute("CREATE TABLE users (
    id INT,
    name TEXT,
    email TEXT,
    age INT
)")?;

// Prepare data
let mut rows: Vec<SqlRow> = Vec::new();
for i in 0..10000 {
    let mut row = SqlRow::new();
    row.insert("id".to_string(), Value::Integer(i));
    row.insert("name".to_string(), Value::Text(format!("User{}", i).into()));
    row.insert("email".to_string(), Value::Text(format!("user{}@example.com", i).into()));
    row.insert("age".to_string(), Value::Integer(20 + (i % 50)));
    rows.push(row);
}

// Batch insert (very fast!)
let row_ids = db.batch_insert_map("users", rows)?;
println!("Inserted {} rows", row_ids.len());

// Persist to disk
db.flush()?;
```

**Performance**: 10,000 rows in 12 ms (median of 5 runs; Apple M4, release build)

### Example 2: Mixed Data Types

```rust
db.execute("CREATE TABLE products (
    id INT,
    name TEXT,
    price FLOAT,
    in_stock BOOLEAN,
    created_at INT
)")?;

let mut rows: Vec<SqlRow> = Vec::new();
for i in 0..1000 {
    let mut row = SqlRow::new();
    row.insert("id".to_string(), Value::Integer(i));
    row.insert("name".to_string(), Value::Text(format!("Product{}", i).into()));
    row.insert("price".to_string(), Value::Float((i as f64) * 9.99));
    row.insert("in_stock".to_string(), Value::Bool(i % 2 == 0));
    row.insert("created_at".to_string(), Value::Integer(1609459200 + i));
    rows.push(row);
}

db.batch_insert_map("products", rows)?;
```

## Batch Insert with Vector Data

### Example 3: Document Embeddings

```rust
// Create table (with vector column)
db.execute("CREATE TABLE documents (
    id INT,
    title TEXT,
    content TEXT,
    embedding VECTOR(128)
)")?;

// Create vector index
db.execute("CREATE VECTOR INDEX docs_embedding ON documents(embedding)")?;

// Prepare vector data
let mut rows: Vec<SqlRow> = Vec::new();
for i in 0..1000 {
    let mut row = SqlRow::new();
    row.insert("id".to_string(), Value::Integer(i));
    row.insert("title".to_string(), Value::Text(format!("Document {}", i).into()));
    row.insert("content".to_string(), Value::Text(format!("Content of document {}", i).into()));

    // Generate 128-dimensional vector (in practice, use real embeddings)
    let embedding: Vec<f32> = (0..128).map(|j| (i as f32 + j as f32) / 1000.0).collect();
    row.insert("embedding".to_string(), Value::Vector(ArcVec::new(embedding)));

    rows.push(row);
}

// Batch insert (automatically triggers vector index construction)
let row_ids = db.batch_insert_with_vectors_map("documents", rows, &["embedding"])?;

db.flush()?;
```

**Performance**: 1,000 rows with 128-dimensional vectors in 9 ms; the same rows through `batch_insert_map` take the same time (median of 5 runs; Apple M4, release build)

## Batch Insert with Spatial Data

### Example 4: Geographic Locations

Spatial columns are `GEOMETRY` columns that hold points; a point on the
ground is stored with `z = 0`.

```rust
use motedb::types::{Geometry, Point3D, SqlRow, Value};

// Create table
db.execute("CREATE TABLE locations (
    id INT PRIMARY KEY,
    name TEXT,
    coords GEOMETRY,
    category TEXT
)")?;

// Create spatial index — it covers the whole coordinate space
db.execute("CREATE SPATIAL INDEX locations_coords ON locations(coords)")?;

// Batch insert location data
let mut rows: Vec<SqlRow> = Vec::new();
for i in 0..5000 {
    let mut row = SqlRow::new();
    row.insert("id".into(), Value::Integer(i));
    row.insert("name".into(), Value::Text(format!("Location {}", i).into()));

    // Generate coordinates (longitude, latitude)
    let lon = -180.0 + (i as f64 * 0.072) % 360.0;
    let lat = -90.0 + (i as f64 * 0.036) % 180.0;
    let point = Point3D::new(lon, lat, 0.0);
    row.insert("coords".into(), Value::Spatial(Box::new(Geometry::Point3D(point))));

    let category = match i % 3 {
        0 => "Restaurant",
        1 => "Hotel",
        _ => "Attraction",
    };
    row.insert("category".into(), Value::Text(category.into()));

    rows.push(row);
}

db.batch_insert_map("locations", rows)?;
db.flush()?;
```

The queries are described in [Spatial Index](./10-spatial-index.md).

## Batch Insert + Indexes

### Recommended Pattern 1: Insert First, Create Index After

```rust
// 1. Batch insert data
let row_ids = db.batch_insert_map("users", rows)?;

// 2. Create column index (built automatically)
db.execute("CREATE INDEX users_email ON users(email)")?;

// 3. Persist to disk
db.flush()?;
```

**Advantage**: Index is built in a single pass, highest efficiency.

### Recommended Pattern 2: Create Index First, Auto-update During Batch Insert

```rust
// 1. Create index first
db.execute("CREATE INDEX users_email ON users(email)")?;

// 2. Batch insert (index is incrementally updated automatically)
let row_ids = db.batch_insert_map("users", rows)?;

// 3. Persist to disk
db.flush()?;
```

**Advantage**: Suitable for continuous write scenarios.

## Batch Insert for Large Datasets

For very large datasets (millions of rows), batch insertion in chunks is recommended:

```rust
const BATCH_SIZE: usize = 10000;
let total_rows = 1_000_000;

for batch_start in (0..total_rows).step_by(BATCH_SIZE) {
    let batch_end = (batch_start + BATCH_SIZE).min(total_rows);

    // Prepare current batch data
    let mut batch_rows: Vec<SqlRow> = Vec::new();
    for i in batch_start..batch_end {
        let mut row = SqlRow::new();
        row.insert("id".to_string(), Value::Integer(i as i64));
        row.insert("data".to_string(), Value::Text(format!("Data {}", i).into()));
        batch_rows.push(row);
    }

    // Batch insert
    db.batch_insert_map("large_table", batch_rows)?;

    // Flush every 10 batches
    if (batch_start / BATCH_SIZE) % 10 == 0 {
        db.flush()?;
        println!("Processed {} rows", batch_end);
    }
}

// Final flush
db.flush()?;
```

## Batch Insert + Transactions

```rust
// Begin transaction
let tx_id = db.begin_transaction()?;

// Batch insert
let row_ids = db.batch_insert_map("users", rows)?;

// Check result
if row_ids.len() == rows.len() {
    db.commit_transaction(tx_id)?;
    println!("Successfully inserted {} rows", row_ids.len());
} else {
    db.rollback_transaction(tx_id)?;
    println!("Insert failed, transaction rolled back");
}
```

## Performance Optimization Tips

### 1. Use an Appropriate Batch Size

```rust
// Recommended batch sizes
const OPTIMAL_BATCH_SIZE: usize = 10000;

// Small batches (< 1000): marginal performance improvement
// Medium batches (1000-10000): optimal performance
// Large batches (> 50000): increased memory usage
```

### 2. Deferred Index Construction

```rust
// Large datasets: insert first, create index after
db.batch_insert_map("users", rows)?;
db.execute("CREATE INDEX users_email ON users(email)")?;
```

### 3. Adjust Memory Configuration

```rust
use motedb::DBConfig;

// A larger LSM memtable; the rest stays at its default
let config = DBConfig {
    lsm_config: motedb::LSMConfig {
        memtable_size_limit: 32 * 1024 * 1024,
        ..Default::default()
    },
    ..Default::default()
};

let db = Database::create_with_config("data.mote", config)?;
```

All fields are listed in [Installation & Configuration](./02-installation.md).

### 4. Keep Automatic Checkpoints out of the Way (Bulk Writes)

```rust
let config = DBConfig {
    auto_checkpoint: None,  // No checkpoint behind your back
    ..Default::default()
};

db.batch_insert_map("users", batch1)?;
db.batch_insert_map("users", batch2)?;
db.batch_insert_map("users", batch3)?;
db.flush()?;      // Write the buffers out
db.checkpoint()?; // ... and merge what was written
```

## Common Errors

### Error 1: Field Name Mismatch

```rust
// Wrong: field names don't match
let mut row = HashMap::new();
row.insert("user_id".to_string(), Value::Integer(1));  // table field is 'id'
row.insert("user_name".to_string(), Value::Text("Alice".into()));

// Correct: field names must match the table schema
let mut row = HashMap::new();
row.insert("id".to_string(), Value::Integer(1));
row.insert("name".to_string(), Value::Text("Alice".into()));
```

### Error 2: Type Mismatch

```rust
// Wrong: type mismatch
row.insert("age".to_string(), Value::Text("25".into()));  // should be Integer

// Correct
row.insert("age".to_string(), Value::Integer(25));
```

### Error 3: Copying the Files While Data Is Still Buffered

A committed write is in the write-ahead log and comes back at the next open —
a handle that is simply dropped writes everything out, so a batch insert is
not lost when the program ends without `flush()`. What `flush()` is for is a
point at which the files themselves must be complete:

```rust
// Wrong: the copy may miss rows that are still in the write buffer
db.batch_insert_map("users", rows)?;
std::fs::copy("myapp.mote/columnar_ms/users/0000000001.sst", "backup.sst")?;

// Correct
db.batch_insert_map("users", rows)?;
db.flush()?; // ... or db.backup_to("backup.mote")?, which copies a consistent snapshot
std::fs::copy("myapp.mote/columnar_ms/users/0000000001.sst", "backup.sst")?;
```

## Complete Example: Multi-modal Data Bulk Import

```rust
use motedb::{
    types::{ArcVec, Geometry, Point3D, SqlRow, Value},
    Database,
};

fn main() -> motedb::Result<()> {
    let db = Database::create("multimodal.mote")?;

    // Create table
    db.execute("CREATE TABLE robot_observations (
        id INT,
        observed_at INT,
        location GEOMETRY,
        image_embedding VECTOR(512),
        description TEXT,
        confidence FLOAT
    )")?;

    // Create indexes
    db.execute("CREATE VECTOR INDEX obs_embedding ON robot_observations(image_embedding)")?;
    db.execute("CREATE SPATIAL INDEX obs_location ON robot_observations(location)")?;

    // Batch insert
    let mut rows: Vec<SqlRow> = Vec::new();
    for i in 0..1000 {
        let mut row = SqlRow::new();
        row.insert("id".to_string(), Value::Integer(i));
        row.insert("observed_at".to_string(), Value::Integer(1609459200 + i));
        let point = Point3D::new(
            (i as f64) % 100.0,
            ((i * 2) as f64) % 100.0,
            0.5,
        );
        row.insert(
            "location".to_string(),
            Value::Spatial(Box::new(Geometry::Point3D(point))),
        );
        let embedding: Vec<f32> = (0..512).map(|j| (i as f32 + j as f32) / 10000.0).collect();
        row.insert("image_embedding".to_string(), Value::Vector(ArcVec::new(embedding)));
        row.insert("description".to_string(), Value::Text(format!("Observation {}", i).into()));
        row.insert("confidence".to_string(), Value::Float(0.8 + (i % 20) as f64 / 100.0));
        rows.push(row);
    }

    let row_ids = db.batch_insert_with_vectors_map(
        "robot_observations",
        rows,
        &["image_embedding"]
    )?;

    println!("Inserted {} observations", row_ids.len());

    db.flush()?;
    Ok(())
}
```

## Next Steps

- [Transaction Management](./05-transactions.md) - Transactions + batch operations
- [Index System](./06-indexes-overview.md) - Optimize queries after batch inserts
- [Performance Tuning](./12-performance.md) - In-depth performance optimization

---

**Previous**: [SQL Operations](./03-sql-operations.md)
**Next**: [Transaction Management](./05-transactions.md)
