# Quick Start

Get started with MoteDB in 5 minutes and learn about its core features and usage.

## Installation

Add the dependency in your `Cargo.toml`:

```toml
[dependencies]
motedb = "0.18"
```

Python and Node.js users: `pip install motedb-python` / `npm install motedb`
(see [02-installation.md](./02-installation.md) for the full matrix).

## Basic Usage

### 1. Create a Database

```rust
use motedb::{Database, Result};

fn main() -> Result<()> {
    // Create a new database
    let db = Database::create("myapp.mote")?;

    Ok(())
}
```

The next time the program runs, open the database that exists now:
`Database::open("myapp.mote")?`.

> **Path handling:** a database is a directory (holding `meta.bin`, `wal/`,
> `columnar_ms/`, `lsm/`, `indexes/`). A path with a `.mote` suffix is used
> as it is; for any other path the suffix is put in place of the last one
> (`myapp` → `myapp.mote/`, `myapp.motedb` → `myapp.mote`). Pass the exact
> directory name (with `.mote`) when you script backups — copy the whole
> directory, not a single file.

### 2. Create Tables

```rust
// Create a users table
db.execute("CREATE TABLE users (
    id INT,
    name TEXT,
    email TEXT,
    age INT
)")?;

// Create a documents table (with a vector field)
db.execute("CREATE TABLE documents (
    id INT,
    title TEXT,
    content TEXT,
    embedding VECTOR(128)
)")?;
```

### 3. Insert Data

#### Method 1: SQL Insert (Recommended)

```rust
// Single row insert
db.execute("INSERT INTO users VALUES (1, 'Alice', 'alice@example.com', 25)")?;

// Batch insert (SQL)
db.execute("INSERT INTO users VALUES
    (2, 'Bob', 'bob@example.com', 30),
    (3, 'Carol', 'carol@example.com', 28)")?;
```

#### Method 2: API Batch Insert (High Performance)

```rust
use motedb::types::{SqlRow, Value};

// Batch insert: one call for many rows
let mut rows: Vec<SqlRow> = Vec::new();
for i in 0..1000 {
    let mut row = SqlRow::new();
    row.insert("id".to_string(), Value::Integer(i));
    row.insert("name".to_string(), Value::Text(format!("User{}", i).into()));
    row.insert("email".to_string(), Value::Text(format!("user{}@example.com", i).into()));
    row.insert("age".to_string(), Value::Integer(20 + (i % 40)));
    rows.push(row);
}

let row_ids = db.batch_insert_map("users", rows)?;
println!("Inserted {} rows", row_ids.len());
```

### 4. Query Data

```rust
use motedb::QueryResult;

// Simple query: one Vec<Value> per row, in the order of the SELECT list
let results = db.query("SELECT * FROM users WHERE age > 25")?;
println!("Found {} users", results.len());

// With the column names
let result = db
    .execute("SELECT name, email FROM users WHERE age > 25")?
    .materialize()?;
if let QueryResult::Select { columns, rows } = result {
    println!("{:?}", columns);
    for row in &rows {
        println!("Name: {:?}", row[0]);
    }
}

// Aggregate query
let avg_result = db.query("SELECT AVG(age) AS avg_age FROM users")?;
```

### 5. Update and Delete

```rust
// Update data
db.execute("UPDATE users SET age = 26 WHERE name = 'Alice'")?;

// Delete data
db.execute("DELETE FROM users WHERE age < 20")?;
```

## Creating Indexes

Indexes can significantly improve query performance.

### Column Index (Equality/Range Queries)

```rust
db.execute("CREATE INDEX users_email ON users(email)")?;

let results = db.query("SELECT * FROM users WHERE email = 'alice@example.com'")?;
```

On a table of one million rows this query takes about 5 ms whether or not
the column has an index — the engine scans the columnar storage either way.
The index is what `query_by_column` reads, and what answers a
`SELECT COUNT(*) … WHERE email = …`. The numbers are in
[Column Index](./07-column-index.md).

### Vector Index (Similarity Search)

```rust
// Create a vector index
db.execute("CREATE VECTOR INDEX docs_embedding ON documents(embedding)")?;

// Vector KNN search: the 10 rows nearest to a query vector of the same
// dimension. A query built in Rust is spliced in as a literal.
let query: Vec<f32> = (0..128).map(|i| i as f32 / 128.0).collect();
let literal: Vec<String> = query.iter().map(|x| x.to_string()).collect();
let results = db.query(&format!(
    "SELECT * FROM documents ORDER BY embedding <-> [{}] LIMIT 10",
    literal.join(",")
))?;
```

### Full-Text Index (Text Search)

```rust
// Create a full-text index
db.execute("CREATE TEXT INDEX documents_content ON documents(content)")?;

// BM25 full-text search
let results = db.query(
    "SELECT * FROM documents WHERE MATCH(content, 'rust database')"
)?;
```

## Transaction Support

```rust
// Begin a transaction
let tx_id = db.begin_transaction()?;

db.execute("INSERT INTO users VALUES (100, 'Dave', 'dave@example.com', 35)")?;
db.execute("INSERT INTO users VALUES (101, 'Eve', 'eve@example.com', 32)")?;

// Commit the transaction
db.commit_transaction(tx_id)?;

// Or rollback
// db.rollback_transaction(tx_id)?;
```

### Savepoints (Transaction Checkpoints)

```rust
let tx_id = db.begin_transaction()?;

db.execute("INSERT INTO users VALUES (200, 'Frank', 'frank@example.com', 40)")?;
db.savepoint(tx_id, "sp1")?;

db.execute("INSERT INTO users VALUES (201, 'Grace', 'grace@example.com', 38)")?;
db.rollback_to_savepoint(tx_id, "sp1")?; // Only rolls back Grace

db.commit_transaction(tx_id)?; // Frank will be preserved
```

## Persistence

```rust
// Write everything buffered out to the files
db.flush()?;

// Close the database: it flushes first. Dropping the handle does the same.
db.close()?;
```

## Complete Example

```rust
use motedb::types::{SqlRow, Value};
use motedb::{Database, QueryResult, Result};

fn main() -> Result<()> {
    // 1. Create the database
    let db = Database::create("demo.mote")?;

    // 2. Create a table
    db.execute("CREATE TABLE products (
        id INT,
        name TEXT,
        price FLOAT,
        category TEXT
    )")?;

    // 3. Batch insert data
    let mut rows: Vec<SqlRow> = Vec::new();
    for i in 0..100 {
        let mut row = SqlRow::new();
        row.insert("id".to_string(), Value::Integer(i));
        row.insert("name".to_string(), Value::Text(format!("Product{}", i).into()));
        row.insert("price".to_string(), Value::Float((i as f64) * 9.99));
        let category = if i % 2 == 0 { "Electronics" } else { "Books" };
        row.insert("category".to_string(), Value::Text(category.into()));
        rows.push(row);
    }
    db.batch_insert_map("products", rows)?;

    // 4. Create an index
    db.execute("CREATE INDEX products_category ON products(category)")?;

    // 5. Query data
    let results = db.query(
        "SELECT * FROM products WHERE category = 'Electronics' AND price < 200"
    )?;
    println!("Found {} products", results.len());

    // 6. Aggregate query
    let avg_result = db
        .execute(
            "SELECT category, AVG(price) AS avg_price FROM products GROUP BY category",
        )?
        .materialize()?;
    if let QueryResult::Select { rows, .. } = avg_result {
        for row in &rows {
            println!("Category: {:?}, Avg Price: {:?}", row[0], row[1]);
        }
    }

    // 7. Write everything out and close
    db.close()?;

    Ok(())
}
```

## Performance Tips

1. **Prefer batch operations**: 10,000 single-row `INSERT` statements take 38 s — each one waits for its own fsync; one statement with 10,000 value tuples takes 15 ms, and `batch_insert_map()` 12 ms (Apple M4, release build)
2. **Create indexes after a bulk load**: the index is built over the table once, instead of being updated row by row
3. **Use transactions** for statements that belong together; they also share one fsync
4. **Durability is the default**: a committed write is synced before it is acknowledged, and `close()` — or dropping the handle — writes everything out

## Next Steps

- [SQL Operations Guide](./03-sql-operations.md) - Learn the complete SQL syntax
- [Batch Operations Guide](./04-batch-operations.md) - High-performance batch insert techniques
- [Index System](./06-indexes-overview.md) - Deep dive into the five index types
- [API Reference](./14-api-reference.md) - Complete API documentation

## FAQ

**Q: Should I use SQL or the API?**
A: SQL for everything it can express; `batch_insert_map()` when many rows go in at
once and the rows are built in Rust anyway.

**Q: When should I create indexes?**
A: Either. An index created after the rows are in is built from the table in one
pass; one created before them is kept current as rows are written. For a bulk load,
creating the indexes afterwards is the faster order.

**Q: How do I ensure no data is lost?**
A: A committed write is in the write-ahead log, and with the default
`DurabilityLevel::GroupCommit` it is fsynced before it is acknowledged. `close()`
— or dropping the handle — writes everything out; `flush()` does that at a point
of your choosing.

---

**Previous**: [Installation & Configuration](./02-installation.md)
**Next**: [SQL Operations](./03-sql-operations.md)
