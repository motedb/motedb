# Data Types Reference

MoteDB uses the `Value` enum to unify all storage-layer types. The SQL layer passes data through `SqlRow = HashMap<String, Value>`. This document lists the available types and their corresponding Rust APIs.

## Value Enum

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

`Text`, `Vector` and `Blob` keep their data behind an `Arc`; the enum is
`#[non_exhaustive]` — a `match` needs a `_` arm. The types live in
`motedb::types`.

### Integer / Float / Bool

- SQL: `INT`, `FLOAT`, `BOOL`
- Rust: `Value::Integer`, `Value::Float`, `Value::Bool`
- Automatically supports comparison, range queries, and aggregation
- FLOAT columns accept quoted numeric spellings: `'3.5'` and the IEEE
  specials `'NaN'` / `'inf'` / `'Infinity'` (these have no bare SQL
  literal form — a bare `NaN` parses as a column name). Mirrors the
  convention where DATE/VECTOR columns accept their string spellings;
  unparseable text still fails with a clear type error. Regression:
  `tests/test_bug_hunt_v105.rs::probe_nan_inf_roundtrip`.

### Text

- SQL: `TEXT`
- Rust: `Value::Text("alice".into())`
- Compatible with LIKE and full-text search (when combined with `TextDoc`)

### Vector

- SQL: `VECTOR(n)`
- Rust: `Value::Vector(ArcVec::new(vec![0.1; 128]))`
- Compatible with vector indexes. A spatial column is a `GEOMETRY` column,
  not a `VECTOR(n)` one

### Tensor (FP16)

- Legacy type, kept for compatibility; the values are stored as `f32`
- Rust: `Value::Tensor(Box::new(Tensor::new(vec![0.1; 128])))`

### Spatial

- SQL: `GEOMETRY`; values are written as `POINT3D(x, y, z)`, or `POINT(x, y)`
  which is lifted to `z = 0`

```rust
use motedb::types::{Geometry, Point3D, Value};

// A point of the ground plane is stored with z = 0
let point = Geometry::Point3D(Point3D::new(116.4, 39.9, 0.0));
let value = Value::Spatial(Box::new(point));
```

- `Geometry` can also hold `Point`, `LineString` and `Polygon` values; the
  spatial index and the spatial queries take `Point3D` points
- Queries and the index: [Spatial Index](./10-spatial-index.md)

### TextDoc

- Legacy type for full-text indexing (used when mixing multiple fields)
- Rust: `Value::TextDoc(Box::new(Text::new("…".to_string())))`
- Recommended approach: use `TEXT` + `CREATE TEXT INDEX` directly

### Timestamp

```rust
use motedb::types::Timestamp;

let ts = Timestamp::from_secs(1_700_000_000);
let value = Value::Timestamp(ts);
```

- Stored internally as microseconds; supports range queries and sorting
- A `TIMESTAMP` column also takes its string spelling, and the text has to be
  a timestamp: `YYYY-MM-DD`, with `T` or a space and a time, optional
  fraction of a second, optional zone (`Z`, `+08:00`, `-0500`, `+08`). An
  integer is microseconds. `'not a timestamp'`, `'2024-02-30'` and
  `'2024-01-15 25:00:00'` are refused ("Type mismatch for column …: expected
  Timestamp"). Before 0.18.7 they were stored as 1970-01-01. All the forms:
  [Timestamp Index](./11-timestamp-index.md#data-modeling)
- A `DATE` column takes `YYYY-MM-DD` (and one-digit month and day:
  `'2024-2-9'`), a timestamp or an integer number of days; the day has to
  exist

#### Date/time functions

| Function | Behavior |
|------|------|
| `YEAR/MONTH/DAY_OF_MONTH(x)` | Accept **both TIMESTAMP and DATE** columns |
| `HOUR/MINUTE/SECOND(ts)` | TIMESTAMP columns; pre-epoch times use `rem_euclid` so hours stay 0-23 |
| `DATEDIFF(a, b)` | Signed difference **a − b in seconds** (engine convention; not MySQL's days). Accepts TIMESTAMP / DATE / INTEGER(µs) / ISO string literals |
| `CAST(x AS TEXT)` | DATE → `YYYY-MM-DD`; TIMESTAMP → `YYYY-MM-DD HH:MM:SS[.ffffff]`; BLOB → interpreted as UTF-8; VECTOR → `[1, 2, 3]` |
| `CONCAT(a, b, ...)` | **Skips** NULL operands (PostgreSQL / SQLite≥3.44 semantics); the `\|\|` operator propagates NULL per the SQL standard |

- ISO string parsing (INSERT / literals) preserves **fractional seconds**
  to microsecond precision: `'2024-06-01 12:00:00.5'`.

## Row vs SqlRow

| Type | Definition | Purpose |
|------|------------|---------|
| `Row` | `Vec<Value>` | Storage engine native row (internal use) |
| `SqlRow` | `HashMap<String, Value>` | API/SQL layer (recommended) |

```rust
use motedb::types::SqlRow;

let mut row = SqlRow::new();
row.insert("id".to_string(), Value::Integer(1));
```

The `*_map` API methods automatically convert between the two, for example:

```rust
let row_id = db.insert_row_map("users", sql_row)?;
let maybe_row = db.get_row_map("users", row_id)?;
```

## Schema Definition

Specify types via SQL DDL or `TableSchema`:

```rust
use motedb::types::{ColumnDef, ColumnType, TableSchema};

let schema = TableSchema::new(
    "users".to_string(),
    vec![
        ColumnDef::new("id".to_string(), ColumnType::Integer, 0),
        ColumnDef::new("embedding".to_string(), ColumnType::Tensor(128), 1),
    ],
);

db.create_table(schema)?;
```

The last argument of `ColumnDef::new` is the column's position, counting from
0. The `ColumnType` values: `Integer`, `Float`, `Boolean`, `Text`,
`Tensor(usize)` (a `VECTOR(n)` column), `Timestamp`, `Date`, `Spatial`
(`GEOMETRY`), `Blob`.

## Type Conversion and Comparison

- `Value::Integer` and `Value::Float` can be compared with each other
- Other types require strict matching (e.g., `Text` vs `Text`)
- `Value::Null` is only used as a placeholder (recommended to handle at the application layer)

## Common Issues

| Issue | Description |
|-------|-------------|
| SQL writes `NULL` | Maps to `Value::Null`; indexes will skip this entry |
| Vector dimension mismatch | The `dimension` in `CREATE VECTOR INDEX` must match the length of `Value::Vector` |
| Timestamp unit confusion | The API accepts seconds/milliseconds for creation and internally converts to microseconds; keep units consistent when querying |

---

- Related docs: [07~11 Index Topics](./07-column-index.md), [05 Transaction Management](./05-transactions.md)


## BLOB (v0.13)

Binary large object — raw bytes for sensor payloads, serialized messages
(MCAP `data` column) and image frames.

```sql
CREATE TABLE frames (id INTEGER PRIMARY KEY, ts TIMESTAMP, payload BLOB);
INSERT INTO frames VALUES (1, 1700000000000000, X'00fffe0a0b');
SELECT COUNT(*) FROM frames WHERE payload = X'00fffe0a0b';  -- byte equality
```

- Python: `params=[..., b"\x00\xff"]`; retrieved as `bytes` (`bytearray`
  also accepted on input)
- `LENGTH(blob)` returns the **byte count** (SQLite semantics)
- 16 MiB per value cap (prevents accidentally buffering whole files)
- BLOB predicates and scalar functions work on every scan path, including
  segment-merge rewrites (`WHERE LENGTH(payload) > 2`, `IS NOT NULL`)
  — regression: `tests/test_blob_where.rs` (incl. compaction survival).

