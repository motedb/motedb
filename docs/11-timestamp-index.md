# Timestamp Index

A range predicate on a `TIMESTAMP` column — `ts >= … AND ts < …`,
`ts BETWEEN … AND …` — is evaluated as part of the table's columnar scan.
There is no index to create: a table with a `TIMESTAMP` column answers time
range queries as soon as it has rows.

On a table of one million rows — one row per second, release build on an
Apple M4 — a `COUNT(*)` over an hour or over a day takes 1.1 ms,
`GROUP BY sensor_id` with `AVG(value)` over the same windows 5.1–5.6 ms, and
the 100 newest rows of one sensor within an hour 1.3 ms.

## Data Modeling

```sql
CREATE TABLE sensor_data (
    id INT PRIMARY KEY,
    sensor_id INT,
    value FLOAT,
    ts TIMESTAMP
);
```

- `TIMESTAMP` holds microseconds since the Unix epoch.
- In SQL, write an instant as a quoted ISO string, `'2026-01-11 12:00:00'`,
  or as an integer number of microseconds. An integer is microseconds:
  `ts >= 1600000100` is the 13th of January 1970, not 2020.
- `timestamp` is a keyword and cannot be a column name unless it is quoted;
  `ts` and `created_at` are the usual choices.
- `CREATE TABLE readings (ts TIMESTAMP, v FLOAT) TIMESERIES(ts)` declares an
  append-only time-series table (see
  [SQL Operations](./03-sql-operations.md)).

## Write Example

```rust
use motedb::types::{SqlRow, Timestamp, Value};
use motedb::Database;

let db = Database::create("sensor.mote")?;

db.execute(
    "CREATE TABLE sensor_data (
        id INT PRIMARY KEY,
        sensor_id INT,
        value FLOAT,
        ts TIMESTAMP
    )",
)?;

let mut rows: Vec<SqlRow> = Vec::new();
for i in 0..10_000 {
    let mut row = SqlRow::new();
    row.insert("id".to_string(), Value::Integer(i));
    row.insert("sensor_id".to_string(), Value::Integer(i % 128));
    row.insert("value".to_string(), Value::Float((i as f64) * 0.01));
    row.insert(
        "ts".to_string(),
        Value::Timestamp(Timestamp::from_secs(1_600_000_000 + i)),
    );
    rows.push(row);
}

db.batch_insert_map("sensor_data", rows)?;
```

`Timestamp::from_secs`, `from_millis` and `from_micros` build the value; the
column always stores microseconds. Row `i` of the example is the `i`-th
second after 2020-09-13 12:26:40 UTC.

## Query Examples

### SQL

```sql
SELECT sensor_id, AVG(value)
FROM sensor_data
WHERE ts >= '2020-09-13 12:41:40' AND ts <= '2020-09-13 12:48:20'
GROUP BY sensor_id;
```

### Rust API

```rust
// The bounds are microseconds since the Unix epoch, both inclusive
let row_ids = db.query_timestamp_range(1_600_000_100_000_000, 1_600_000_500_000_000)?;
```

Returns the ids of the rows in the range — for the table above, the 401 ids
of rows 100 to 500. The bounds may be negative (timestamps before 1970), and
a range that crosses the epoch returns its rows as well.

## Combining with a Filter on Another Column

```sql
SELECT *
FROM sensor_data
WHERE sensor_id = 42
  AND ts >= '2020-09-13 12:41:40' AND ts <= '2020-09-13 12:48:20'
ORDER BY ts DESC
LIMIT 100;
```

The filter on `sensor_id` does not need an index here: the query is a scan
of the table (`EXPLAIN` shows `col_segment full scan`), 1.3 ms for the table
above.

## Best Practices

- Run `CHECKPOINT` after a large load: the rows written since the last one
  are merged, and queries over a table of few segments are the fastest
- Write timestamps as ISO strings or `Value::Timestamp`, so that the unit is
  never in doubt

## Troubleshooting

| Symptom | Explanation |
|---------|-------------|
| Slow queries | Check that the bounds are on the `TIMESTAMP` column itself (a function of it cannot use the column's order); verify the time unit — integers are microseconds |
| No rows match | The bounds are in the wrong unit: `1600000100` is 1970. Write ISO strings |
| `CREATE TABLE` fails with "Expected identifier" | A column is named `timestamp`; it is a keyword — quote it or use another name |

---

- Previous: [10 Spatial Index](./10-spatial-index.md)
- Next: [12 Performance Optimization](./12-performance.md)
