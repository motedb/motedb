# Timestamp Index

A range predicate on a `TIMESTAMP` column — `ts >= … AND ts < …`,
`ts BETWEEN … AND …` — is evaluated as part of the table's columnar scan, so
a table with a `TIMESTAMP` column answers time range queries as soon as it
has rows; there is no time-range index to create. A window that holds few
rows — a few seconds of a sparse table — can also be answered from a
[column index](./07-column-index.md) on the column, under the cut-off
described there. Bounds before 1970 are included either way.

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
- Text in a `TIMESTAMP` column has to be a timestamp. These ten spellings all
  name the same instant, 2026-01-01 00:00:05 UTC, whether written into a
  column or compared with one:

  | Spelling | |
  |---|---|
  | `'2026-01-01T00:00:05Z'` | `T` or a space between date and time |
  | `'2026-01-01 00:00:05'` | no zone: UTC |
  | `'2026-01-01T00:00:05+00:00'` | a zone as `±HH:MM` |
  | `'2026-01-01T08:00:05+08'` | … as `±HH` |
  | `'2026-01-01 08:00:05+0800'` | … as `±HHMM` |
  | `'2025-12-31T19:00:05-05:00'` | the instant is what counts, not the clock |
  | `'2026-01-01T00:00:05.500'` | a fraction of a second, up to nine digits |
  | `'2026-01-01'` | a date alone is midnight |
  | `'1767225605000000'` | microseconds, quoted |
  | `1767225605000000` | microseconds, unquoted |

  Every field is checked — the day has to exist on the calendar, the hour is
  below 24, minute and second below 60 — and nothing may follow the zone.
  Anything else is refused with `Type mismatch for column 'ts': expected
  Timestamp`, by `INSERT`, `UPDATE` and the Rust API alike, and the row is
  not stored. Before 0.18.7 such text was accepted and stored as
  1970-01-01 00:00:00: `'…Z'`, `'…+08:00'` and `'not a timestamp'` alike,
  and `'2024-02-30'` came back as March 1. The same parser reads a text
  literal on the right of a comparison, so `WHERE ts = '2026-01-01T08:00:05+08:00'`
  finds the rows.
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

The index is the database's, and an entry is a timestamp and a row id without
its table: with several tables that have a `TIMESTAMP` column, the call
returns the id once for every row under it, from whichever table. Read the
rows from the table in question with `get_row(table, id)` — it returns `None`
for the other tables. SQL does not use this index; a range predicate on a
`TIMESTAMP` column is answered from the table itself.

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
- A zone in the literal is honoured; without one the text is read as UTC.
  There is no session time zone

## Troubleshooting

| Symptom | Explanation |
|---------|-------------|
| Slow queries | Check that the bounds are on the `TIMESTAMP` column itself (a function of it cannot use the column's order); verify the time unit — integers are microseconds |
| No rows match | The bounds are in the wrong unit: `1600000100` is 1970. Write ISO strings |
| `CREATE TABLE` fails with "Expected identifier" | A column is named `timestamp`; it is a keyword — quote it or use another name |
| `INSERT` / `UPDATE` fails with "Type mismatch for column 'ts': expected Timestamp" | The text is not a timestamp: check the calendar day (`2024-02-30`), the hour (`25:00:00`), text after the zone (`…Z` is right, `… UTC` is not). A zone needs a time: `'2026-01-01+08:00'` alone is not accepted |
| A row reads back as 1970-01-01 | It was written by a release before 0.18.7 with text that release could not parse; write it again |
| `query_timestamp_range` returns the id of a row that was deleted | Before 0.18.8 the replay after a non-clean exit applied a `DELETE` to the table and not to this index — it handed the index the key under which the log names the row (the table id above the row id) where the index expects the row id — so the entry stayed and the call answered with the id of a row that is gone. 0.18.8 removes the entry at replay, from logs written by earlier releases too. An entry that an earlier release already wrote into the index file stays until the index is built again; `get_row` returns `None` for such an id, so read the rows through it |

---

- Previous: [10 Spatial Index](./10-spatial-index.md)
- Next: [12 Performance Optimization](./12-performance.md)
