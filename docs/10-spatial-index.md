# Spatial Index

An i-Octree index over columns of 3D points (`GEOMETRY`): nearest-neighbour,
radius and box queries for SLAM, robotics and 3D perception — and for
two-dimensional points stored with `z = 0`.

## Data Modeling

```sql
CREATE TABLE locations (
    id INT,
    name TEXT,
    coords GEOMETRY, -- POINT3D alias; POINT(lon, lat) literals get z=0
    category TEXT
);
```

## Creating an Index

```sql
-- SPATIAL and OCTREE are synonyms; the index type is i-Octree
CREATE SPATIAL INDEX locations_coords ON locations(coords);
```

> Model spatial columns as `GEOMETRY` (a `VECTOR(2)` column is rejected
> by the OCTREE index with "requires SPATIAL column"). Older docs showing
> `coords VECTOR(2)` + a Rust `create_spatial_index()` API are
> outdated — this section is authoritative. Regression:
> `tests/test_bug_hunt_v104.rs::probe_spatial_within_bbox`.

## Write Example

```rust
use motedb::types::{Geometry, Point3D, SqlRow, Value};
use std::collections::HashMap;

let mut rows = Vec::new();
for i in 0..5000 {
    let mut row = HashMap::new();
    row.insert("id".into(), Value::Integer(i));
    row.insert("name".into(), Value::Text(format!("POI {}", i).into()));
    let point = Point3D::new(116.0 + i as f64 * 0.01, 39.0, 0.0);
    row.insert(
        "coords".into(),
        Value::Spatial(Box::new(Geometry::Point3D(point))),
    );
    row.insert("category".into(), Value::Text("restaurant".into()));
    rows.push(row);
}

db.batch_insert_map("locations", rows)?;
db.flush()?;
```

## Query API

### SQL

```sql
SELECT id, name
FROM locations
WHERE ST_WITHIN(coords, 116.0, 39.0, 117.0, 40.0);
```

There is no Rust spatial-search method; these queries are SQL only.

`ST_KNN_3D(pt, x, y, z, k)` keeps the k nearest rows. Without `ORDER BY` the
rows come out nearest first, with or without a spatial index; `ORDER BY`,
`AND` / `OR` / `NOT`, aggregates and `GROUP BY` apply on top of the k rows,
and `LIMIT n OFFSET m` skips the first m of them and keeps the next n in that
order. `ST_RADIUS_3D` and `ST_WITHIN_3D` page the same way over the rows they
match. Inside a transaction the predicates see the transaction's own writes
(see docs/05).

`ORDER BY ST_DISTANCE_3D(pt, x, y, z)` ranks by distance — nearest first,
or farthest first with `DESC` — and `LIMIT n OFFSET m` pages the ranking,
whether or not the table has a spatial index. In the SELECT list the
predicates are per-row flags: `SELECT id, ST_KNN_3D(pt, x, y, z, 3) AS near
FROM t`. In every spelling the column may carry the table name or the alias
given in `FROM` (`t.loc`).

### After a crash

The i-Octree is written to disk by `close()` and by `db.flush()`; a process
that dies without closing (kill -9, power loss) can leave it behind the table
— points missing, a moved point still at its old place. On the next open
MoteDB rebuilds the spatial indexes from the table when the previous shutdown
was not clean or a table replayed WAL records; `open()` returns when that is
finished, and a clean reopen rebuilds nothing. A handle that is dropped
without `close()` flushes the index first.

## Distance Semantics

- `ST_WITHIN(pt, x0, y0, x1, y1)` is **2D** (x/y only). Use the `_3D`
  suffixed variants (`ST_WITHIN_3D`, `ST_DISTANCE_3D`) when z participates.
- `ORDER BY loc <-> ST_POINT(x, y)` computes the **full 3D distance**, and
  `ST_POINT(x, y)` is lifted to z = 0 — a row with z ≠ 0 pays its z offset
  in the ranking. If you store z and want floor-plane ranking, either keep
  z = 0 in the column or filter by `ST_WITHIN` and re-rank client-side.
  (This differs from PostGIS, whose `<->` is 2D with separate 3D
  operators.)
- The same operator works wherever an expression does, with the same value
  as `ST_DISTANCE_3D`: in the SELECT list (`SELECT loc <-> POINT3D(0, 0, 0)
  AS d`), in `WHERE` (`WHERE loc <-> POINT3D(0, 0, 0) < 1`), and as a
  descending sort key (`ORDER BY loc <-> POINT3D(0, 0, 0) DESC`). Between
  two geometry columns it is the distance between the two points.

## Performance

Points picked uniformly at random in a 1000 × 1000 × 1000 cube, inserted in
`batch_insert_map` calls of 10,000 rows; 200 queries at random positions.
Release build on an Apple M4; latencies are p50 / p95.

| Table | Load | `CREATE SPATIAL INDEX` | Index on disk | `ST_KNN_3D`, k = 10 | `ST_WITHIN_3D`, box of 100³ | `ST_RADIUS_3D`, r = 100 |
|---|---|---|---|---|---|---|
| 50,000 points | 0.06 s | 0.10 s | 5 MB | 0.10 ms / 0.11 ms | 0.01 ms / 0.13 ms | 0.01 ms / 0.18 ms |
| 500,000 points | 0.62 s | 1.3 s | 49 MB | 1.0 ms / 1.1 ms | 0.06 ms / 13 ms | 0.07 ms / 18 ms |

The box matches about 57 rows at 50,000 points and about 490 at 500,000. At
500,000 points the latencies spread: of 40 box queries, 25 took under 0.2 ms,
11 took 1–3 ms and 4 took 8–80 ms; of 40 radius queries, 30 took under 0.6 ms
and 10 took 3–17 ms.

Before 0.18.7 a merge paid, for every spatial cell, a lookup that grew with
the segment's row count. On the table of 500,000 points the `CHECKPOINT`
after the load took 4.0 s; it takes 0.2 s now.

## Maintenance

- To build the index from scratch again, `DROP INDEX` it and create it again: dropping
  removes the index's files and the new index starts empty. There is no `VACUUM SPATIAL
  INDEX` statement; any statement that starts with `VACUUM` runs the whole-database
  `VACUUM`, which rewrites tables
- There is no statistics call for spatial indexes
- Cross-region data can be split into multiple indexes (partitioned by country/city)

## Common Issues

| Issue | Solution |
|-------|----------|
| `CREATE SPATIAL INDEX` fails with "requires SPATIAL column" | The column is a `VECTOR(n)`; declare it as `GEOMETRY` |
| Rows are missing after the process was killed | The index can be behind the table after a crash; reopening the database rebuilds it from the table, and `close()` writes it out |
| A point is not found | Only `POINT3D` values are indexed; a `POINT(x, y)` literal is lifted to `z = 0`, a `Geometry::Point` value written through the Rust API is not |
| Slow inserts | Create the index after a bulk load, not before (`DROP INDEX` and create it again to start over) |

---

- Previous: [09 Text Index](./09-text-index.md)
- Next: [11 Timestamp Index](./11-timestamp-index.md)
