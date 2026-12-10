# Spatial Index

A hybrid R-Tree (`SpatialHybridIndex`) providing millisecond-level range queries for two-dimensional coordinates, suitable for LBS, robot localization, IoT trajectory tracking, and similar scenarios.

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
use motedb::types::{Value, SqlRow};
use std::collections::HashMap;

let mut rows = Vec::new();
for i in 0..5000 {
    let mut row = HashMap::new();
    row.insert("id".into(), Value::Integer(i));
    row.insert("name".into(), Value::Text(format!("POI {}", i)));
    row.insert("coords".into(), Value::Vector(vec![116.0 + i as f32 * 0.01, 39.0]));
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

### Rust API

```rust
use motedb::types::BoundingBox;

let bbox = BoundingBox::new(116.0, 39.0, 117.0, 40.0);
let ids = db.spatial_search("locations_coords", &bbox)?;
```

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

| Dataset | P95 Query Latency | Memory | Build Time |
|---------|-------------------|--------|------------|
| 50k points | 3.4 ms | 18 MB | 85 ms |
| 500k points | 6.8 ms | 146 MB | 1.1 s |

## Maintenance

- Periodically run `VACUUM SPATIAL INDEX locations_coords` to reclaim fragmented space
- Use `db.spatial_index_stats()` to observe tree height, node count, and cache hit rate
- Cross-region data can be split into multiple indexes (partitioned by country/city)

## Common Issues

| Issue | Solution |
|-------|----------|
| Incomplete query results | Check that `BoundingBox` covers the full area; verify coordinate ordering |
| Insufficient precision | Change the `coords` type to `Value::Spatial(Geometry::Point)` to retain double precision |
| Slow write speed | Create the index after batch insertion; increase `memtable_size_mb` appropriately |

---

- Previous: [09 Text Index](./09-text-index.md)
- Next: [11 Timestamp Index](./11-timestamp-index.md)
