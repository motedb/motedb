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
`LIMIT … OFFSET`, `AND` / `OR` / `NOT`, aggregates and `GROUP BY` apply on top
of the k rows. Inside a transaction the predicate sees the transaction's own
writes (see docs/05).

## Distance Semantics

- `ST_WITHIN(pt, x0, y0, x1, y1)` is **2D** (x/y only). Use the `_3D`
  suffixed variants (`ST_WITHIN_3D`, `ST_DISTANCE_3D`) when z participates.
- `ORDER BY loc <-> ST_POINT(x, y)` computes the **full 3D distance**, and
  `ST_POINT(x, y)` is lifted to z = 0 — a row with z ≠ 0 pays its z offset
  in the ranking. If you store z and want floor-plane ranking, either keep
  z = 0 in the column or filter by `ST_WITHIN` and re-rank client-side.
  (This differs from PostGIS, whose `<->` is 2D with separate 3D
  operators.)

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
