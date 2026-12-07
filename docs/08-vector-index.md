# Vector Index


## Dimension Validation

A KNN query point whose dimension differs from the column's declared
dimension returns a clear error
(`Vector dimension mismatch: query has N dims, column 'emb' declares M`).

An approximate nearest neighbor index based on a FreshDiskANN + LSM hybrid architecture, suitable for RAG, recommendation systems, semantic search, and similar scenarios.

## Core Capabilities

- Supports L2, inner product, and cosine distance (using `<->`, `<#>`, `<=>` respectively in SQL)
- Online/offline hybrid construction: build once after batch import, or update incrementally in real time
- Built-in caching and partitioning strategies; achieves 95%+ recall for 128-dimensional vectors on a single machine

## Creating an Index

```sql
CREATE TABLE documents (
    id INT,
    title TEXT,
    embedding VECTOR(128)
);

CREATE VECTOR INDEX docs_embedding ON documents(embedding);
```

Or via the API:

```rust
use motedb::Database;

let db = Database::open("docs.mote")?;
db.create_vector_index("docs_embedding", 128)?;
```

## Data Import

```rust
use motedb::{Database, types::{SqlRow, Value}};
use std::collections::HashMap;

let mut rows = Vec::new();
for i in 0..1000 {
    let mut row = HashMap::new();
    row.insert("id".into(), Value::Integer(i));
    row.insert("title".into(), Value::Text(format!("Doc {}", i)));
    row.insert("embedding".into(), Value::Vector(vec![0.1; 128]));
    rows.push(row);
}

db.batch_insert_with_vectors_map("documents", rows, &["embedding"])?;
```

## Query Examples

```rust
// L2 distance
db.query(r#"
    SELECT id, title
    FROM documents
    ORDER BY embedding <-> [0.12, 0.03, ...]
    LIMIT 10
"#)?;

// Inner product ordering
db.query(r#"
    SELECT id, title
    FROM documents
    ORDER BY embedding <#> [0.12, 0.03, ...]
    LIMIT 10
"#)?;
```

You can also call the API directly:

```rust
let candidates = db.vector_search("docs_embedding", &query_vec, 10)?;
```

## Performance and Resources

| Dataset | Recall@10 | P95 Latency | Memory | Build Time |
|---------|-----------|-------------|--------|------------|
| 100k x 128-dim | 95.2% | 4.7 ms | 210 MB | 38 s |
| 1M x 768-dim | 93.8% | 8.9 ms | 1.7 GB | 11 min |

> Parameters: R=32, L=50, PQ disabled, Apple M3 Pro (Release)

## Query Routing and Recall Trade-offs

Two SQL spellings reach the vector index:

| Spelling | Path | Guard rails |
|---|---|---|
| `ORDER BY emb <-> ?` | graph candidates, then an exact re-rank of them | row floor and freshness fallback (below) |
| `WHERE KNN_SEARCH(emb, ?, k)` | a single index lookup, no re-rank; an exact scan when the table has no usable index | none on the graph — it always reads the graph when there is one |

Routing rules for `ORDER BY emb <-> ?`:

- **Below `MOTE_VEC_INDEX_MIN_ROWS` (default 20,000 live rows) it runs an
  exact scan**, not the graph.
- With an index and at least that many rows, the graph serves the query
  until more than `MOTE_VEC_REBUILD_RATIO` (default 0.05) of the live rows
  are newer than the last graph build. Past that, the query falls back to
  an exact scan and a background rebuild starts.
- Rows inserted after the build stay visible to both spellings (checked
  with a probe insert). The source comments also record recall dropping
  while such un-indexed rows accumulate (p50 0.9, min 0.7 inside that
  window) — not re-measured here. `ORDER BY … <->` leaves the window by
  falling back to the exact scan; `KNN_SEARCH` does not.
- The query vector may be written quoted (`'[1.0, 2.0]'`) or bare
  (`[1.0, 2.0]`) in either spelling. A wrong-dimension vector raises
  `Invalid argument: Vector dimension mismatch`.

Rules for `WHERE KNN_SEARCH(emb, ?, k)`:

- Without a usable index (none created, or the graph is not built yet) it
  runs an exact scan, nearest first — the same row order as the index path.
- Combined with other clauses it is a filter over the k nearest rows, and
  those clauses apply on top of it: `ORDER BY` sorts the k rows, `LIMIT …
  OFFSET …` pages them, `AND` / `OR` / `NOT` combine with other conditions,
  and aggregates, `GROUP BY` and window functions consume them.
- Inside a transaction the k nearest rows are computed over committed rows
  plus the transaction's own writes (see docs/05); the graph is not used.

### Measured recall@10

| Corpus | `ORDER BY emb <-> ?` | `KNN_SEARCH` |
|---|---|---|
| 740 real text chunks, bge-small-zh-v1.5 (512-dim), 44 new zh/en queries | 99.8% | 98.1% |
| 25k x 64-dim synthetic, i.i.d. uniform | 99.0% | 98.4% |
| 25k x 64-dim, 50 clusters, coordinates within +/-0.4 of the centroid | 99.8% | 98.6% |
| 25k x 64-dim, 50 clusters, coordinates within +/-0.1 of the centroid | 62.2% | 60.4% |
| same corpus, index built `WITH (search_list = 1000, max_degree = 128)` | 100% | 95.2% |

How to read this table:

- The 740-row corpus is **below the default routing floor**. It was measured
  with `MOTE_VEC_INDEX_MIN_ROWS=100` so that the graph is exercised; with
  default settings it is served by the exact scan and recall is 100%.
  Ground truth is an exact scan of the same L2-normalized vectors.
- In the synthetic rows each query vector is one of the stored vectors.
- Latency (p50, warm, in-process, one Apple-silicon laptop): 740 rows —
  0.6 ms vs 0.25 ms; 25k rows — 0.6-0.8 ms vs 0.1-0.4 ms.
- The +/-0.1 row is a stress construction, far denser than ordinary text
  embeddings. Real embeddings have only been measured at the 740-row
  scale, so the 25k rows say how the index behaves on those shapes, not
  what your model's output will do.

If recall on your own data is lower than you need, rebuild the index with
a larger `search_list` / `max_degree` before concluding that it lost data.

## Tuning Recommendations

- **Prioritize recall**: increase `R` or `alpha`, or enable multi-batch reranking
- **Prioritize throughput**: decrease `L`, use PQ compression, enable intra-batch SIMD
- **Persistence**: `db.flush()?` flushes vector index metadata and graph structure to disk

## Monitoring and Maintenance

```rust
use motedb::database::indexes::VectorIndexStats;

let stats: VectorIndexStats = db.vector_index_stats("docs_embedding")?;
println!("vectors={} avg_neighbors={:.1}", stats.total_vectors, stats.avg_neighbors);
```

- Periodically run `VACUUM INDEX docs_embedding` (or call via `db.execute`) to reclaim orphaned nodes
- Use `transaction_stats()` to monitor lock contention during writes

## Common Issues

| Issue | Solution |
|-------|----------|
| Decreased query recall | Verify that the index dimensions match the data; increase `R/L` appropriately |
| Long build time | Use `batch_insert_with_vectors_map()` to batch writes; disable PQ |
| Memory limit exceeded | Enable PQ or increase `bloom_filter_bits` to reduce redundant caching |

---

- Previous: [07 Column Index](./07-column-index.md)
- Next: [09 Text Index](./09-text-index.md)


## Build/query tuning knobs (v0.15.3+)

```sql
CREATE VECTOR INDEX vi ON t(emb) WITH (
  metric = 'l2',             -- or 'cosine'
  max_degree = 32,           -- R: neighbors per node (default 64, range 8..=256)
  build_search_list = 40,    -- construction beam (default: adaptive 300/120/60
                             --   by graph size; lower = faster build)
  search_list = 300          -- query-time L (default 300)
);
```

Validated on 100K×384 synthetic corpora (clustered + uniform, self- and
noised-queries, recall@10 = 1.0000 in all cells):

| shape | config | build | vs default |
|---|---|---|---|
| clustered | default (R64/adaptive) | 80.5s | 1× |
| clustered | R=32, bef=40 | 33.7s | **2.4×** |
| uniform | default | 277.3s | 1× |
| uniform | R=32, bef=40 | 163.3s | **1.7×** |
| uniform | R=16, bef=40 | 104.9s | **2.6×** |

Build time floors around ~33s at 100K (vector write + pin + graph flush);
below R=32 the knob savings shrink. For production embeddings, validate
recall on YOUR data before pushing aggressive knobs — synthetic corpora
flatter graph quality.

**Default ladder recalibration (2026-10-24)**: the size-adaptive
construction beam moved from 300/150/80 to **300/120/60** — dual-distribution
calibrated (clustered prof_ann + uniform-random, 50K×128 both, recall@10
1.0000; clustered build 14.5→11.8s, uniform 32.9→28.8s). At industry scale
(220K×384, the benchmark_report_2026-10-21 shape) the new default builds in
**98.7s vs 171.4s (-42%)** with recall@10 0.9990 and query p50 0.52ms;
strict 1.0000 recall remains reachable via `WITH (search_list = 300+)` or the
aggressive R=32/bef=40 row above. The first-1K segment stays at 300 (A1/A5
tight-cluster recall gate).

**Query forms**: `emb <-> [1,2,3]` (vector literal), `emb <-> '[1, 2, 3]'`
(quoted bracketed string), and `emb <-> ?` (parameter) are all accepted.
