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

`VECTOR_SEARCH(emb, ?, k)` is the same predicate as `KNN_SEARCH(emb, ?, k)`,
and `KNN_DISTANCE(emb, vec)` is the same expression as `emb <-> vec`. In all
of them the column may carry the table name or the alias it was given in
`FROM` (`t.emb`).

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
  those clauses apply on top of it: `ORDER BY` sorts the k rows, `LIMIT n
  OFFSET m` skips the first m of them and keeps the next n (nearest first,
  the order they have without `OFFSET`), `AND` / `OR` / `NOT` combine with
  other conditions, and aggregates, `GROUP BY` and window functions consume
  them.
- Inside a transaction the k nearest rows are computed over committed rows
  plus the transaction's own writes (see docs/05); the graph is not used.
- In a `JOIN` the predicate is about the side whose column it names:
  `… FROM v JOIN g … WHERE KNN_SEARCH(v.emb, ?, k)` keeps the rows of `v`
  among the k nearest and each matching row of `g`. A side padded with
  `NULL` by an outer join is never among them.
- In the SELECT list it is a per-row flag — is this row among the k nearest
  — on a single table as well as in a `JOIN`:
  `SELECT id, KNN_SEARCH(emb, ?, 3) AS in_top3 FROM v ORDER BY id`. It is
  not supported inside an aggregate or as an `ORDER BY` key (the statement
  fails); aggregate over a derived table instead (`SELECT in_top3, COUNT(*)
  FROM (SELECT KNN_SEARCH(emb, ?, 3) AS in_top3 FROM v) x GROUP BY
  in_top3`).

### After a crash

`close()` — or dropping the last handle — writes the vector graph to disk;
multi-row INSERT batches write it too, as does the batch a checkpoint runs
when it flushes a table's write buffer. A process that dies without closing
(kill -9, power loss) can leave the graph on disk behind the table: rows
written after its last write are missing from it, and a row whose vector was
updated is still at its old place.

On the next open MoteDB rebuilds the vector indexes from the table when the
previous shutdown was not clean or a table replayed WAL records. `open()`
returns when the rebuild is finished, so it takes about one build in that
case; a clean reopen rebuilds nothing. If a rebuild fails, the index is left
out for that session — queries run as exact scans — and the next open tries
again. A handle that is dropped without `close()` flushes the graph first.

### Every row stays reachable

A query starts at the graph's entry point and follows edges. A row that no
path of edges leads to is in the index but is never returned by an indexed
query — `ORDER BY emb <-> ?` with the graph and `WHERE KNN_SEARCH(…)` both
miss it, and a query with that row's own vector returns a neighbour.

Up to 0.18.6 four things could leave rows in that state:

- **Parallel builds** (`CREATE VECTOR INDEX`, every multi-row INSERT, the
  batch a checkpoint runs, the rebuild after a crash). Each node is given an
  inbound edge when it is inserted, but the "this edge can be dropped" test
  (in-degree > 1) and the in-degree count are not updated atomically: two
  threads each see two inbound edges and each drop one. Measured on 0.18.6
  with a build that has to evict an edge for almost every node
  (`WITH (max_degree = 8)`, two or more threads): nearly every build, with up
  to 72% of the rows unreachable in one 2600-row build. With the default
  knobs it depends on the data: up to 6 of 200 small builds. On i.i.d.
  uniform vectors the build step alone leaves 3.3–3.4% of the rows
  unreachable at 20K × 16-dim and 100K × 8-dim (measured in 0.18.7 right
  before the connectivity walk; the build step is the same as in 0.18.6).
- **Single-row INSERT and UPDATE** of the vector. Linking a new node into a
  neighbour's full edge list evicts an entry; an UPDATE replaces the whole
  out-edge list. The evicted entry could be another node's only path from
  the entry point.
- **DELETE**. Only the deleted row's references in its neighbours' lists
  were removed. Deleting half of a 2500-row table in id order left 1249 of
  the remaining 1250 rows unreachable (the deleted row was the entry point,
  and its successor pointed at deleted rows); in random order, 28–43.
- **The entry point was not persisted.** A clean reopen started from the
  first row instead of the node the graph was built around, and the
  reachability of the graph is relative to that entry point.

Since 0.18.7:

- After every parallel build (`CREATE VECTOR INDEX`, each multi-row batch,
  the rebuild after a crash) and again before the graph is written by
  `flush()`, `checkpoint()` or `close()`, the index walks the graph once
  from the entry point and links each row it cannot reach to a node that a
  search for that row's own vector passes through, so a later query finds
  it. Before the walk, edge lists wider than `max_degree` (left behind by
  the single-row paths below) are pruned back, because that prune is itself
  allowed to strand rows. The walk is a fixed point: after one pass,
  repeating it changes nothing. A graph that is written to disk is
  connected, and a clean reopen starts from the same entry point
  (`medoid.bin` in the index directory).
- A single-row INSERT, UPDATE or DELETE records every edge it removes from
  other nodes' lists. After the change it searches once more from the entry
  point with the row's vector (for the old out-edges of an UPDATE, with the
  row's previous vector), and every node it removed an edge to has to be
  either visited by that search or pointed to by a visited node. The others
  get their edge back (INSERT, UPDATE) or are linked to the nearest visited
  node (UPDATE, DELETE). In-degree is not used as the proof: an entry that
  still has an inbound edge can be unreachable when that edge comes from a
  node that was only reachable through the edge just removed. When the
  deleted row is the entry point, the new entry point is its nearest
  out-neighbour and it points at the other out-neighbours.
- A checkpoint that changes nothing does not walk the graph.

Cost (release build, Apple M4, i.i.d. uniform vectors, default knobs; the
0.18.6 column was measured back to back with the other one):

| | 0.18.6 | 0.18.7 |
|---|---|---|
| `CREATE VECTOR INDEX`, 20K × 16-dim / 100K × 32-dim / 100K × 8-dim | 15.1 s / 66.7 s / 76.6 s | 14.6 s / 63.7 s / 71.3 s |
| the walk when nothing is stranded, 20K / 100K rows | — | 4–10 ms / 20–40 ms |
| each stranded row linked back | — | 0.13–0.2 ms |
| single-row DELETE / UPDATE / INSERT, 20K × 16-dim | 3.6 / 7.1 / 5.8 ms | 5.2 / 7.6 / 6.0 ms |
| 2-row multi-row INSERT into a 100K × 32-dim index | 4.0 s | 0.8 s |

The last row is a separate fix: the sidecar scan at flush time reads
`graph.bin` and `vectors_sq8.bin` through a buffer instead of issuing three
system calls per record.

Reachability is not recall. A row can be reachable and still be off the path
a search for that row's own vector takes:

| rows not returned first by `ORDER BY emb <-> <own vector> LIMIT 1` (sample of 5000) | 0.18.6 | 0.18.7 |
|---|---|---|
| 20K × 16-dim, i.i.d. uniform | 9.8% | 4.7% |
| 100K × 8-dim, i.i.d. uniform | 6.3% | 1.6% |
| 100K × 32-dim, i.i.d. uniform | 0 | 0 |

What remains is an approximate-search property of the graph and the knobs,
not a connectivity defect; see the table below for recall against exact
search. Restoring evicted entries during the parallel build lowers it
further on low-dimensional uniform data (20K × 16-dim: 4.7% → 1.3%) but
costs 18–83% more build time depending on the shape, so it is not enabled.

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

The knobs are stored with the index (`indexes/vector_<name>/mote.opts`) and
restored when the database is reopened or the index is rebuilt after a crash;
before 0.18.7 an index came back with the default configuration after a
reopen. Indexes created by earlier versions have no stored knobs and load with
the defaults — recreate one to make its knobs stick.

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
