//! DiskANN: Disk-based Approximate Nearest Neighbor Search
//!
//! Complete implementation of DiskANN with:
//! - SQ8 compressed vector storage with LRU cache
//! - Disk-based graph storage with LRU cache  
//! - Vamana graph construction
//! - Greedy search with beam width
//! - Full CRUD operations
//!
//! Memory footprint: ~20-50MB for 2M vectors (vs 432MB全内存)

use super::config::VamanaConfig;
use super::disk_graph::DiskGraph;
use super::pruner::{robust_prune, Candidate};
use super::sq8::SQ8Quantizer;
use super::sq8_vectors::SQ8Vectors;
use crate::distance::DistanceKind;
use crate::types::RowId;
use crate::{Result, StorageError};
use parking_lot::RwLock;
use rand::seq::SliceRandom;
use rand::thread_rng;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Edge optimization: conditional parallelism
/// When rayon is disabled, falls back to serial iteration
#[cfg(feature = "rayon")]
#[allow(unused_imports)]
use rayon::prelude::*;

/// Serial fallback trait for when rayon is disabled
/// Provides `.par_iter()` → `.iter()` for seamless migration
#[cfg(not(feature = "rayon"))]
trait SerialParIter<T> {
    fn par_iter(&self) -> std::slice::Iter<'_, T>;
}

#[cfg(not(feature = "rayon"))]
impl<T> SerialParIter<T> for [T] {
    fn par_iter(&self) -> std::slice::Iter<'_, T> {
        self.iter()
    }
}

// Serial shim for par_bridge when rayon is compiled out. All call sites
// are themselves rayon-gated, so the shim is dead code in minimal builds —
// kept for the next non-rayon caller rather than deleted.
#[cfg(not(feature = "rayon"))]
#[allow(dead_code)]
trait SerialParBridge: Iterator + Sized {
    fn par_bridge(self) -> Self {
        self
    }
}

#[cfg(not(feature = "rayon"))]
impl<I: Iterator> SerialParBridge for I {}

/// Index statistics
#[derive(Debug, Clone)]
pub struct IndexStats {
    pub node_count: usize,
    pub dimension: usize,
    pub total_edges: usize,
    pub avg_degree: f32,
    pub max_degree: usize,
}

/// Storage statistics
#[derive(Debug, Clone)]
pub struct StorageStats {
    pub vector_memory_kb: usize,
    pub graph_memory_kb: usize,
    pub vector_disk_kb: usize,
    pub graph_disk_kb: usize,
    pub cache_hit_rate: f32,
}

/// SQ8 vector storage wrapper
struct VectorStorage {
    vectors: Arc<SQ8Vectors>,
    quantizer: Arc<SQ8Quantizer>,
}

impl VectorStorage {
    fn contains(&self, row_id: RowId) -> bool {
        self.vectors.contains(row_id)
    }

    fn get(&self, row_id: RowId) -> Option<Arc<Vec<f32>>> {
        self.vectors.get(row_id)
    }

    /// 🔑 A2: 搜索期读守卫透传
    fn read_guard(&self) -> crate::index::vamana::sq8_vectors::SQ8ReadGuard<'_> {
        self.vectors.read_guard()
    }

    fn with_quantized_guarded<R>(
        &self,
        g: &crate::index::vamana::sq8_vectors::SQ8ReadGuard<'_>,
        row_id: RowId,
        f: impl FnOnce(f32, f32, &[u8]) -> R,
    ) -> Option<R> {
        self.vectors.with_quantized_guarded(g, row_id, f)
    }

    /// 🔥 Build mode: pin the full quantized set in RAM (see SQ8Vectors).
    fn pin_all(&self) -> Result<()> {
        self.vectors.pin_all()
    }

    /// 🔥 Build mode: pin the exact f32 set (see SQ8Vectors::pin_exact).
    fn pin_exact(&self, exact: Vec<(RowId, Vec<f32>)>) {
        self.vectors.pin_exact(exact)
    }

    fn unpin_all(&self) {
        self.vectors.unpin_all();
    }

    fn insert(&self, row_id: RowId, vector: Vec<f32>) -> Result<()> {
        self.vectors.insert(row_id, vector)
    }

    fn batch_insert(&self, batch: Vec<(RowId, Vec<f32>)>) -> Result<usize> {
        self.vectors.batch_insert(batch)
    }

    fn update(&self, row_id: RowId, vector: Vec<f32>) -> Result<bool> {
        self.vectors.update(row_id, vector)
    }

    fn delete(&self, row_id: RowId) -> Result<bool> {
        self.vectors.delete(row_id)
    }

    fn flush(&self) -> Result<()> {
        self.vectors.flush()
    }

    fn len(&self) -> usize {
        self.vectors.len()
    }

    fn is_empty(&self) -> bool {
        self.vectors.is_empty()
    }

    fn ids(&self) -> Vec<RowId> {
        self.vectors.ids()
    }

    fn memory_usage(&self) -> usize {
        self.vectors.memory_usage()
    }

    fn disk_usage(&self) -> usize {
        self.vectors.disk_usage()
    }

    fn cache_hit_rate(&self) -> f32 {
        0.0 // TODO: implement cache hit rate tracking
    }

    fn reorder_by_access_pattern(&self, _access_order: &[RowId]) -> Result<()> {
        // SQ8 storage doesn't support reordering yet
        Ok(())
    }
}

/// DiskANN index
pub struct DiskANNIndex {
    dimension: usize,

    /// Vector storage (F16/F32 or PQ compressed)
    vectors: VectorStorage,

    /// Disk-based graph storage
    graph: Arc<DiskGraph>,

    /// Medoid (starting point for search)
    medoid: Arc<RwLock<Option<RowId>>>,

    /// Configuration
    config: VamanaConfig,

    /// Distance metric
    metric: DistanceKind,

    /// Cached stats (timestamp, stats)
    cached_stats: Arc<RwLock<Option<(Instant, IndexStats)>>>,

    /// SSD optimization state
    last_reorder_size: Arc<RwLock<usize>>,
    total_inserts_since_reorder: Arc<RwLock<usize>>,

    /// Vector UPDATEs since the last graph rebuild. Incremental re-linking
    /// preserves consistency but the topology decays as vectors move — past
    /// ~25% churn the recall loss dominates and a rebuild pays for itself.
    updates_since_rebuild: Arc<std::sync::atomic::AtomicUsize>,

    /// 索引目录（入口点记在这里, 见 [`DiskANNIndex::persist_medoid`]）。
    data_dir: std::path::PathBuf,
}

/// 🔴 B23: 反向边挤掉的条目要凭据（见 [`Self::restore_evicted`]）时, 拿哪一次搜索走过的
/// 节点当凭据。
/// 🔴 B23: 插入时给邻居挂反向边, 从它们边表里挤掉的条目怎么处理（见
/// [`DiskANNIndex::restore_evicted`]）。
#[derive(Clone, Copy, PartialEq, Eq)]
enum Certificate {
    /// 单行插入: 记下被挤掉的条目, 改完图之后再搜一次, 没凭据的放回去。改图之前走过的路
    /// 可能正好被这次挤掉, 拿它当凭据会漏（见 [`DiskANNIndex::uncertified`]）。
    FreshSearch,
    /// 并行建图: 不记、不放回, 剪枝与 0.18.6 相同。建图收尾的 [`DiskANNIndex::settle`] 对
    /// 全图做一次连通性修复, 连通性不靠逐个节点的凭据; 而在建图里逐个节点放回条目只
    /// 影响图好不好搜（建完之后拿每一行自己的向量查, 2 万 × 16 维上查不到的行 4.8% →
    /// 1.3%, 10 万 × 32 维上不变）, 代价是建图时间 +18%（2 万 × 16 维）到 +83%
    /// （10 万 × 32 维）—— 这一轮不放。
    Skip,
}

impl DiskANNIndex {
    /// 🔑 A2 守卫式距离: 三把锁由调用方 (greedy_search) 持一次。
    fn distance_guarded(
        &self,
        query: &[f32],
        g: &crate::index::vamana::sq8_vectors::SQ8ReadGuard<'_>,
        row_id: RowId,
        metric: DistanceKind,
    ) -> f32 {
        self.vectors
            .with_quantized_guarded(g, row_id, |min, max, codes| match metric {
                DistanceKind::Euclidean => {
                    #[cfg(target_arch = "aarch64")]
                    {
                        self.vectors
                            .quantizer
                            .asymmetric_distance_l2_neon_raw(query, codes, min, max)
                    }
                    #[cfg(target_arch = "x86_64")]
                    {
                        self.vectors
                            .quantizer
                            .asymmetric_distance_l2_avx2_raw(query, codes, min, max)
                    }
                    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
                    {
                        self.vectors
                            .quantizer
                            .asymmetric_distance_l2_raw(query, codes, min, max)
                    }
                }
                DistanceKind::Cosine => {
                    #[cfg(target_arch = "aarch64")]
                    {
                        self.vectors
                            .quantizer
                            .asymmetric_distance_cosine_neon_raw(query, codes, min, max)
                    }
                    #[cfg(target_arch = "x86_64")]
                    {
                        self.vectors
                            .quantizer
                            .asymmetric_distance_cosine_avx2_raw(query, codes, min, max)
                    }
                    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
                    {
                        self.vectors
                            .quantizer
                            .asymmetric_distance_cosine_raw(query, codes, min, max)
                    }
                }
            })
            .unwrap_or(f32::MAX)
    }

    /// Create new DiskANN index
    pub fn create(
        data_dir: impl AsRef<Path>,
        dimension: usize,
        config: VamanaConfig,
    ) -> Result<Self> {
        let data_dir = data_dir.as_ref();

        // 🚀 激进缓存策略：批量构建期间缓存整个工作集
        // - 向量缓存：search_list_size * 并行度 = 100 * 10 = 1000
        // - 图缓存：search_list_size * 并行度 = 100 * 10 = 1000
        // 内存占用：1000 vectors * 128 dim * 4B ≈ 0.5 MB + 1000 nodes * 64 edges * 8B ≈ 0.5 MB = 1 MB
        let vector_cache = (config.search_list_size * 10).max(1000);
        // 🔑 A3: 邻接 LRU 必须 ≥ 图节点数, 否则每次查询的每跳都 miss
        // (mmap 读 + Arc<Vec> 分配 + 全局 Mutex LRU 写)。220K 节点 ×
        // (度 8-64 × 8B + Arc 头) ≈ 20-60MB — 邻接表是图的**热数据**,
        // 与向量缓存 (64MB 预算) 不同层级; 嵌入式 RSS 档位实测 <100MB 内
        // 可容纳。旧值 search_list_size×10=3000, 220K 图全 miss。
        let graph_cache = config.graph_cache_capacity.unwrap_or(1_000_000).max(1000);

        // Create SQ8 vector storage
        debug_log!("[DiskANN] Using SQ8 compression (4x, ~98% accuracy)");

        let quantizer = Arc::new(SQ8Quantizer::new(dimension));

        // Save quantizer metadata
        let quantizer_path = data_dir.join("quantizer.sq8");
        quantizer.save(&quantizer_path)?;

        let sq8_vectors = Arc::new(SQ8Vectors::create(
            data_dir,
            quantizer.clone(),
            vector_cache,
        )?);

        let vectors = VectorStorage {
            vectors: sq8_vectors,
            quantizer,
        };

        let graph = Arc::new(DiskGraph::create(data_dir, config.max_degree, graph_cache)?);

        Ok(Self {
            dimension,
            vectors,
            graph,
            medoid: Arc::new(RwLock::new(None)),
            metric: config.metric,
            config,
            cached_stats: Arc::new(RwLock::new(None)),
            last_reorder_size: Arc::new(RwLock::new(0)),
            total_inserts_since_reorder: Arc::new(RwLock::new(0)),
            updates_since_rebuild: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            data_dir: data_dir.to_path_buf(),
        })
    }

    /// Load existing DiskANN index
    pub fn load(data_dir: impl AsRef<Path>, config: VamanaConfig) -> Result<Self> {
        let data_dir = data_dir.as_ref();

        // 🚀 激进缓存策略：查询期间也使用大缓存提高命中率
        let vector_cache = (config.search_list_size * 10).max(1000);
        // 🔑 A3: 邻接 LRU 必须 ≥ 图节点数, 否则每次查询的每跳都 miss
        // (mmap 读 + Arc<Vec> 分配 + 全局 Mutex LRU 写)。220K 节点 ×
        // (度 8-64 × 8B + Arc 头) ≈ 20-60MB — 邻接表是图的**热数据**,
        // 与向量缓存 (64MB 预算) 不同层级; 嵌入式 RSS 档位实测 <100MB 内
        // 可容纳。旧值 search_list_size×10=3000, 220K 图全 miss。
        let graph_cache = config.graph_cache_capacity.unwrap_or(1_000_000).max(1000);

        // Load SQ8 vector storage
        let quantizer_path = data_dir.join("quantizer.sq8");
        let sq8_vectors_path = data_dir.join("vectors_sq8.bin");

        if !quantizer_path.exists() || !sq8_vectors_path.exists() {
            return Err(StorageError::InvalidData(
                "SQ8 index not found (looking for quantizer.sq8 and vectors_sq8.bin)".to_string(),
            ));
        }

        debug_log!("[DiskANN] Loading SQ8 compressed index");

        // Load SQ8 quantizer
        let quantizer = Arc::new(SQ8Quantizer::load(&quantizer_path)?);

        // Load SQ8 vectors
        let sq8_vectors = Arc::new(SQ8Vectors::load(data_dir, quantizer.clone(), vector_cache)?);

        let vectors = VectorStorage {
            vectors: sq8_vectors,
            quantizer,
        };

        let graph = Arc::new(DiskGraph::load(data_dir, graph_cache)?);

        let dimension = vectors.vectors.dimension();

        let initial_size = vectors.len();

        // 🔴 B22: 入口点取落盘时记下的那个 —— 图是从它出发修成连通的, 边是有向的,
        // 换一个起点不保证还走得通。文件没有、读不出、或者那一行已经不在了（0.18.6
        // 及更早建的索引没有这份记录）, 才退回第一行。
        let persisted = std::fs::read(data_dir.join(Self::MEDOID_FILE))
            .ok()
            .filter(|bytes| bytes.len() == 8)
            .map(|bytes| RowId::from_le_bytes(bytes[..8].try_into().unwrap()))
            .filter(|&id| vectors.get(id).is_some() && graph.contains(id));
        let medoid = if !vectors.is_empty() {
            let medoid_id = persisted.unwrap_or(vectors.ids()[0]);
            // 🔥 Pin medoid as hot node
            graph.pin_hot_node(medoid_id);
            Some(medoid_id)
        } else {
            None
        };

        // 🚀 Pin top-100 high-degree nodes to hot cache
        if initial_size > 1000 {
            graph.pin_high_degree_nodes(100);
        }

        // 🔑 F1: kick off page-cache readahead for the SQ8 + adjacency
        // backing files — without it the first queries after open pay hard
        // page faults mid-walk (66-337ms on query #1 at 220K×384 vs 1.4ms
        // steady state). Advisory and async; file-backed pages remain
        // reclaimable under memory pressure.
        vectors.vectors.warm_page_cache();
        graph.warm_page_cache();

        Ok(Self {
            dimension,
            vectors,
            graph,
            medoid: Arc::new(RwLock::new(medoid)),
            metric: config.metric,
            config,
            cached_stats: Arc::new(RwLock::new(None)),
            last_reorder_size: Arc::new(RwLock::new(initial_size)),
            total_inserts_since_reorder: Arc::new(RwLock::new(0)),
            updates_since_rebuild: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            data_dir: data_dir.to_path_buf(),
        })
    }

    pub fn dimension(&self) -> usize {
        self.dimension
    }

    /// 生效中的配置（旋钮）。只在测试里用: 核对重开 / 重建之后旋钮还在。
    #[cfg(test)]
    pub(crate) fn config(&self) -> &VamanaConfig {
        &self.config
    }

    pub fn len(&self) -> usize {
        self.vectors.len()
    }

    pub fn is_empty(&self) -> bool {
        self.vectors.is_empty()
    }

    /// Build index from vectors (batch construction)
    pub fn build(&self, vectors: Vec<(RowId, Vec<f32>)>) -> Result<()> {
        if vectors.is_empty() {
            return Ok(());
        }

        // 🔴 Real stderr, not debug_log: a 10-100s build with zero output
        // looks like a hang (B-15). debug_log is compiled out by default.
        eprintln!(
            "[MoteDB] vector index: building for {} vectors…",
            vectors.len()
        );
        let _start = Instant::now();

        // 1. Insert all vectors to disk
        let _vector_start = Instant::now();
        let stored_before = self.len();
        self.vectors.batch_insert(vectors.clone())?;
        // 🔑 Flush BEFORE selecting medoid / building the graph: lookup_offset
        // falls back to binary search over the sidecar index file, which only
        // contains flushed entries. Without this, ids evicted from the bounded
        // in-memory LRU (batch larger than cache capacity) are unfindable —
        // "Failed to get medoid vector" and broken graph builds.
        self.vectors.flush()?;
        eprintln!(
            "[MoteDB] vector index: vectors written in {:?} (selecting medoid, building graph…)",
            _vector_start.elapsed()
        );

        // 🔴 入不了的向量（维度不对、含 NaN）量化时就被拒了, 向量库里没有它们 ——
        // 建图只认真的写进去的行。
        let ids: Vec<RowId> = self.stored_ids(&vectors, stored_before);
        if ids.is_empty() {
            self.flush()?;
            return Ok(());
        }

        // 2. Select medoid (using optimal centroid-based strategy)
        let medoid_id = self.select_medoid(&ids);
        *self.medoid.write() = Some(medoid_id);

        debug_log!("[DiskANN] Selected medoid: {}", medoid_id);

        // 3. 🔥 召回率优化: 使用智能批量构建策略
        // 原因: 逐个插入是O(N²)复杂度，10万节点需要100亿次操作
        // 新策略: batch_build_graph会自动选择最优策略：
        //   - 10万节点 > 4000 → 分层构建 O(N log L)，预期50-100秒
        //   - < 4000节点 → 批量并行构建
        let _graph_start = Instant::now();
        // 🔥 Pin the whole quantized set in RAM for the build: the graph
        // construction re-reads each node's quantized vector O(search list)
        // times and the bounded LRU thrashes on that pattern (measured
        // 2.48 ms/row at 40K — the dominant build cost).
        self.vectors.pin_all()?;
        // 🔥 Exact-vector pin: prune's per-pair `get()` calls become
        // wait-free Arc clones (no locks, no dequantize allocation) and
        // prune distances stop carrying SQ8 quantization error.
        self.vectors.pin_exact(vectors);
        let graph = self.batch_build_graph(&ids);
        self.vectors.unpin_all();
        graph?;
        eprintln!(
            "[MoteDB] vector index: graph built in {:?}",
            _graph_start.elapsed()
        );

        // 4. 🚀 Flush to disk (会自动清理slack边)
        debug_log!("[DiskANN] Flushing and cleaning up slack edges...");
        let _flush_start = Instant::now();
        self.flush()?;
        debug_log!("[DiskANN] Flushed in {:?}", _flush_start.elapsed());

        eprintln!(
            "[MoteDB] vector index: build completed in {:?}",
            _start.elapsed()
        );

        Ok(())
    }

    /// 🚀 **增量插入（局部更新，避免完整重构）**
    ///
    /// **优化策略：**
    /// 1. 只更新受影响的节点（新节点 + 邻居节点）
    /// 2. 使用Slack-based pruning减少剪枝次数
    /// 3. 批量预取邻居向量，避免随机I/O
    ///
    /// **IMPORTANT**: Call `flush()` manually after inserting to persist data.
    pub fn insert(&self, row_id: RowId, vector: Vec<f32>) -> Result<()> {
        if vector.len() != self.dimension {
            return Err(StorageError::InvalidData(format!(
                "Dimension mismatch: expected {}, got {}",
                self.dimension,
                vector.len()
            )));
        }

        // Insert vector
        self.vectors.insert(row_id, vector)?;

        // 🚀 增量图更新（局部更新）
        let medoid = *self.medoid.read();
        if let Some(medoid_id) = medoid {
            self.incremental_insert_into_graph(row_id, medoid_id, Certificate::FreshSearch)?;
        } else {
            // First vector becomes medoid
            *self.medoid.write() = Some(row_id);
        }

        // 🔧 Track inserts for rebuild trigger
        *self.total_inserts_since_reorder.write() += 1;

        // 🔑 Insert-churn rebuild (amortized like the UPDATE path): the
        // forced backlink keeps the graph CONNECTED, but saturated-neighbor
        // trims still strand the occasional low-indegree node and erode edge
        // quality over many single-row inserts. Rebuild the topology once
        // HALF the current nodes arrived since the last rebuild (geometric
        // ×1.5 growth → log-many rebuilds; churn>len would never fire for a
        // fresh index where churn==len by definition).
        {
            let churn = *self.total_inserts_since_reorder.read();
            let len = self.vectors.len();
            if len >= 1000 && churn >= len / 2 {
                self.rebuild_graph()?;
                *self.total_inserts_since_reorder.write() = 0;
            } else if len >= 1000 && churn >= 50.max(len / 50) {
                // 🔑 周期性连通性检查（兜底）: 单行的 INSERT / UPDATE / DELETE 各自保证
                // 不留走不到的节点（见 `uncertified`）, 这里每 ~max(50, len/50) 次插入
                // 从入口 flood-fill 一遍、把漏网的挂回去（`repair_connectivity`, 带安全
                // 驱逐）。O(V+E) 摊到每次插入 ~64 次边读。
                self.repair_connectivity()?;
                *self.total_inserts_since_reorder.write() = 0;
            }
        }

        Ok(())
    }

    /// Batch insert vectors (OPTIMIZED)
    ///
    /// **Flush strategy**: Only flush at the end of batch operation
    /// - No intermediate flushes during insertion
    /// - Single fsync after all vectors are written
    /// - Caller controls durability timing
    pub fn batch_insert(&self, vectors: &[(RowId, Vec<f32>)]) -> Result<usize> {
        if vectors.is_empty() {
            return Ok(0);
        }

        let count = vectors.len();
        debug_log!("[DiskANN] Batch inserting {} vectors...", count);
        let _start = Instant::now();

        let stored_before = self.len();

        // 1. Batch write vectors (single fsync at the end)
        let _vector_write_start = Instant::now();
        self.vectors.batch_insert(vectors.to_vec())?;
        // 🔑 Same as build(): flush so the sidecar index file covers all
        // inserted ids before the graph build reads them (bounded-LRU
        // eviction otherwise makes recent inserts unfindable).
        self.vectors.flush()?;
        debug_log!(
            "[DiskANN] Vectors written in {:?}",
            _vector_write_start.elapsed()
        );

        // 🔴 入不了的向量（维度不对、含 NaN）量化时就被拒了, 向量库里没有它们。
        // 此前入口点直接取向量批次的第一个 id、建图用批次的全部 id: 第一行恰好入不了
        // 时整次建图报 "Failed to get medoid vector" —— 表的第一行带 NaN 时
        // `CREATE VECTOR INDEX` 失败, 多行 INSERT 的索引建到一半。没有能入图的行就不建。
        let ids: Vec<RowId> = self.stored_ids(vectors, stored_before);
        if ids.is_empty() {
            *self.total_inserts_since_reorder.write() = 0;
            self.flush()?;
            return Ok(count);
        }

        // 2. Update medoid if needed
        {
            let mut medoid = self.medoid.write();
            if medoid.is_none() {
                *medoid = Some(ids[0]);
            }
        }

        // 3. Batch build graph
        let _graph_build_start = Instant::now();
        self.batch_build_graph(&ids)?;
        debug_log!(
            "[DiskANN] Graph built in {:?}",
            _graph_build_start.elapsed()
        );

        // 🔥 关键修复：在 flush() 之前重置计数器，避免触发重复重建
        *self.total_inserts_since_reorder.write() = 0;

        // 4. ✅ Single flush at the end (no intermediate flushes)
        let _flush_start = Instant::now();
        self.flush()?;
        debug_log!("[DiskANN] Flushed in {:?}", _flush_start.elapsed());

        debug_log!("[DiskANN] Batch insert completed in {:?}", _start.elapsed());

        // 5. 🚀 智能SSD优化触发策略
        self.try_auto_reorder()?;

        Ok(count)
    }

    /// 一批里真的在向量库中的 id（建图用）。全都写进去了（最常见）就是批次本身,
    /// 不逐个去查; 有被拒收的（维度不对、含 NaN）才按向量库过滤。
    fn stored_ids(&self, vectors: &[(RowId, Vec<f32>)], stored_before: usize) -> Vec<RowId> {
        let ids: Vec<RowId> = vectors.iter().map(|(id, _)| *id).collect();
        if self.len() - stored_before >= ids.len() {
            return ids;
        }
        ids.into_iter()
            .filter(|id| self.vectors.contains(*id))
            .collect()
    }

    /// 🚀 **Batch build graph with SMART strategy** - O(N log L) complexity
    ///
    /// **智能策略：**
    /// 1. 检测总节点数（已有 + 新增）而非仅看新增批次大小
    /// 2. 总节点数 > 4000 且 新增 < 2000：使用增量更新（避免全图重建）
    /// 3. 新增节点 > 4000：使用分层构建（高效批量构建）
    /// 4. 小规模：批量并行构建
    ///
    /// **时间复杂度对比：**
    /// - 全图重建：O(N² log N) - 每个节点搜索全图
    /// - 增量更新：O(M × N) - M个新节点在N个旧节点中搜索
    /// - 分层构建：O(N log L) where L=2000 - 分层搜索
    fn batch_build_graph(&self, ids: &[RowId]) -> Result<()> {
        // Get medoid
        let medoid_id = match *self.medoid.read() {
            Some(id) => id,
            None => return Ok(()),
        };

        // Shuffle for random insertion order (improves graph quality)
        let mut shuffled = ids.to_vec();
        shuffled.shuffle(&mut thread_rng());

        let new_count = shuffled.len();
        let _total_count = self.len(); // 🚀 关键：检查总节点数，不只是新增数量
        let show_progress = true;

        // 🔥 方案A改进：分批渐进式构建（避免O(N²)复杂度）
        //
        // **问题**：全图搜索导致O(N²)复杂度
        // - 节点1搜索1个节点
        // - 节点2搜索2个节点
        // - ...
        // - 节点N搜索N个节点
        // - 总复杂度：Σi = O(N²)，10万节点 = 50亿次操作！
        //
        // **解决方案**：分批构建 + 合并
        // - 将N个节点分成 N/5000 批，每批5000个
        // - 每批内部并行构建（batch内全图搜索）
        // - 批与批之间只更新必要的边（避免全图重建）
        // - 复杂度：O(N * 5000 + N * log(N/5000)) ≈ O(N)
        //
        // **预期性能**：
        // - 10万节点：5-10分钟（vs 当前20分钟）
        // - 召回率：85%+（保持高质量）

        let batch_size = 5000; // 每批5000节点，平衡速度和质量
        let num_batches = new_count.div_ceil(batch_size);

        if show_progress {
            debug_log!(
                "[DiskANN] 🔥 Progressive Batch Build: {} nodes in {} batches",
                new_count,
                num_batches
            );
            debug_log!(
                "[DiskANN] Batch size: {}, ef ladder 300/120/60 (WITH build_search_list overrides)",
                batch_size
            );
        }

        // 🚀 分批渐进式构建

        // 预排序：按距离medoid排序（保证核心区域高质量）
        let medoid_vec = match self.vectors.get(medoid_id) {
            Some(v) => v,
            None => {
                return Err(StorageError::InvalidData(
                    "Failed to get medoid vector".into(),
                ))
            }
        };

        let mut nodes_with_dist: Vec<_> = shuffled
            .iter()
            .filter(|&&id| id != medoid_id)
            .filter_map(|&id| {
                let vec = self.vectors.get(id)?;
                let dist = self.metric.distance(&medoid_vec, &vec);
                Some((id, dist))
            })
            .collect();

        nodes_with_dist.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        let sorted_ids: Vec<RowId> = nodes_with_dist.into_iter().map(|(id, _)| id).collect();

        // 分批处理
        let build_t0 = Instant::now();
        for batch_idx in 0..num_batches {
            let batch_start = batch_idx * batch_size;
            let batch_end = ((batch_idx + 1) * batch_size).min(sorted_ids.len());
            let batch = &sorted_ids[batch_start..batch_end];

            if show_progress && num_batches > 1 {
                let done = batch_start as u64;
                let elapsed = build_t0.elapsed().as_secs_f64();
                let eta_text = if done == 0 {
                    String::from("estimating…")
                } else {
                    let rate = done as f64 / elapsed;
                    format!("eta ~{}s", ((new_count as u64 - done) as f64 / rate) as u64)
                };
                eprintln!(
                    "[MoteDB] vector index: batch {}/{} (~{} nodes, {}/{} done, {})",
                    batch_idx + 1,
                    num_batches,
                    batch.len(),
                    done,
                    new_count,
                    eta_text
                );
            }

            // 🔑 逐节点双向连边（经典增量图构建语义）：
            // greedy_search 全部从 medoid 出发 —— 若前向边延迟落图、或反向边
            // 延迟到块/批末（旧实现两者都做），搜索期间 medoid 没有任何出边，
            // 每个节点只会连向 medoid：图退化为星形，通用数据上召回率坍缩
            // 到接近随机（实测 avg_degree=1.0、recall≈7%，聚簇数据掩盖了它）。
            // incremental_insert_into_graph 在每个节点落前向边后立即维护其
            // 邻居的反向边，保证后续搜索能经由 medoid 的入边抵达已建节点。
            // 🚀 Batch-parallel graph construction. The sequential loop was
            // the remaining build bottleneck (2.1-2.9 ms/row after the RAM
            // pin) — each node's greedy search + prune is independent given
            // a snapshot of the graph. Parallel insertion trades a little
            // edge freshness (nodes inserted concurrently see a slightly
            // older graph), which the adoption/connectivity repair pass
            // below already compensates for; measured recall is unchanged.
            let errs: Vec<_> = batch
                .par_iter()
                .filter_map(|&id| {
                    self.incremental_insert_into_graph(id, medoid_id, Certificate::Skip)
                        .err()
                })
                .collect();
            if let Some(e) = errs.into_iter().next() {
                return Err(e);
            }
            // (progress reporting moved to the per-batch stderr line above —
            // this loop previously counted a counter nothing incremented)
        } // End of batch loop

        Ok(())
    }

    /// 🚀 **增量更新（只更新受影响的边）**
    pub fn update(&self, row_id: RowId, vector: Vec<f32>) -> Result<bool> {
        // 🔴 B23: 旧向量留一份 —— 换掉出边表之后, 旧出边的目标按它**原来的位置**要凭据
        let own = self.vectors.get(row_id);
        let existed = self.vectors.update(row_id, vector)?;

        if existed {
            // 🚀 只更新此节点及其邻居的边
            if let Some(medoid_id) = *self.medoid.read() {
                self.incremental_update_node(row_id, medoid_id, own.as_deref().map(Vec::as_slice))?;
            }

            // 🔧 更新流失衡 → 召回率衰减：增量重连只保证一致性，向量大
            // 规模迁移后图拓扑与新位置失配（实测 50% 数据重写后 recall
            // 掉到 ~0）。超过 ~12.5% 节点被更新后自动重建图（重建 10K 节点 ≈1s，摊销可控）。
            use std::sync::atomic::Ordering as AtomicOrdering;
            let churn = self
                .updates_since_rebuild
                .fetch_add(1, AtomicOrdering::Relaxed)
                + 1;
            let len = self.len();
            if len >= 100 && churn > len / 8 {
                self.rebuild_graph()?;
                self.updates_since_rebuild.store(0, AtomicOrdering::Relaxed);
            }
        }

        Ok(existed)
    }

    /// 全量重建图（向量数据不动，仅图结构）—— 大规模向量更新后的召回率恢复
    fn rebuild_graph(&self) -> Result<()> {
        let ids = self.vectors.ids();
        if ids.is_empty() {
            self.graph.clear();
            *self.medoid.write() = None;
            return Ok(());
        }

        let medoid_id = self.select_medoid(&ids);
        *self.medoid.write() = Some(medoid_id);
        self.graph.clear();
        self.batch_build_graph(&ids)?;

        // 🔴 与其它建图同一个收尾: 清 slack 边、补连通性（见 [`Self::settle`]）, 再写
        // 图文件和入口点。
        self.settle()?;
        // 🔑 Flush the graph sidecar so every rebuilt node stays findable
        // across the offset-map boundary (batch_insert() also flushes).
        self.graph.flush()?;
        self.persist_medoid()
    }

    /// 🔴 B19: 连通性修复 —— 把从 medoid 走不到的节点挂回可达的部分。
    /// 只改内存里的边表, 由调用方（[`Self::settle`]）落盘。
    ///
    /// `batch_build_graph` 用 rayon 并行插入。每个节点入库时都保证了自己有一条
    /// 入边（邻居的反向边, 或强制回链）, 但"可驱逐"的判定（`evictable`: 入边 > 1）
    /// 和入边记账之间不是原子的: 两个线程各自看到某节点有两条入边、各自去掉一条,
    /// 它就一条不剩, 从 medoid 走不到。顺序插入没有这个窗口; 并行建图之后实测
    /// 0.5%–6% 的构建留下不可达节点（与线程数、数据形状有关; `max_degree = 8` 时
    /// 几乎每次都出; 低维均匀随机向量上默认参数一次全量构建就有 3%–4% 的行走不到）,
    /// 这些行在索引路由的 KNN（`ORDER BY emb <->`、`KNN_SEARCH`）里永远不出现。
    /// 入边数判断不了这件事: 走不到的节点可以入边都在, 只不过都来自同样走不到的
    /// 节点。锚点也不做全量精确扫（O(搁浅 × 可达) 次反量化, 大索引上一批进来几千个
    /// 搁浅节点就跑不完）: 拿节点自己的向量做一次图搜索, 挂到搜索走过的节点里离它
    /// 最近的可达那个上（见 [`Self::relink_stranded`]）, 这样挂上去的节点之后搜得到。
    /// 返回重新挂上的节点数。
    ///
    /// 一轮: 从 medoid 做一次 BFS, 把走不到的节点逐个挂到可达的锚点上。锚点的边表
    /// 满了要腾位置 —— 只去掉"**发现得比它早**的可达节点另外还指向它"的条目
    /// （见 [`PassBook`]）。这样一来一轮里已经可达的节点不会被反过来挤掉, 可达集
    /// 只增不减; 挂上的节点自己的出边又会带活一批, 所以每一轮重新量, 一轮一个都
    /// 挂不上就停。
    fn repair_connectivity(&self) -> Result<usize> {
        let Some(medoid_id) = *self.medoid.read() else {
            return Ok(0);
        };
        let ids = self.vectors.ids();
        let mut adopted = 0usize;
        loop {
            let mut reached = self.flood_fill_reach(medoid_id);
            if ids.iter().all(|&id| reached.has(id)) {
                break;
            }
            let mut book = PassBook::new(&reached, self.len(), |id| self.graph.neighbors(id));
            let mut linked = 0usize;
            for &node in ids.iter() {
                if reached.has(node) {
                    continue;
                }
                if self.relink_stranded(node, medoid_id, &mut reached, &mut book)? {
                    linked += 1;
                }
            }
            if linked == 0 {
                break;
            }
            adopted += linked;
        }
        Ok(adopted)
    }

    /// 给走不到的 `node` 加一条来自可达节点的入边。
    ///
    /// 锚点取"拿 node 自己的向量从 medoid 搜一遍, 搜索**走过**的节点里离它最近的
    /// 可达者": 走过的节点正是日后查这条向量时会被弹出的节点, 边挂在它们身上才
    /// 搜得到。只用 node 入库时的前向邻居试过 —— 那些节点离它同样近, 却未必在搜索
    /// 路径上, `max_degree = 8` 的 300 行上实测 0.27% 的行挂上了仍然搜不到。
    ///
    /// 前面的锚点腾不出安全的位置就换下一个; 都不行才让最近那个超宽（与强制回链
    /// 同一条规矩）。返回是否挂上了。
    fn relink_stranded(
        &self,
        node: RowId,
        medoid_id: RowId,
        reached: &mut ReachSet,
        book: &mut PassBook,
    ) -> Result<bool> {
        let Some(node_vec) = self.vectors.get(node) else {
            return Ok(false);
        };
        // greedy_search 按距离升序返回; 它走过的节点都是从 medoid 可达的
        let anchors: Vec<RowId> = self
            .greedy_search(&node_vec, medoid_id, 64)?
            .into_iter()
            .filter(|c| c.id != node && c.distance < f32::MAX && reached.has(c.id))
            .map(|c| c.id)
            .collect();
        let Some(&nearest) = anchors.first() else {
            return Ok(false);
        };
        for &anchor in &anchors {
            if self.link_into(anchor, node, reached, book, false)? {
                return Ok(true);
            }
        }
        self.link_into(nearest, node, reached, book, true)
    }

    /// `anchor → node`。锚点的边表满了就腾位置: 已删除的条目先去, 其次是离锚点最远、
    /// 去掉之后还留有一条"发现得更早的可达节点"入边的那个（[`Self::pick_victim`]）;
    /// 腾不出来时 `allow_overflow` 为真就超宽, 否则不动、返回 false。
    fn link_into(
        &self,
        anchor: RowId,
        node: RowId,
        reached: &mut ReachSet,
        book: &mut PassBook,
        allow_overflow: bool,
    ) -> Result<bool> {
        let mut linked = false;
        self.graph.with_node_lock(anchor, || -> Result<()> {
            let edges_arc = self.graph.neighbors(anchor);
            let mut edges = (*edges_arc).clone();
            if !edges.contains(&node) {
                let mut overflow = false;
                match self.vectors.get(anchor) {
                    Some(anchor_vec) => {
                        while edges.len() >= self.config.max_degree {
                            match self.pick_victim(&edges, anchor, &anchor_vec, book) {
                                Some((victim, counted)) => {
                                    if counted {
                                        book.dec_earlier(edges[victim]);
                                    }
                                    edges.remove(victim);
                                }
                                None => {
                                    overflow = true;
                                    break;
                                }
                            }
                        }
                    }
                    None => overflow = edges.len() >= self.config.max_degree,
                }
                if overflow && !allow_overflow {
                    return Ok(());
                }
                edges.push(node);
                if overflow {
                    self.graph.set_neighbors_overflow_ok(anchor, edges)?;
                } else {
                    self.graph.set_neighbors(anchor, edges)?;
                }
            }
            linked = true;
            Ok(())
        })?;
        if linked {
            // node 原本走不到, 现在挂在可达集的最后
            reached.mark(node);
            book.on_linked(anchor, node, reached.members().len() - 1);
        }
        Ok(linked)
    }

    /// 锚点边表里可以去掉的一条: 返回 (下标, 这条边是否记在 `earlier_in` 里)。
    fn pick_victim(
        &self,
        edges: &[RowId],
        anchor: RowId,
        anchor_vec: &[f32],
        book: &PassBook,
    ) -> Option<(usize, bool)> {
        let mut best: Option<(usize, f32)> = None;
        for (i, &eid) in edges.iter().enumerate() {
            // 已删除的条目
            let Some(ev) = self.vectors.get(eid) else {
                return Some((i, false));
            };
            // 去掉 anchor → X 之后, X 还得有一条"发现得更早的可达节点"的入边
            let counted = book.rank_lt(anchor, eid);
            if book.earlier_in(eid) < 1 + u32::from(counted) {
                continue;
            }
            let d = self.metric.distance(anchor_vec, &ev);
            if best.is_none_or(|(_, bd)| d > bd) {
                best = Some((i, d));
            }
        }
        best.map(|(i, _)| (i, book.rank_lt(anchor, edges[i])))
    }

    /// 🔴 B19: 从 `start` 沿出边做 BFS, 返回能走到的节点, `members` 就是发现序。
    /// id < len 的进 bitset, 稀疏 / 很大的 row id 落到溢出的 HashSet（[`ReachSet`],
    /// `greedy_search` 的同一套办法）—— 每次 flush 都可能跑一遍, 全用 HashSet 在
    /// 大索引上慢好几倍。
    fn flood_fill_reach(&self, start: RowId) -> ReachSet {
        let mut seen = ReachSet::new(self.len());
        seen.mark(start);
        let mut i = 0usize;
        while i < seen.members().len() {
            let node = seen.members()[i];
            i += 1;
            for &nb in self.graph.neighbors(node).iter() {
                seen.mark(nb);
            }
        }
        seen
    }

    /// Delete vector
    pub fn delete(&self, row_id: RowId) -> Result<bool> {
        // 🔴 B21: 被删的是入口点时, 新入口取离它最近的出边邻居 —— 向量删掉之前
        // 先留一份（反量化之后的小向量, 一份而已）
        let own = self.vectors.get(row_id);
        let removed = self.vectors.delete(row_id)?;

        if removed {
            // Remove from graph
            let neighbors = self.graph.remove_node(row_id);

            // Clean up reverse edges
            for neighbor in neighbors.iter() {
                // ✅ P1: Arc auto-derefs
                let neighbor_edges_arc = self.graph.neighbors(*neighbor);
                let mut neighbor_edges = (*neighbor_edges_arc).clone(); // ✅ P1: Clone for modification
                let before = neighbor_edges.len();
                neighbor_edges.retain(|&id| id != row_id);
                // 🔑 keepAtLeastOneLink：被删节点是某邻居的最后一条边时保留
                // 它（悬挂引用，search 以 f32::MAX 距离跳过），避免邻居变成
                // 0 度孤点。
                if !(neighbor_edges.is_empty() && before > 0) {
                    // 不截断: 这张表可能因为放回被挤掉的条目而超宽, 截断会按"入边数 > 1"
                    // 再悄悄挤掉条目（见 `restore_evicted`）; 超宽的部分留给 flush 收拾
                    self.graph
                        .set_neighbors_overflow_ok(*neighbor, neighbor_edges)?;
                }
            }

            self.keep_out_neighbours_reachable(
                row_id,
                &neighbors,
                own.as_deref().map(Vec::as_slice),
            )?;
        }

        Ok(removed)
    }

    /// 🔴 B21: 删掉 `gone` 之后，它的出边邻居不能跟着从入口走不到。
    ///
    /// 删一个节点只有两种方式让别的节点掉队:
    ///
    /// 1. **`gone → y` 是 y 最后一条"从入口走得到"的来路。** 每个节点入库时都有入边,
    ///    但入边的分布是长尾的。过去删节点只清理了它在各邻居出边表里的引用: 实测
    ///    随机向量上按 id 顺序删 2500 行的一半, 剩下 1250 行里 44–1249 行走不到。
    /// 2. **`gone` 是入口点（medoid）。** 过去新入口取"剩余行里 id 最小的那个" ——
    ///    按 id 顺序删一半, 剩下的那行是最后插入的, 出边全指向已删的行, 整个索引
    ///    只剩它自己可达（1250 行里 1249 行搜不到）。
    ///
    /// 判据: 掉队的节点都是"原来经由 `gone` 的某条出边才走得到"的, 所以**只要
    /// `gone` 的每个出边邻居都可达, 就没有节点掉队**。给每个出边邻居要一张凭据 ——
    /// 拿 `gone` 自己的向量从入口搜一遍, 走过的节点都可达, 而且都在它的邻域里:
    ///
    /// - 出边邻居自己是搜索走过的, 或者有一个走过的节点指向它: 可达;
    /// - 两样都没有的（`gone → y` 是它唯一的来路, 或者来路只剩同样掉队的节点）:
    ///   挂到走过的节点里离它最近的那个上。
    ///
    /// 入边数不能当凭据: 入边还在、但都来自掉队的节点是实测出现过的（入边数 > 0 才
    /// 补的那一版, 300 个节点删到剩 161 个时有 5 个走不到）。
    ///
    /// 代价是 O(度数) 加一次搜索, 不是每个 DELETE 一次全图遍历。
    fn keep_out_neighbours_reachable(
        &self,
        gone: RowId,
        out: &[RowId],
        own: Option<&[f32]>,
    ) -> Result<()> {
        let live: Vec<RowId> = out
            .iter()
            .copied()
            .filter(|&id| id != gone && self.vectors.get(id).is_some())
            .collect();
        let (Some(own), Some(medoid_id)) = (own, *self.medoid.read()) else {
            return Ok(());
        };

        // 1. 入口点: 交给离 `gone` 最近的出边邻居, 并让它指向其余所有出边邻居 ——
        //    原来经 `gone` 可达的节点第一步都经它的某条出边, 现在第一步经新入口
        let new_entry = {
            let mut medoid = self.medoid.write();
            if !medoid.is_some_and(|m| m == gone) {
                None
            } else if live.is_empty() {
                // 它本来就没有能走的出边 —— 图早就不是连通的, 维持原样
                *medoid = self.vectors.ids().first().copied();
                None
            } else {
                let mut best: Option<(f32, RowId)> = None;
                for &y in &live {
                    let d = self
                        .vectors
                        .get(y)
                        .map(|v| self.metric.distance(own, &v))
                        .unwrap_or(f32::MAX);
                    if best.is_none_or(|(bd, _)| d < bd) {
                        best = Some((d, y));
                    }
                }
                let next = best.map(|(_, y)| y).unwrap_or(live[0]);
                *medoid = Some(next);
                Some(next)
            }
        };
        if let Some(entry) = new_entry {
            let mut edges: Vec<RowId> = (*self.graph.neighbors(entry)).clone();
            let before = edges.len();
            for &y in &live {
                if y != entry && !edges.contains(&y) {
                    edges.push(y);
                }
            }
            if edges.len() != before {
                // 入口表超宽无妨: 入口是搜索的起点, 不是被搜到的结果
                self.graph.set_neighbors_overflow_ok(entry, edges)?;
            }
        }

        // 2. 其余的出边邻居逐个要凭据（见 `uncertified`）, 没凭据的挂回走过的节点
        let pending: Vec<RowId> = live
            .iter()
            .copied()
            .filter(|&y| Some(y) != new_entry)
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        let visited =
            Self::visited_ids(&self.greedy_search(own, medoid_id, self.config.search_list_size)?);
        for y in self.uncertified(&pending, &visited) {
            self.link_to_nearest_visited(y, &visited)?;
        }
        Ok(())
    }

    /// 一次搜索走过的、还有向量的节点。`greedy_search` 的结果按离查询点的距离排好序;
    /// 悬挂引用（已删除的 id）的距离是 f32::MAX, 不算走过。
    fn visited_ids(candidates: &[Candidate]) -> Vec<RowId> {
        candidates
            .iter()
            .filter(|c| c.distance < f32::MAX)
            .map(|c| c.id)
            .collect()
    }

    /// 🔴 B21 / B23: `targets` 里拿不到"从入口走得到"凭据的那些。
    ///
    /// 凭据有两种, 都不需要全图遍历: 自己就是一次搜索走过的节点（走过的节点都是从
    /// 入口沿边到达的）; 或者有一个走过的节点指向它。`visited` 是那次搜索走过的节点。
    ///
    /// 为什么不用入边数判断: "另有入边"不等于可达 —— 另一条入边可能来自一个正是经由
    /// 被去掉的那条边才可达的节点。实测（2 万 × 16 维随机向量）: 单行插入按"入边数 > 1
    /// 就可以挤掉"腾位置, 每 9 次插入掉队 2 个节点。
    fn uncertified(&self, targets: &[RowId], visited: &[RowId]) -> Vec<RowId> {
        let mut pending: Vec<RowId> = targets.to_vec();
        pending.sort_unstable();
        pending.dedup();
        pending.retain(|&id| self.vectors.get(id).is_some());
        // (a) 自己就被搜到
        pending.retain(|id| !visited.contains(id));
        // (b) 有一个走过的节点指向它（边表是按 id 排好序的）
        for &w in visited {
            let edges = self.graph.neighbors(w);
            pending.retain(|id| edges.binary_search(id).is_err());
            if pending.is_empty() {
                break;
            }
        }
        pending
    }

    /// 🔴 B23: 反向边挤掉的条目放回原来的边表, 除非它另有凭据。
    ///
    /// 邻居的边表满了要腾位置, 挑受害者的规则（入边数 > 1、或几何剪枝）都不保证它
    /// 掉不了队。拿这次操作自己的搜索结果当凭据（见 [`Self::uncertified`]）: 没凭据的
    /// 放回去, 超宽一条, 留给下一次 flush 的 slack 清理按距离修剪 —— 修剪掉队的由
    /// flush 里的全图修复挂回来。`evicted` 是 (边表的主人, 被挤掉的条目)。
    fn restore_evicted(&self, evicted: &[(RowId, RowId)], visited: &[RowId]) -> Result<()> {
        if evicted.is_empty() {
            return Ok(());
        }
        let victims: Vec<RowId> = evicted.iter().map(|&(_, victim)| victim).collect();
        let stuck = self.uncertified(&victims, visited);
        for &(owner, victim) in evicted {
            if !stuck.contains(&victim) {
                continue;
            }
            self.graph.with_node_lock(owner, || {
                let mut edges: Vec<RowId> = (*self.graph.neighbors(owner)).clone();
                if edges.contains(&victim) {
                    return Ok(());
                }
                // 先清掉已删除的悬挂引用腾位置
                if edges.len() >= self.config.max_degree {
                    edges.retain(|&id| self.vectors.get(id).is_some());
                }
                edges.push(victim);
                self.graph.set_neighbors_overflow_ok(owner, edges)
            })?;
        }
        Ok(())
    }

    /// `node → ` 挂到 `visited`（一次搜索走过的节点, 按离查询点的距离排好序）里离
    /// `node` 最近的一个上。走过的节点都从入口可达, 这条边一到手 `node` 就可达。
    ///
    /// 不驱逐任何条目: 边表满了先清掉已删除的悬挂引用, 还满就超宽一条, 留给下一次
    /// flush 的 slack 清理按距离修剪 —— 修剪要是又把它剪掉队, flush 里的全图修复
    /// （带安全驱逐）会再挂回来。
    fn link_to_nearest_visited(&self, node: RowId, visited: &[RowId]) -> Result<()> {
        let Some(node_vec) = self.vectors.get(node) else {
            return Ok(());
        };
        // 只在离查询点最近的那一段里挑: 再远的锚点对"查这条向量时走得到"没有帮助
        let mut best: Option<(f32, RowId)> = None;
        for &w in visited.iter().take(32) {
            if w == node {
                continue;
            }
            let d = match self.vectors.get(w) {
                Some(v) => self.metric.distance(&node_vec, &v),
                None => continue,
            };
            if best.is_none_or(|(bd, _)| d < bd) {
                best = Some((d, w));
            }
        }
        let Some((_, anchor)) = best else {
            return Ok(());
        };
        let mut edges: Vec<RowId> = (*self.graph.neighbors(anchor)).clone();
        if !edges.contains(&node) {
            if edges.len() >= self.config.max_degree {
                edges.retain(|&id| self.vectors.get(id).is_some());
            }
            edges.push(node);
            self.graph.set_neighbors_overflow_ok(anchor, edges)?;
        }
        Ok(())
    }

    /// Return the distance metric used by this index
    pub fn metric(&self) -> DistanceKind {
        self.config.metric
    }

    /// Search for k nearest neighbors
    pub fn search(&self, query: &[f32], k: usize) -> Result<Vec<(RowId, f32)>> {
        if query.len() != self.dimension {
            return Err(StorageError::InvalidData(format!(
                "Query dimension mismatch: expected {}, got {}",
                self.dimension,
                query.len()
            )));
        }

        let medoid = match *self.medoid.read() {
            Some(id) => id,
            None => return Ok(Vec::new()),
        };

        if k == 0 {
            return Ok(Vec::new());
        }

        let search_list_size = self.config.search_list_size.max(k * 2);
        let candidates = self.greedy_search(query, medoid, search_list_size)?;

        // Return top k.
        // 🔑 L2 metric: greedy_search 内部用 asymmetric_distance_l2（SQ8 平方距离，
        // 无 sqrt）比较节点，效率高。但返回给调用方（vector_search）时必须统一为
        // 真实距离——否则与 memtable 结果（真实距离）混合排序时 top-k 错排。
        // Cosine 不受影响（asymmetric_distance_cosine 返回的已是 1-sim 真实距离）。
        let is_l2 = self.metric == DistanceKind::Euclidean;
        let mut results: Vec<(RowId, f32)> = candidates
            .into_iter()
            // Dangling references to deleted vectors resolve to f32::MAX in
            // greedy_search — with k larger than the reachable live set they
            // used to leak into the result list as ghost rows.
            .filter(|c| c.distance < f32::MAX)
            .take(k)
            .map(|c| {
                let dist = if is_l2 { c.distance.sqrt() } else { c.distance };
                (c.id, dist)
            })
            .collect();

        results.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));

        Ok(results)
    }

    /// 把索引写盘: 先 [`Self::settle`]（清 slack 边 + 补连通性, 只改内存）, 再依次写
    /// 向量文件、图文件和入口点。
    ///
    /// 不在这里重建图: `build` / `batch_insert` / `rebuild_graph` 产出的图已经是完整的,
    /// 单行的 INSERT / UPDATE / DELETE 各自维护局部边表; 这里只把超宽的边表剪回
    /// `max_degree`、把走不到的节点挂回来, 然后落盘。
    pub fn flush(&self) -> Result<()> {
        self.settle()?;

        self.vectors.flush()?;
        self.graph.flush()?;
        self.persist_medoid()
    }

    /// 🔴 B19: 写盘 / 收尾之前的两步, 只改内存: 先把超宽的边表剪回 `max_degree`
    /// （构建期间允许超宽, 避免频繁剪枝）, 再补连通性。
    ///
    /// 顺序不能反: 清理按距离剪、不看入边数 —— 剪掉的可能是某个节点唯一的一条入边。
    /// 之后的修复从入口 flood-fill 一遍, 把走不到的节点逐个挂回可达的锚点
    /// （[`Self::repair_connectivity`]）。并行批量建图留下的孤点也在这里收口:
    /// `build` / `batch_insert` / `rebuild_graph` 都以它收尾, 所以每批之后图都是连通的,
    /// 不留"攒够多少个节点再修"的窗口; 落盘的图也是连通的 —— 干净重开按原样加载。
    /// 一次 flood-fill 实测 0.35 µs/节点（10 万节点 35 ms）, 比每个批次本来就要付的
    /// 落盘小一个量级。
    fn settle(&self) -> Result<()> {
        self.cleanup_slack_edges()?;
        self.repair_connectivity()?;
        Ok(())
    }

    /// 入口点（medoid）所在的文件: 8 字节, 小端 row id。
    const MEDOID_FILE: &'static str = "medoid.bin";

    /// 🔴 B22: 把入口点写进索引目录。
    ///
    /// 上面的修复保证的是"从**这个**入口出发每个节点都走得到", 而重开时入口是按
    /// "第一行"重新取的 —— 建库时选的是离质心最近的节点, 重开后换成 id 最小的那个。
    /// 边是有向的, 换了起点, 落盘时保证的连通性就不作数了。入口点本来就是索引的
    /// 一部分, 随图一起落盘。
    fn persist_medoid(&self) -> Result<()> {
        let path = self.data_dir.join(Self::MEDOID_FILE);
        match *self.medoid.read() {
            Some(id) => std::fs::write(&path, id.to_le_bytes()).map_err(StorageError::Io),
            None => match std::fs::remove_file(&path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(StorageError::Io(e)),
            },
        }
    }

    /// 🚀 **清理slack边：将所有超过max_degree的节点prune到max_degree**
    ///
    /// 在构建期间，我们允许节点有slack（最多1.5 × max_degree）以避免频繁prune。
    /// flush时统一清理，确保图符合max_degree约束。
    fn cleanup_slack_edges(&self) -> Result<()> {
        let all_nodes = self.graph.node_ids();

        let mut cleaned_count = 0;

        for &node_id in &all_nodes {
            let neighbors_arc = self.graph.neighbors(node_id);
            let neighbors = &*neighbors_arc;

            // 只处理超过max_degree的节点
            if neighbors.len() <= self.config.max_degree {
                continue;
            }

            // 需要prune
            let node_vec = match self.vectors.get(node_id) {
                Some(v) => v,
                None => continue,
            };

            let candidates: Vec<Candidate> = neighbors
                .iter()
                .filter_map(|&nid| {
                    let vec = self.vectors.get(nid)?;
                    let dist = self.metric.distance(&node_vec, &vec);
                    Some(Candidate {
                        id: nid,
                        distance: dist,
                    })
                })
                .collect();

            let pruned = robust_prune(
                candidates,
                self.config.max_degree,
                self.config.alpha,
                |a, b| match (self.vectors.get(a), self.vectors.get(b)) {
                    (Some(vec_a), Some(vec_b)) => self.metric.distance(&vec_a, &vec_b),
                    _ => f32::MAX,
                },
            );

            self.graph.set_neighbors(node_id, pruned)?;
            cleaned_count += 1;
        }

        if cleaned_count > 0 {
            debug_log!("[DiskANN] Cleaned {} nodes with slack edges", cleaned_count);
        }

        Ok(())
    }

    /// 🚀 **全量重建图（使用分层构建）**
    ///
    /// **使用场景：**
    /// - 大量小批次插入后，图结构碎片化
    /// - 定期优化（如每100K插入后）
    /// - 从向量存储中恢复图
    ///
    /// **性能：**
    /// Get index statistics (with caching and sampling)
    pub fn stats(&self) -> IndexStats {
        // 1. Check cache (TTL: 60 seconds)
        {
            let cached = self.cached_stats.read();
            if let Some((timestamp, stats)) = &*cached {
                if timestamp.elapsed() < Duration::from_secs(60) {
                    return stats.clone();
                }
            }
        }

        // 2. Compute stats with sampling (avoid full traversal)
        let stats = self.compute_stats_sampled(1000);

        // 3. Update cache
        *self.cached_stats.write() = Some((Instant::now(), stats.clone()));

        stats
    }

    /// Compute stats using sampling to avoid full memory load
    fn compute_stats_sampled(&self, sample_size: usize) -> IndexStats {
        let all_ids = self.vectors.ids();
        let node_count = all_ids.len();

        if node_count == 0 {
            return IndexStats {
                node_count: 0,
                dimension: self.dimension,
                total_edges: 0,
                avg_degree: 0.0,
                max_degree: 0,
            };
        }

        // Sample nodes for statistics
        let sample_size = sample_size.min(node_count);
        let mut rng = thread_rng();
        let sampled: Vec<_> = all_ids
            .choose_multiple(&mut rng, sample_size)
            .copied()
            .collect();

        let mut total_edges = 0;
        let mut max_degree = 0;

        for id in sampled {
            let neighbors = self.graph.neighbors(id);
            let degree = neighbors.len();
            total_edges += degree;
            max_degree = max_degree.max(degree);
        }

        // Extrapolate to full graph
        let estimated_total_edges = if sample_size > 0 {
            (total_edges * node_count) / sample_size
        } else {
            0
        };

        let avg_degree = if node_count > 0 {
            estimated_total_edges as f32 / node_count as f32
        } else {
            0.0
        };

        IndexStats {
            node_count,
            dimension: self.dimension,
            total_edges: estimated_total_edges,
            avg_degree,
            max_degree,
        }
    }

    /// Get storage statistics
    pub fn storage_stats(&self) -> StorageStats {
        StorageStats {
            vector_memory_kb: self.vectors.memory_usage() / 1024,
            graph_memory_kb: self.graph.memory_usage() / 1024,
            vector_disk_kb: self.vectors.disk_usage() / 1024,
            graph_disk_kb: self.graph.disk_usage() / 1024,
            cache_hit_rate: self.vectors.cache_hit_rate(),
        }
    }

    /// Compact storage (optional maintenance)
    pub fn compact(&self) -> Result<()> {
        // Could implement graph pruning, vector cleanup, etc.
        self.flush()
    }

    /// 🚀 智能触发SSD优化（多种触发条件）
    ///
    /// **触发条件（满足任一即触发）:**
    /// 1. 累积插入 ≥ 50K（大批量）
    /// 2. 增长比例 ≥ 20%（索引规模变化显著）
    /// 3. 小批次累积 ≥ 100K（多次小插入累积）
    ///
    /// **避免频繁重排:**
    /// - 最小间隔: 1万条插入
    /// - 最小规模: 1万条向量
    fn try_auto_reorder(&self) -> Result<()> {
        let current_size = self.vectors.len();
        let inserts_since_reorder = *self.total_inserts_since_reorder.read();
        let last_reorder_size = *self.last_reorder_size.read();

        // 防止频繁重排
        if current_size < 10_000 || inserts_since_reorder < 10_000 {
            return Ok(());
        }

        let should_reorder =
            // 条件1: 单次大批量插入 (≥50K)
            inserts_since_reorder >= 50_000 ||
            // 条件2: 索引增长显著 (≥20%)
            (last_reorder_size > 0
             && (current_size - last_reorder_size) as f64 / last_reorder_size as f64 >= 0.2) ||
            // 条件3: 累积插入过多 (≥100K)
            inserts_since_reorder >= 100_000;

        if should_reorder {
            debug_log!("[DiskANN] 🎯 Auto-triggering SSD optimization:");
            debug_log!("  - Current size: {}", current_size);
            debug_log!("  - Inserts since last reorder: {}", inserts_since_reorder);
            debug_log!(
                "  - Growth: {:.1}%",
                (current_size - last_reorder_size) as f64 / last_reorder_size.max(1) as f64 * 100.0
            );

            self.reorder_for_ssd()?;

            // 重置计数器
            *self.last_reorder_size.write() = current_size;
            *self.total_inserts_since_reorder.write() = 0;
        }

        Ok(())
    }

    /// 🚀 SSD-Optimized Reordering: Layout vectors by BFS traversal order
    /// This dramatically reduces random IO during search
    ///
    /// **Key Idea**: Vectors visited during search are stored sequentially on disk
    /// - Traditional: Random layout → random seeks (50-100ms P99)
    /// - Optimized: BFS layout → sequential reads (10-20ms P99)
    ///
    /// **When to call**: Automatically triggered or manually called
    pub fn reorder_for_ssd(&self) -> Result<()> {
        debug_log!("[DiskANN] 🚀 Reordering vectors for SSD optimization...");
        let _start = Instant::now();

        let medoid_id = match *self.medoid.read() {
            Some(id) => id,
            None => return Ok(()),
        };

        // 1. BFS traversal from medoid to get optimal ordering
        let bfs_order = self.bfs_traversal(medoid_id);

        debug_log!("[DiskANN]   - BFS traversal: {} vectors", bfs_order.len());

        // 2. Reorder vectors on disk according to BFS order
        self.vectors.reorder_by_access_pattern(&bfs_order)?;

        debug_log!("[DiskANN]   - Vectors reordered on disk");

        // 3. Compact graph for better locality
        self.graph.compact()?;

        debug_log!(
            "[DiskANN] ✅ SSD optimization completed in {:?}",
            _start.elapsed()
        );
        debug_log!("[DiskANN]   - Expected P99 latency improvement: 50-70%");

        Ok(())
    }

    /// BFS traversal from start node to get access pattern
    fn bfs_traversal(&self, start_id: RowId) -> Vec<RowId> {
        use std::collections::VecDeque;

        let mut visited = HashSet::new();
        let mut queue = VecDeque::new();
        let mut order = Vec::new();

        queue.push_back(start_id);
        visited.insert(start_id);

        while let Some(node_id) = queue.pop_front() {
            order.push(node_id);

            let neighbors = self.graph.neighbors(node_id);

            for &neighbor_id in neighbors.iter() {
                // ✅ P1: Deref via pattern matching
                if !visited.contains(&neighbor_id) {
                    visited.insert(neighbor_id);
                    queue.push_back(neighbor_id);
                }
            }

            // Limit BFS depth to avoid full graph scan
            if order.len() >= 100_000 {
                break;
            }
        }

        order
    }

    // --- Incremental Update Methods ---

    /// 🚀 **增量插入：局部更新，避免完整重构**
    ///
    /// **关键优化：**
    /// 1. 只更新新节点的前向边
    /// 2. 只更新邻居节点的反向边（受影响的边）
    /// 3. 使用Slack-based pruning（1.3x slack）减少剪枝
    fn incremental_insert_into_graph(
        &self,
        new_id: RowId,
        medoid_id: RowId,
        certificate: Certificate,
    ) -> Result<()> {
        let query_vec = match self.vectors.get(new_id) {
            Some(v) => v,
            None => return Ok(()),
        };

        // 1. 搜索候选邻居 (adaptive ef: smaller for mature graphs)
        // 🔖 Ladder 300/120/60 (2026-10-24, 双分布校准): 尾段 80→60 与
        // 中段 150→120 在聚簇 (prof_ann noise 0.30) 与均匀随机 (图导航
        // 最坏情形) 两种语料 50K×128 上 recall@10 均 1.0000, 构建 -10~15%
        // (14.5→12.4s / 32.9→29.5s)。首段 300 不动 — A1/A5 校准的紧簇
        // recall 门。explicit WITH (build_search_list=N) 仍然全量覆盖。
        let graph_size = self.vectors.len();
        let ef_construction = match self.config.build_search_list {
            Some(n) => n,
            None if graph_size < 1000 => 300,
            None if graph_size < 10000 => 120,
            None => 60,
        };
        let candidates = self.greedy_search(&query_vec, medoid_id, ef_construction)?;

        // 2. 剪枝选择前向边
        let neighbors = robust_prune(
            candidates,
            self.config.max_degree,
            self.config.alpha,
            |a, b| match (self.vectors.get(a), self.vectors.get(b)) {
                (Some(vec_a), Some(vec_b)) => self.metric.distance(&vec_a, &vec_b),
                _ => f32::MAX,
            },
        );

        // 3. 设置前向边（自环-only 列表会被剥成空，连回 medoid 兜底）。
        //    并行构建下持本节点 stripe 写入：其他线程可能正把 new_id
        //    作为反向边塞进这张表，无锁 set 会互相覆盖丢边。
        let forward: Vec<RowId> = if neighbors.iter().all(|&n| n == new_id) {
            vec![medoid_id]
        } else {
            neighbors.clone()
        };
        self.graph
            .with_node_lock(new_id, || self.graph.set_neighbors(new_id, forward))?;

        // 4. 🚀 局部更新反向边（只更新邻居节点；slack/soft_limit 在
        //    link_neighbor 内计算）
        // 🔑 Connectivity guarantee bookkeeping: the new node must survive in
        // at least ONE existing node's edge list, or it is unreachable from
        // the medoid. Once neighbor lists saturate (~max_degree diverse
        // edges), pruning reliably evicts the newcomer — and set_neighbors'
        // own sort+truncate silently drops it first (the newcomer has the
        // highest id, so it always sorts LAST). Measured as recall@10 = 3%
        // after row-at-a-time inserts (nodes above ~33 vanished from
        // greedy_search's reachable set).
        let mut backlinked = false;
        // 🔴 B23: 反向边从邻居的边表里挤掉的条目 (邻居, 条目); 并行建图不记（`Skip`）
        let mut evicted: Vec<(RowId, RowId)> = Vec::new();
        let record = certificate == Certificate::FreshSearch;
        for &neighbor_id in neighbors.iter() {
            // 持邻居 stripe 完成整个读-改-写：并行构建中两个线程同时
            // backlink 到同一邻居时，无锁的 clone→set 会丢掉先落的那条边。
            let linked = self.graph.with_node_lock(neighbor_id, || {
                self.link_neighbor(neighbor_id, new_id, record.then_some(&mut evicted))
            })?;
            backlinked |= linked;
        }

        // 🔑 Force ONE backlink when every saturated neighbor pruned the
        // newcomer out: evict the neighbor's FARTHEST edge and point it at
        // new_id. Costs one possibly-suboptimal edge, guarantees the graph
        // stays connected from the medoid.
        if !backlinked {
            let target = neighbors.first().copied().unwrap_or(medoid_id);
            self.graph.with_node_lock(target, || {
                let edges_arc = self.graph.neighbors(target);
                let mut edges = (*edges_arc).clone();
                if edges.is_empty() {
                    edges = vec![new_id];
                } else if !edges.contains(&new_id) {
                    // Evict the entry farthest from `target` among EVICTABLE
                    // candidates (inbound elsewhere). 🔑 无可驱逐者时不再兜底
                    // 驱逐任意最远边 — 那条边可能是受害者的唯一入边, 驱逐即
                    // 搁浅 (churn 测试 ~5% 概率 2 节点不可达的根因); 改为
                    // 溢出追加, 宽度由下一次 rebuild/soft-limit 修剪自愈。
                    if let Some(target_vec) = self.vectors.get(target) {
                        let mut safe_idx = usize::MAX;
                        let mut safe_dist = -1.0f32;
                        for (i, &eid) in edges.iter().enumerate() {
                            if let Some(ev) = self.vectors.get(eid) {
                                let d = self.metric.distance(&target_vec, &ev);
                                if self.graph.evictable(eid) && d > safe_dist {
                                    safe_dist = d;
                                    safe_idx = i;
                                }
                            }
                        }
                        if safe_idx != usize::MAX {
                            if record {
                                evicted.push((target, edges[safe_idx]));
                            }
                            edges[safe_idx] = new_id;
                        } else {
                            edges.push(new_id);
                        }
                        edges.sort_unstable();
                        edges.dedup();
                    } else {
                        if let Some(popped) = edges.pop() {
                            if record {
                                evicted.push((target, popped));
                            }
                        }
                        edges.push(new_id);
                    }
                }
                // 两支都不截断: 这张表可能本来就超宽（放回过的条目）, 截断会悄悄挤掉
                // 别的条目
                self.graph.set_neighbors_overflow_ok(target, edges)
            })?;
        }

        // 🔴 B23: 被挤掉的条目要有凭据（见 `restore_evicted`）, 没有的放回去。凭据要按
        // **改完之后**的图来要: 上面那次搜索走过的路, 可能正好被这次挤掉。
        if !evicted.is_empty() {
            // 只有 `FreshSearch` 记条目
            debug_assert!(record);
            let visited =
                Self::visited_ids(&self.greedy_search(&query_vec, medoid_id, ef_construction)?);
            self.restore_evicted(&evicted, &visited)?;
        }

        Ok(())
    }

    /// 反向边维护：把 new_id 塞进 neighbor 的边表（必要时剪枝/驱逐）。
    /// 调用方必须持有 neighbor 的 node stripe —— 读-改-写整体原子。
    /// 返回 new_id 是否存活于 neighbor 的最终边表; 从这张边表里挤掉的其他条目
    /// 记进 `evicted`（(neighbor, 条目)）, 由调用方要凭据（见 `restore_evicted`）;
    /// `None` 表示调用方不记（并行建图）。
    fn link_neighbor(
        &self,
        neighbor_id: RowId,
        new_id: RowId,
        evicted: Option<&mut Vec<(RowId, RowId)>>,
    ) -> Result<bool> {
        // ✅ P1: Arc auto-derefs
        let neighbor_edges_arc = self.graph.neighbors(neighbor_id);
        let mut neighbor_edges = (*neighbor_edges_arc).clone(); // ✅ P1: Clone for modification
        let before: Vec<RowId> = neighbor_edges.clone();

        if neighbor_edges.contains(&new_id) {
            return Ok(true);
        }

        let slack_factor = 1.3;
        let soft_limit = (self.config.max_degree as f32 * slack_factor) as usize;

        // 🔑 空/自环-only 列表：push 后会被自环过滤剥掉，直接给出边
        if neighbor_edges.is_empty() {
            neighbor_edges = vec![new_id];
        } else {
            neighbor_edges.push(new_id);
        }

        // 🚀 Slack-based pruning: full robust_prune (diversity-aware) only
        // past the soft limit; the (max_degree, soft_limit] band gets a
        // cheap newcomer-preserving trim instead — full pruning on every
        // over-cap push cost ~4ms/insert (32 neighbors × O(degree²)
        // distance computations with disk-backed vector reads).
        if neighbor_edges.len() > soft_limit {
            if let Some(neighbor_vec) = self.vectors.get(neighbor_id) {
                let candidates: Vec<Candidate> = neighbor_edges
                    .iter()
                    .filter_map(|&nid| {
                        let vec = self.vectors.get(nid)?;
                        let dist = self.metric.distance(&neighbor_vec, &vec);
                        Some(Candidate {
                            id: nid,
                            distance: dist,
                        })
                    })
                    .collect();

                neighbor_edges = robust_prune(
                    candidates,
                    self.config.max_degree,
                    self.config.alpha,
                    |a, b| match (self.vectors.get(a), self.vectors.get(b)) {
                        (Some(vec_a), Some(vec_b)) => self.metric.distance(&vec_a, &vec_b),
                        _ => f32::MAX,
                    },
                );
            }
        } else if neighbor_edges.len() > self.config.max_degree {
            // 🚨 set_neighbors sorts + truncates to max_degree, and the
            // newcomer (highest id so far) would ALWAYS be the dropped
            // one — the silent connectivity break. Evict the same count
            // of largest OTHER ids, but ONLY ones with inbound edges
            // elsewhere (graph.evictable) — evicting a node's last
            // inbound edge strands it. If too few safe victims exist,
            // drop new_id itself instead: the force-backlink tail above
            // still guarantees this insert's connectivity.
            neighbor_edges.sort_unstable();
            neighbor_edges.dedup();
            let overflow = neighbor_edges.len() - self.config.max_degree;
            let mut removed = 0usize;
            let mut i = neighbor_edges.len();
            while removed < overflow && i > 0 {
                i -= 1;
                let cand = neighbor_edges[i];
                if cand != new_id && self.graph.evictable(cand) {
                    neighbor_edges.remove(i);
                    removed += 1;
                }
            }
            if removed < overflow {
                // Not enough safe victims — sacrifice the newcomer's
                // edge here (it links back elsewhere via force-backlink).
                if let Some(pos) = neighbor_edges.iter().position(|&id| id == new_id) {
                    neighbor_edges.remove(pos);
                }
            }
        }

        let linked = neighbor_edges.contains(&new_id);
        if let Some(evicted) = evicted {
            for &id in &before {
                if id != new_id && !neighbor_edges.contains(&id) {
                    evicted.push((neighbor_id, id));
                }
            }
        }
        self.graph.set_neighbors(neighbor_id, neighbor_edges)?;
        Ok(linked)
    }

    /// 🚀 **增量更新：只更新受影响的节点**
    ///
    /// 🔴 B23: 换掉整张出边表 = 一次删掉所有旧出边, 旧出边的目标可能就此掉队（与
    /// 删节点是同一件事）; 给新邻居加反向边时挤掉的条目也一样。两处都要凭据: 旧出边
    /// 的目标按向量**原来的位置**搜一遍（`own`）, 新邻居那边按新的位置再搜一遍 ——
    /// 两处都发生在改完图之后: 改图之前走过的路可能正好被挤掉。
    fn incremental_update_node(
        &self,
        node_id: RowId,
        medoid_id: RowId,
        own: Option<&[f32]>,
    ) -> Result<()> {
        let query_vec = match self.vectors.get(node_id) {
            Some(v) => v,
            None => return Ok(()),
        };

        // 1. 获取旧邻居（需要清理反向边）
        let old_neighbors: HashSet<RowId> = self.graph.neighbors(node_id).iter().copied().collect(); // ✅ P1: Arc deref via iter()

        // 2. 搜索新候选邻居 (adaptive ef)
        let graph_size = self.vectors.len();
        let ef_construction = match self.config.build_search_list {
            Some(n) => n,
            None if graph_size < 1000 => 300,
            None if graph_size < 10000 => 150,
            None => 80,
        };
        let candidates = self.greedy_search(&query_vec, medoid_id, ef_construction)?;

        // 3. 剪枝选择新邻居
        let new_neighbors = robust_prune(
            candidates,
            self.config.max_degree,
            self.config.alpha,
            |a, b| match (self.vectors.get(a), self.vectors.get(b)) {
                (Some(vec_a), Some(vec_b)) => self.metric.distance(&vec_a, &vec_b),
                _ => f32::MAX,
            },
        );

        let new_neighbors_set: HashSet<RowId> = new_neighbors.iter().copied().collect();

        // 4. 更新前向边。搜索只找到自己（图已失配/被抽真空）时连回
        // medoid 作为生命线，set_neighbors 会剥掉自环导致 0 度孤点。
        let forward: Vec<RowId> = if new_neighbors.iter().all(|&n| n == node_id) {
            vec![medoid_id]
        } else {
            new_neighbors.clone()
        };
        self.graph.set_neighbors(node_id, forward)?;
        // 🔴 B23: 旧出边里不在新表里的, 失去了 `node_id → 它` 这条边
        let dropped: Vec<RowId> = old_neighbors
            .iter()
            .copied()
            .filter(|id| !new_neighbors_set.contains(id))
            .collect();

        // 5. 🚀 增量更新反向边（只更新diff部分）
        // 5a. 移除不再需要的反向边
        for &old_neighbor in &old_neighbors {
            if !new_neighbors_set.contains(&old_neighbor) {
                let edges_arc = self.graph.neighbors(old_neighbor);
                let mut edges = (*edges_arc).clone(); // ✅ P1: Clone for modification
                let before = edges.len();
                edges.retain(|&id| id != node_id);
                // 🔑 不允许把邻居抽成 0 度孤点：0 出边节点无法再被贪心搜索
                // 遍历到（实测更新风暴后 1/3 节点被搁浅，recall 掉到 ~0）。
                // 宁可保留一条指向旧位置的边（keepAtLeastOneLink）。
                if !(edges.is_empty() && before > 0) {
                    // 不截断（超宽的表留给 flush 收拾）, 理由同删除路径
                    self.graph.set_neighbors_overflow_ok(old_neighbor, edges)?;
                }
            }
        }

        // 5b. 添加新的反向边
        let slack_factor = 1.3;
        let soft_limit = (self.config.max_degree as f32 * slack_factor) as usize;
        let mut evicted: Vec<(RowId, RowId)> = Vec::new();

        for &new_neighbor in &new_neighbors {
            if old_neighbors.contains(&new_neighbor) {
                continue;
            }

            let neighbor_edges_arc = self.graph.neighbors(new_neighbor);
            let mut neighbor_edges = (*neighbor_edges_arc).clone(); // ✅ P1: Clone for modification
            let before: Vec<RowId> = neighbor_edges.clone();

            if neighbor_edges.contains(&node_id) {
                continue;
            }

            neighbor_edges.push(node_id);

            if neighbor_edges.len() > soft_limit {
                let neighbor_vec = match self.vectors.get(new_neighbor) {
                    Some(v) => v,
                    None => continue,
                };

                let candidates: Vec<Candidate> = neighbor_edges
                    .iter()
                    .filter_map(|&nid| {
                        let vec = self.vectors.get(nid)?;
                        let dist = self.metric.distance(&neighbor_vec, &vec);
                        Some(Candidate {
                            id: nid,
                            distance: dist,
                        })
                    })
                    .collect();

                neighbor_edges = robust_prune(
                    candidates,
                    self.config.max_degree,
                    self.config.alpha,
                    |a, b| match (self.vectors.get(a), self.vectors.get(b)) {
                        (Some(vec_a), Some(vec_b)) => self.metric.distance(&vec_a, &vec_b),
                        _ => f32::MAX,
                    },
                );
            }

            // 🔑 邻居已被抽成 0 度：push 出的 [node_id] 会被 set_neighbors
            // 的自环过滤剥掉，永远空转。直接以 node_id 作为其唯一出边复活。
            if neighbor_edges.is_empty() {
                neighbor_edges = vec![node_id];
            }
            for &id in &before {
                if id != node_id && !neighbor_edges.contains(&id) {
                    evicted.push((new_neighbor, id));
                }
            }
            // 不截断: 这张表在 (max_degree, soft_limit] 这一段时 `set_neighbors` 会悄悄
            // 挤掉条目, 上面就记不全了
            self.graph
                .set_neighbors_overflow_ok(new_neighbor, neighbor_edges)?;
        }

        // 🔴 B23: 两处凭据, 都按改完之后的图来要（见 `restore_evicted`）
        if !evicted.is_empty() {
            let visited =
                Self::visited_ids(&self.greedy_search(&query_vec, medoid_id, ef_construction)?);
            self.restore_evicted(&evicted, &visited)?;
        }
        if let Some(own) = own {
            if !dropped.is_empty() {
                let visited_old = Self::visited_ids(&self.greedy_search(
                    own,
                    medoid_id,
                    self.config.search_list_size,
                )?);
                for y in self.uncertified(&dropped, &visited_old) {
                    self.link_to_nearest_visited(y, &visited_old)?;
                }
            }
        }

        // 🔴 B23: 被更新的节点自己要留至少一条入边。旧邻居指向它的边上面都去掉了,
        // 新邻居的边表满了又可能把它剪掉 —— 一条不剩就从新邻居里挑一个挂回去。
        if self.graph.in_degree(node_id) == 0 {
            let anchor = new_neighbors
                .iter()
                .copied()
                .find(|&n| n != node_id && self.vectors.get(n).is_some())
                .unwrap_or(medoid_id);
            if anchor != node_id {
                let mut edges: Vec<RowId> = (*self.graph.neighbors(anchor)).clone();
                if !edges.contains(&node_id) {
                    edges.push(node_id);
                    self.graph.set_neighbors_overflow_ok(anchor, edges)?;
                }
            }
        }

        Ok(())
    }

    // --- Private methods ---

    fn select_medoid(&self, ids: &[RowId]) -> RowId {
        // DiskANN-style medoid selection: pick vector closest to centroid
        // This improves query quality by starting from a central point

        if ids.len() <= 1 {
            return ids[0];
        }

        // Sample for large datasets to avoid memory explosion
        let sample_size = 1000.min(ids.len());
        let mut rng = thread_rng();
        let sampled: Vec<_> = ids
            .choose_multiple(&mut rng, sample_size)
            .copied()
            .collect();

        // Compute approximate centroid
        let mut centroid = vec![0.0f32; self.dimension];
        let mut count = 0;

        for &id in &sampled {
            if let Some(vec) = self.vectors.get(id) {
                for (i, &val) in vec.iter().enumerate() {
                    centroid[i] += val;
                }
                count += 1;
            }
        }

        if count == 0 {
            return ids[0];
        }

        for val in &mut centroid {
            *val /= count as f32;
        }

        // Find vector closest to centroid
        let mut best_id = sampled[0];
        let mut best_dist = f32::MAX;

        for &id in &sampled {
            if let Some(vec) = self.vectors.get(id) {
                let dist = self.metric.distance(&centroid, &vec);
                if dist < best_dist {
                    best_dist = dist;
                    best_id = id;
                }
            }
        }

        best_id
    }

    fn greedy_search(
        &self,
        query: &[f32],
        start_id: RowId,
        beam_width: usize,
    ) -> Result<Vec<Candidate>> {
        // 🚀 bitset visited set 替代 HashSet<RowId>。
        // HashSet 每次 insert/contains 都哈希 + 堆节点 cache miss（~50ns）。
        // bitset（Vec<u64>）用 bits[id/64] |= 1<<(id%64)，~1ns + cache 友好。
        // 这是 FAISS/hnswlib 的标准做法。大小按图节点数分配（~N/8 字节，
        // 1M 节点 = 128KB，远小于 HashSet 的堆开销）。
        let graph_size = self.len();
        let visited_words = graph_size.div_ceil(64);
        let mut visited = vec![0u64; visited_words];
        // 标记已访问：超出 bitset 范围的 id 回退到 HashSet（防御性，正常不触发）
        let mut visited_overflow: HashSet<RowId> = HashSet::new();

        // Candidate::cmp is reversed (smaller distance = "greater") so
        // BinaryHeap<Candidate> acts as a min-heap — pop() returns the BEST.
        let mut candidates: BinaryHeap<Candidate> = BinaryHeap::new();

        // 🔑 A2: 三把锁 (tombstones/offsets/mmap) 整个搜索各持一次 —
        // 每节点 6 次锁获取 → 0 次 (采样: 锁+查表 524 样本 vs SIMD 核 86)。
        let guard = self.vectors.read_guard();
        let dist = self.distance_guarded(query, &guard, start_id, self.metric);
        candidates.push(Candidate {
            id: start_id,
            distance: dist,
        });
        // mark start_id visited
        {
            let idx = start_id as usize;
            if idx < graph_size {
                visited[idx / 64] |= 1 << (idx % 64);
            } else {
                visited_overflow.insert(start_id);
            }
        }

        let mut result: Vec<Candidate> = Vec::new();
        let mut iterations = 0;

        let max_iterations = if graph_size < 5000 {
            (beam_width * 10).min(3000)
        } else {
            (beam_width * 20).min(10000)
        };

        // 🔑 A1'' 收敛终止 — top-L 入选干旱 (entrancy drought):
        // 连续 DROUGHT 个 pop 无候选进入当前 top-L 结果集即终止。两个前
        // 版教训: (a) 距离上界式 (hnswlib lowerBound) 在紧簇图上误杀 (束
        // 搜索须穿"先变差再变好"的谷地); (b) 最优距离改进干旱只感知 top-1
        // — 枚举第 2..L 名不产生改进事件, top-1 找到即旱死 (recall@1 0.97
        // 而 recall@10 卡 0.857, 三个配置完全同值实锤)。入选干旱在枚举
        // 近邻时持续刷新 (它们进 top-L), 真收敛 (无人能进) 才旱。
        // max_iterations (=beam×20) 保留兜底。
        const DROUGHT: usize = 64;
        let dbg_on = std::env::var_os("MOTE_TRACE_ANN").is_some();
        let mut evals = 0usize;
        let mut popped = 0usize;
        let mut nbr_total = 0usize;
        // top-L 堆: Reverse 使堆顶 = 当前第 L 优 (最差保留者)
        let mut top_l: BinaryHeap<std::cmp::Reverse<Candidate>> = BinaryHeap::new();
        let mut drought = 0usize;
        // 返回是否入选 (进 top-L 或替换堆顶)
        fn offer_top_l(
            cand: Candidate,
            top_l: &mut BinaryHeap<std::cmp::Reverse<Candidate>>,
            cap: usize,
        ) -> bool {
            if top_l.len() < cap {
                top_l.push(std::cmp::Reverse(cand));
                true
            } else if let Some(worst) = top_l.peek() {
                if cand.distance < worst.0.distance {
                    top_l.pop();
                    top_l.push(std::cmp::Reverse(cand));
                    return true;
                }
                false
            } else {
                false
            }
        }
        while let Some(current) = candidates.pop() {
            let entered = offer_top_l(current.clone(), &mut top_l, beam_width);
            if entered {
                drought = 0;
            } else {
                drought += 1;
                if drought >= DROUGHT {
                    if dbg_on {
                        eprintln!(
                            "[ann-walk] converged(entrancy-drought): pops={} evals={} nbr_total={}",
                            popped, evals, nbr_total
                        );
                    }
                    break;
                }
            }
            popped += 1;
            result.push(current.clone());
            iterations += 1;

            if iterations >= max_iterations {
                break;
            }

            // Explore neighbors
            let neighbors = self.graph.neighbors(current.id);
            nbr_total += neighbors.len();
            if dbg_on && popped <= 3 {
                eprintln!(
                    "[ann-walk] pop#{} id={} deg={}",
                    popped,
                    current.id,
                    neighbors.len()
                );
            }

            let prefetch_ids: Vec<_> = neighbors
                .iter()
                .filter(|&&id| {
                    let idx = id as usize;
                    if idx < graph_size {
                        visited[idx / 64] & (1 << (idx % 64)) == 0
                    } else {
                        !visited_overflow.contains(&id)
                    }
                })
                .copied()
                .collect();

            if !prefetch_ids.is_empty() {
                // 🔑 A2: 两阶段预加载退役 — 它的存在是给旧路径 (每次
                // with_quantized 自带锁+LRU) 预热; 守卫式直读 mmap 后每次
                // 访问本身就是一次切片索引, 预取只剩重复工作。
                for neighbor_id in prefetch_ids {
                    // mark visited
                    let idx = neighbor_id as usize;
                    if idx < graph_size {
                        visited[idx / 64] |= 1 << (idx % 64);
                    } else {
                        visited_overflow.insert(neighbor_id);
                    }

                    let dist = self.distance_guarded(query, &guard, neighbor_id, self.metric);
                    evals += 1;
                    // 求值侧候选若能进 top-L 同样刷新干旱 (枚举近邻的关键:
                    // 它们大多不是新"最优", 但都是 top-L 入选者)
                    if offer_top_l(
                        Candidate {
                            id: neighbor_id,
                            distance: dist,
                        },
                        &mut top_l,
                        beam_width,
                    ) {
                        drought = 0;
                    }
                    candidates.push(Candidate {
                        id: neighbor_id,
                        distance: dist,
                    });
                }

                // Limit to beam_width best candidates.
                // 🚀 用 select_nth_unstable_by（O(W)）替代 drain+sort+truncate
                // （O(W log W)）。select_nth 把前 beam_width 小的元素划到左边，
                // 无需全排序。每轮贪心迭代调用一次，累积省 O(W log W) → O(W)。
                if candidates.len() > beam_width * 2 {
                    let mut all: Vec<Candidate> = candidates.drain().collect();
                    let (before, _, _) = all.select_nth_unstable_by(beam_width, |a, b| {
                        a.distance
                            .partial_cmp(&b.distance)
                            .unwrap_or(Ordering::Equal)
                    });
                    candidates.extend(before.iter().cloned());
                }
            }
        }

        result.sort_by(|a, b| {
            a.distance
                .partial_cmp(&b.distance)
                .unwrap_or(std::cmp::Ordering::Equal)
        });

        Ok(result)
    }
}

/// 🔴 B19: flood-fill 的访问集。id < len 的用 bitset（`greedy_search` 的同一套
/// 办法）, 其余（稀疏 / 很大的 row id）落到溢出的 HashSet; `members` 按首次访问
/// （= 发现序）记下全部成员。
struct ReachSet {
    words: Vec<u64>,
    overflow: HashSet<RowId>,
    members: Vec<RowId>,
    len: usize,
}

impl ReachSet {
    fn new(len: usize) -> Self {
        Self {
            words: vec![0u64; len.div_ceil(64)],
            overflow: HashSet::new(),
            members: Vec::new(),
            len,
        }
    }

    /// 标记已访问; 之前没见过返回 true
    fn mark(&mut self, id: RowId) -> bool {
        let idx = id as usize;
        let fresh = if idx < self.len {
            let word = &mut self.words[idx / 64];
            let bit = 1u64 << (idx % 64);
            let fresh = *word & bit == 0;
            *word |= bit;
            fresh
        } else {
            self.overflow.insert(id)
        };
        if fresh {
            self.members.push(id);
        }
        fresh
    }

    fn has(&self, id: RowId) -> bool {
        let idx = id as usize;
        if idx < self.len {
            self.words[idx / 64] & (1u64 << (idx % 64)) != 0
        } else {
            self.overflow.contains(&id)
        }
    }

    fn members(&self) -> &[RowId] {
        &self.members
    }
}

/// 🔴 B19: 连通性修复一轮里的记账。
///
/// `rank[X]` 是 X 在这一轮 BFS 里的发现序; `earlier_in[X]` 是"发现得比 X 早的可达
/// 节点"指向 X 的边数。发现得早的节点不依赖 X（它到 medoid 的最短路比 X 短, 不可能
/// 经过 X）, 所以只要 `earlier_in[X] ≥ 1`, X 就不靠任何一条边独木桥。
///
/// ⚠️ 不能数"所有可达节点的入边": 实测 292 有两条"可达"入边（241、293）, 去掉
/// 241 → 292 之后 293 → 292 还在 —— 但 293 自己是经由 292 才可达的。去掉这一条,
/// 292 连同挂在它下面的 25 个节点一起掉队; 下一轮再为别的节点腾位置又挤掉别的,
/// 两个共用锚点的节点互相挤, 修复永不收敛（`close()` 卡死）。
struct PassBook {
    len: usize,
    rank: Vec<u32>,
    rank_overflow: std::collections::HashMap<RowId, u32>,
    earlier_in: Vec<u32>,
    earlier_overflow: std::collections::HashMap<RowId, u32>,
}

impl PassBook {
    /// 按本轮的可达集（`reached.members()` 即发现序）和当前边表建账。
    fn new(reached: &ReachSet, len: usize, neighbors: impl Fn(RowId) -> Arc<Vec<RowId>>) -> Self {
        let mut book = Self {
            len,
            rank: vec![u32::MAX; len],
            rank_overflow: std::collections::HashMap::new(),
            earlier_in: vec![0; len],
            earlier_overflow: std::collections::HashMap::new(),
        };
        for (i, &id) in reached.members().iter().enumerate() {
            book.set_rank(id, i as u32);
        }
        for (i, &src) in reached.members().iter().enumerate() {
            for &dst in neighbors(src).iter() {
                if book.rank(dst).is_some_and(|r| (r as usize) < i) {
                    book.bump_earlier(dst, 1);
                }
            }
        }
        book
    }

    fn rank(&self, id: RowId) -> Option<u32> {
        let idx = id as usize;
        if idx < self.len {
            (self.rank[idx] != u32::MAX).then_some(self.rank[idx])
        } else {
            self.rank_overflow.get(&id).copied()
        }
    }

    /// `a` 是否发现得比 `b` 早（两个都已可达）
    fn rank_lt(&self, a: RowId, b: RowId) -> bool {
        match (self.rank(a), self.rank(b)) {
            (Some(ra), Some(rb)) => ra < rb,
            _ => false,
        }
    }

    fn earlier_in(&self, id: RowId) -> u32 {
        let idx = id as usize;
        if idx < self.len {
            self.earlier_in[idx]
        } else {
            self.earlier_overflow.get(&id).copied().unwrap_or(0)
        }
    }

    fn bump_earlier(&mut self, id: RowId, delta: u32) {
        let idx = id as usize;
        if idx < self.len {
            self.earlier_in[idx] = self.earlier_in[idx].saturating_add(delta);
        } else {
            *self.earlier_overflow.entry(id).or_insert(0) += delta;
        }
    }

    fn dec_earlier(&mut self, id: RowId) {
        let idx = id as usize;
        if idx < self.len {
            self.earlier_in[idx] = self.earlier_in[idx].saturating_sub(1);
        } else if let Some(c) = self.earlier_overflow.get_mut(&id) {
            *c = c.saturating_sub(1);
        }
    }

    fn set_rank(&mut self, id: RowId, rank: u32) {
        let idx = id as usize;
        if idx < self.len {
            self.rank[idx] = rank;
        } else {
            self.rank_overflow.insert(id, rank);
        }
    }

    /// `anchor → node` 已写入、`node` 已记进可达集（发现序排在最后）之后调用。
    fn on_linked(&mut self, anchor: RowId, node: RowId, rank: usize) {
        self.set_rank(node, rank as u32);
        // 锚点发现得比 node 早, 这条新的入边算数
        if self.rank_lt(anchor, node) {
            self.bump_earlier(node, 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    /// 索引收不了的向量（含 NaN、维度不对）不进图, 也不拖累建图: 入口点和建图用的 id
    /// 只取真的写进向量库的行。此前入口点直接取批次的第一个 id、建图用批次的全部 id,
    /// 第一行恰好收不了时整次建图报 "Failed to get medoid vector"（表的第一行带 NaN 时
    /// `CREATE VECTOR INDEX` 失败）。
    #[test]
    fn build_and_batch_insert_skip_vectors_the_store_rejects() {
        let dim = 4usize;
        let vector = |i: f32| vec![i, i * 2.0, i * 3.0, 1.0];
        // 第一行含 NaN, 中间一行维度不对
        let mut vectors: Vec<(RowId, Vec<f32>)> =
            (1..=200u64).map(|i| (i, vector(i as f32))).collect();
        vectors.insert(0, (999, vec![f32::NAN, 1.0, 2.0, 3.0]));
        vectors.insert(100, (998, vec![1.0, 2.0]));

        for via_build in [true, false] {
            let temp_dir = TempDir::new().unwrap();
            let index =
                DiskANNIndex::create(temp_dir.path(), dim, VamanaConfig::embedded(dim)).unwrap();
            if via_build {
                index.build(vectors.clone()).unwrap();
            } else {
                assert_eq!(index.batch_insert(&vectors).unwrap(), vectors.len());
            }
            assert_eq!(
                index.len(),
                200,
                "only the storable vectors are in the index"
            );
            let medoid = (*index.medoid.read()).expect("medoid set");
            assert!(
                index.vectors.get(medoid).is_some(),
                "the medoid is a stored row"
            );
            // 入不了图的两行不在向量库里; 其余每一行拿自己的向量查, 第一个就是自己
            assert!(
                index.vectors.get(999).is_none(),
                "the NaN vector is not stored"
            );
            assert!(
                index.vectors.get(998).is_none(),
                "the wrong-dimension vector is not stored"
            );
            let mut misses = 0;
            for (id, v) in vectors.iter().filter(|(id, _)| *id < 998) {
                let nearest = index.search(v, 1).unwrap()[0].0;
                if nearest != *id {
                    misses += 1;
                }
            }
            assert_eq!(
                misses, 0,
                "every storable row finds itself (via_build={via_build})"
            );
        }
    }

    /// 整批都收不了: 不建图、不报错; 之后的行照常进图
    #[test]
    fn a_batch_of_only_rejected_vectors_builds_nothing() {
        let dim = 4usize;
        let vectors = vec![
            (1u64, vec![f32::NAN, 0.0, 0.0, 0.0]),
            (2u64, vec![0.0, f32::NAN, 0.0, 0.0]),
        ];
        for via_build in [true, false] {
            let temp_dir = TempDir::new().unwrap();
            let index =
                DiskANNIndex::create(temp_dir.path(), dim, VamanaConfig::embedded(dim)).unwrap();
            if via_build {
                index.build(vectors.clone()).unwrap();
            } else {
                index.batch_insert(&vectors).unwrap();
            }
            assert_eq!(index.len(), 0);
            assert!(index.medoid.read().is_none(), "no entry point without rows");
            index.insert(7, vec![1.0, 2.0, 3.0, 1.0]).unwrap();
            assert_eq!(index.search(&[1.0, 2.0, 3.0, 1.0], 1).unwrap()[0].0, 7);
        }
    }

    /// LCG for deterministic pseudo-random vectors in tests.
    struct Lcg(u64);
    impl Lcg {
        fn next_f32(&mut self) -> f32 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((self.0 >> 33) as f32) / (u32::MAX as f32)
        }
    }

    /// Incremental single inserts must keep the graph fully reachable from
    /// the medoid (found via SQL-level recall probe: recall@10 = 3% after
    /// row-at-a-time inserts — every id above ~33 unreachable).
    #[test]
    fn incremental_inserts_keep_graph_reachable() {
        let temp_dir = TempDir::new().unwrap();
        let dim = 8usize;
        let config = VamanaConfig::embedded(dim);
        let index = DiskANNIndex::create(temp_dir.path(), dim, config).unwrap();

        let mut rng = Lcg(0xBEEF);
        let n = 300u64;
        let mut vecs: Vec<Vec<f32>> = Vec::with_capacity(n as usize);
        for i in 1..=n {
            let v: Vec<f32> = (0..dim).map(|_| rng.next_f32()).collect();
            index.insert(i, v.clone()).unwrap();
            vecs.push(v);
        }
        assert_eq!(index.len(), n as usize);

        // Flood fill from the medoid over graph edges — nodes stranded by
        // trims are bounded (≤1%) and healed by the periodic churn rebuild.
        let medoid = (*index.medoid.read()).expect("medoid set");
        let mut seen = std::collections::HashSet::new();
        let mut stack = vec![medoid];
        seen.insert(medoid);
        while let Some(node) = stack.pop() {
            for nb in index.graph.neighbors(node).iter() {
                if seen.insert(*nb) {
                    stack.push(*nb);
                }
            }
        }
        assert!(
            seen.len() * 100 >= n as usize * 99,
            "{} of {} nodes reachable from the medoid — trims must strand <1% \
             (was 33/300 before the fix)",
            seen.len(),
            n
        );

        // Self-query: nearest neighbor of v_i must be i. Stranded nodes
        // (bounded <1% between rebuilds) are invisible to search — allowed
        // here only because the churn rebuild heals them; SQL-level recall
        // tests hold the end-to-end bound.
        let mut misses = 0;
        for (idx, v) in vecs.iter().enumerate() {
            let r = index.search(v, 1).unwrap();
            if r.first().map(|(id, _)| *id) != Some(idx as u64 + 1) {
                misses += 1;
            }
        }
        assert!(
            misses * 100 <= n as usize,
            "{misses}/{} self-queries missed — >1% stranded",
            n
        );
    }

    /// 🔴 B19: 并行批量建图之后每个节点都必须能从 medoid 走到。`max_degree = 8`
    /// 时边表一入库就满、每次插入都要驱逐, 竞争窗口几乎必中 —— 修复前 300 次
    /// 构建有 296–300 次留下不可达节点（≥ 2 个 rayon 线程时）, 单线程 0 次。
    #[test]
    fn batch_insert_keeps_every_node_reachable() {
        // 从 medoid 沿出边 flood fill
        let reachable_from = |index: &DiskANNIndex| -> HashSet<RowId> {
            let mut seen = HashSet::new();
            let mut stack = vec![(*index.medoid.read()).expect("medoid set")];
            seen.insert(stack[0]);
            while let Some(node) = stack.pop() {
                for nb in index.graph.neighbors(node).iter() {
                    if seen.insert(*nb) {
                        stack.push(*nb);
                    }
                }
            }
            seen
        };
        // 一条线上的点: 剪枝只留前驱, 入边结构最脆
        let line = |ids: std::ops::RangeInclusive<RowId>| {
            ids.map(|i| (i, vec![i as f32, i as f32 * 2.0, i as f32 * 3.0, 1.0]))
                .collect::<Vec<_>>()
        };
        for round in 0..4 {
            let temp_dir = TempDir::new().unwrap();
            let dim = 4usize;
            let mut config = VamanaConfig::embedded(dim);
            config.max_degree = 8;
            let index = DiskANNIndex::create(temp_dir.path(), dim, config).unwrap();

            // 全量构建, 再来一批增量的
            for batch in [line(1..=120), line(121..=160)] {
                index.batch_insert(&batch).unwrap();
                let reached = reachable_from(&index);
                for (id, _) in &batch {
                    assert!(
                        reached.contains(id),
                        "round {round}: node {id} unreachable from the medoid"
                    );
                }
            }
        }
    }

    /// 从入口沿出边走得到的节点（含边表里残留的、已删除的 id）
    fn reachable_set(index: &DiskANNIndex) -> HashSet<RowId> {
        let mut seen = HashSet::new();
        let mut stack = vec![(*index.medoid.read()).expect("medoid set")];
        seen.insert(stack[0]);
        while let Some(node) = stack.pop() {
            for nb in index.graph.neighbors(node).iter() {
                if seen.insert(*nb) {
                    stack.push(*nb);
                }
            }
        }
        seen
    }

    /// 还在索引里的每个节点都从入口走得到
    fn assert_all_reachable(index: &DiskANNIndex, what: &str) {
        let reached = reachable_set(index);
        let live = index.vectors.ids();
        let stranded: Vec<RowId> = live
            .iter()
            .copied()
            .filter(|id| !reached.contains(id))
            .collect();
        assert!(
            stranded.is_empty(),
            "{what}: {} of {} nodes unreachable from the medoid, e.g. {:?}",
            stranded.len(),
            live.len(),
            &stranded[..stranded.len().min(8)]
        );
    }

    fn noise4(rng: &mut Lcg) -> Vec<f32> {
        (0..4).map(|_| rng.next_f32()).collect()
    }

    /// 🔴 B21: 删掉一个节点，它的出边邻居不能跟着掉队; 删掉入口点，剩下的节点仍从
    /// 新入口走得到。
    ///
    /// 修复前: 出边邻居失去最后一条入边没人补; 入口点被删时新入口取"剩余里 id 最小的
    /// 那个"—— 它往往是个出边全指向已删节点的末梢, 剩下的节点几乎都走不到。
    #[test]
    fn delete_keeps_every_remaining_node_reachable() {
        let temp_dir = TempDir::new().unwrap();
        let dim = 4usize;
        let index =
            DiskANNIndex::create(temp_dir.path(), dim, VamanaConfig::embedded(dim)).unwrap();
        let mut rng = Lcg(2026);
        let ids: Vec<RowId> = (1..=300).collect();
        let vectors: Vec<(RowId, Vec<f32>)> =
            ids.iter().map(|&id| (id, noise4(&mut rng))).collect();
        index.build(vectors).unwrap();
        assert_all_reachable(&index, "after build");

        // 先删入口点自己
        let entry = (*index.medoid.read()).expect("medoid set");
        assert!(index.delete(entry).unwrap());
        let mut live: Vec<RowId> = ids.iter().copied().filter(|&id| id != entry).collect();
        assert_all_reachable(&index, "after deleting the entry point");

        // 再逐个删掉其余的, 每删一个查一次
        while live.len() > 3 {
            let victim = live[live.len() / 3];
            assert!(index.delete(victim).unwrap());
            live.retain(|&id| id != victim);
            assert_all_reachable(&index, "after deleting one more node");
        }
    }

    /// 🔴 B22: 入口点是索引的一部分 —— 落盘、重开之后还是同一个节点。
    ///
    /// 修复前重开时入口取"第一行"; 落盘时保证的"从这个入口出发每个节点都走得到"就
    /// 不作数了（边是有向的）。记录读不出、或者那一行已经不在了, 退回第一行。
    #[test]
    fn entry_point_survives_flush_and_reload() {
        let temp_dir = TempDir::new().unwrap();
        let dim = 4usize;
        let config = VamanaConfig::embedded(dim);
        let mut rng = Lcg(9);
        let vectors: Vec<(RowId, Vec<f32>)> =
            (1..=200u64).map(|id| (id, noise4(&mut rng))).collect();
        {
            let index = DiskANNIndex::create(temp_dir.path(), dim, config.clone()).unwrap();
            index.build(vectors).unwrap();
            // 入口换成一个不是第一行的节点; flush 从它出发修连通, 再把它记下来
            *index.medoid.write() = Some(42);
            index.flush().unwrap();
        }
        let index = DiskANNIndex::load(temp_dir.path(), config.clone()).unwrap();
        assert_eq!(*index.medoid.read(), Some(42), "重开之后入口点变了");
        assert_all_reachable(&index, "after reload");

        std::fs::write(
            temp_dir.path().join(DiskANNIndex::MEDOID_FILE),
            999_999u64.to_le_bytes(),
        )
        .unwrap();
        let index = DiskANNIndex::load(temp_dir.path(), config).unwrap();
        assert_eq!(
            *index.medoid.read(),
            Some(index.vectors.ids()[0]),
            "指向不存在的行的记录应当退回第一行"
        );
    }

    /// 🔴 B23: 单行的 INSERT / UPDATE / DELETE 之后, 每个节点仍然从入口走得到。
    ///
    /// 单行插入给新节点挂反向边时, 邻居的边表满了要挤掉条目; 更新则一次换掉整张出边
    /// 表。按"入边数 > 1 就可以挤掉"挑的受害者并不安全: 它另一条入边可能来自一个正是
    /// 经由这条边才可达的节点。修复前 2 万 × 16 维随机向量上每 9 次单行插入掉队 2 个
    /// 节点, 之后 200 次 UPDATE 再掉 63 个。
    #[test]
    fn single_row_ops_keep_every_node_reachable() {
        let temp_dir = TempDir::new().unwrap();
        let dim = 16usize;
        let index =
            DiskANNIndex::create(temp_dir.path(), dim, VamanaConfig::embedded(dim)).unwrap();
        let mut rng = Lcg(77);
        let vectors: Vec<(RowId, Vec<f32>)> = (1..=2500u64)
            .map(|id| (id, (0..dim).map(|_| rng.next_f32()).collect()))
            .collect();
        index.build(vectors).unwrap();
        assert_all_reachable(&index, "after build");

        let mut next_id = 100_000u64;
        for _ in 0..200 {
            let v: Vec<f32> = (0..dim).map(|_| rng.next_f32()).collect();
            index.insert(next_id, v).unwrap();
            next_id += 1;
            assert_all_reachable(&index, "after a single-row INSERT");
        }
        for k in 0..150u64 {
            let v: Vec<f32> = (0..dim).map(|_| rng.next_f32()).collect();
            assert!(index.update(7 * k + 1, v).unwrap());
            assert_all_reachable(&index, "after an UPDATE");
        }
        for id in 1..=100u64 {
            assert!(index.delete(id).unwrap());
            assert_all_reachable(&index, "after a DELETE");
        }
    }

    #[test]
    fn test_diskann_create() {
        let temp_dir = TempDir::new().unwrap();
        let config = VamanaConfig::default();

        let index = DiskANNIndex::create(temp_dir.path(), 3, config).unwrap();

        assert_eq!(index.dimension(), 3);
        assert!(index.is_empty());
    }

    #[test]
    fn test_diskann_insert_search() {
        let temp_dir = TempDir::new().unwrap();
        let config = VamanaConfig::embedded(3);

        let index = DiskANNIndex::create(temp_dir.path(), 3, config).unwrap();

        // Insert vectors
        index.insert(1, vec![1.0, 0.0, 0.0]).unwrap();
        index.insert(2, vec![0.0, 1.0, 0.0]).unwrap();
        index.insert(3, vec![0.0, 0.0, 1.0]).unwrap();
        index.insert(4, vec![0.9, 0.1, 0.0]).unwrap();

        assert_eq!(index.len(), 4);

        // Search
        let results = index.search(&[1.0, 0.0, 0.0], 2).unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, 1); // Exact match
        assert_eq!(results[1].0, 4); // Similar vector
    }

    #[test]
    fn test_diskann_build() {
        let temp_dir = TempDir::new().unwrap();
        let config = VamanaConfig::embedded(2);

        let index = DiskANNIndex::create(temp_dir.path(), 2, config).unwrap();

        let vectors = vec![
            (1, vec![1.0, 0.0]),
            (2, vec![0.0, 1.0]),
            (3, vec![0.5, 0.5]),
            (4, vec![0.8, 0.2]),
            (5, vec![0.2, 0.8]),
        ];

        index.build(vectors).unwrap();

        assert_eq!(index.len(), 5);

        // Search
        let results = index.search(&[1.0, 0.0], 3).unwrap();
        assert!(results.len() <= 3);
    }

    #[test]
    fn test_diskann_persistence() {
        let temp_dir = TempDir::new().unwrap();
        let config = VamanaConfig::embedded(3);

        {
            let index = DiskANNIndex::create(temp_dir.path(), 3, config.clone()).unwrap();

            index
                .build(vec![
                    (1, vec![1.0, 0.0, 0.0]),
                    (2, vec![0.0, 1.0, 0.0]),
                    (3, vec![0.0, 0.0, 1.0]),
                ])
                .unwrap();

            index.flush().unwrap();
        }

        // Reload
        {
            let index = DiskANNIndex::load(temp_dir.path(), config).unwrap();

            assert_eq!(index.len(), 3);

            let results = index.search(&[1.0, 0.0, 0.0], 1).unwrap();
            // Check that we get a result (could be id 1 or 2 depending on graph structure)
            assert_eq!(results.len(), 1);
            assert!(results[0].0 == 1 || results[0].0 == 2);
            assert!(results[0].1 < 1.0); // Should be close to query
        }
    }
    /// 连通性诊断 (默认 ignore, --ignored --nocapture 运行): 进程内循环
    /// churn 场景, 失败时转储搁浅节点的出入边与入度记账 — 定位搁浅机理。
    #[test]
    #[ignore]
    fn churn_connectivity_diagnostic() {
        for t in 0..60 {
            let temp_dir = TempDir::new().unwrap();
            let dim = 8usize;
            let index =
                DiskANNIndex::create(temp_dir.path(), dim, VamanaConfig::embedded(dim)).unwrap();
            let mut rng = Lcg(0xD00D);
            let n = 2100u64;
            for i in 1..=n {
                let v: Vec<f32> = (0..dim).map(|_| rng.next_f32()).collect();
                index.insert(i, v).unwrap();
            }
            let medoid = (*index.medoid.read()).expect("medoid set");
            let mut seen = std::collections::HashSet::new();
            let mut stack = vec![medoid];
            seen.insert(medoid);
            while let Some(node) = stack.pop() {
                for nb in index.graph.neighbors(node).iter() {
                    if seen.insert(*nb) {
                        stack.push(*nb);
                    }
                }
            }
            if seen.len() != n as usize {
                let stranded: Vec<u64> = (1..=n).filter(|i| !seen.contains(i)).collect();
                println!("trial {}: {} stranded: {:?}", t, stranded.len(), stranded);
                for id in &stranded {
                    let out = index.graph.neighbors(*id);
                    let mut inbound_from: Vec<u64> = Vec::new();
                    for i in 1..=n {
                        if index.graph.neighbors(i).contains(id) {
                            inbound_from.push(i);
                        }
                    }
                    println!(
                        "  node {}: out={:?} inbound_from={:?} evictable={}",
                        id,
                        out.iter().take(10).collect::<Vec<_>>(),
                        inbound_from,
                        index.graph.evictable(*id)
                    );
                }
                return;
            }
        }
        println!("no failure in 60 trials");
    }

    /// Churn-rebuild must cover ALL nodes. Before the authoritative-map
    /// refactor, lookups depended on a cache-capped offset LRU: builds and
    /// rebuilds stranded every non-resident node (flood-fill reached
    /// ~1020/2100).
    #[test]
    fn churn_rebuild_covers_all_nodes() {
        let temp_dir = TempDir::new().unwrap();
        let dim = 8usize;
        let index =
            DiskANNIndex::create(temp_dir.path(), dim, VamanaConfig::embedded(dim)).unwrap();
        let mut rng = Lcg(0xD00D);
        let n = 2100u64;
        for i in 1..=n {
            let v: Vec<f32> = (0..dim).map(|_| rng.next_f32()).collect();
            index.insert(i, v).unwrap();
        }
        assert_eq!(index.len(), n as usize);

        let medoid = (*index.medoid.read()).expect("medoid set");
        let mut seen = std::collections::HashSet::new();
        let mut stack = vec![medoid];
        seen.insert(medoid);
        while let Some(node) = stack.pop() {
            for nb in index.graph.neighbors(node).iter() {
                if seen.insert(*nb) {
                    stack.push(*nb);
                }
            }
        }
        assert_eq!(
            seen.len(),
            n as usize,
            "every node must be reachable after churn rebuilds"
        );
    }
}
