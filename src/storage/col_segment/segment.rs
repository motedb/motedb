use crate::storage::lsm::columnar::{
    ColumnTypeTag, ColumnarSSTable, FixedSegment, TextSegment, VectorSegment,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Instant;

/// Cached decoded column segment (text only — fixed columns use O(1) direct read).
enum CachedCol {
    /// 🔑 H1: Arc — the cache-hit path used to clone the FixedSegment
    /// (Owned(Vec<u8>) data = full column memcpy) on EVERY read; per-morsel
    /// readers made that ~8MB of copies per query at 1M rows.
    #[allow(dead_code)]
    Fixed(std::sync::Arc<FixedSegment>),
    Text(TextSegment),
    Vector(VectorSegment),
    /// (row_id, geometry) pairs — small (bincode per point), decoded once
    /// per segment. Point reads of a GEOMETRY column used to decode the
    /// whole column per row (0.5ms each on a 20K-row table).
    Spatial(Arc<Vec<(crate::types::RowId, crate::types::Geometry)>>),
    /// 🔁 VEC: 段列的批形态（M1 起 scan/agg 稳态复用 — Text 列的 Arc
    /// 构建只在首查发生）。
    Batch(std::sync::Arc<crate::storage::colbatch::ColumnVector>),
}

/// Max columns cached per segment. Each entry is O(rows) decoded data, so we
/// bound to avoid unbounded growth on wide tables with many point queries.
/// For typical 5-column schemas this caches all columns; for wide tables it
/// keeps the most-recently-used set.
const COL_CACHE_CAP: usize = 16;

/// Page size for the text offset window cache. Each page covers this many rows'
/// offset entries (4 bytes each). For PAGE_ROWS=512, a page is 512×4 = 2KB.
/// This keeps the cache tiny (~2KB per text column) while covering enough rows
/// for sequential point-query access patterns.
const TEXT_PAGE_ROWS: usize = 512;

/// A compact cache for text column point reads: stores a window of offset
/// entries (2KB) + a small string data page (8KB) instead of the full column
/// (~31MB for 2M rows). Designed for sequential PK point queries where
/// consecutive rows are accessed.
struct TextPageCache {
    /// (col_idx, page_idx) → offset entries for rows [page_idx*TEXT_PAGE_ROWS .. +TEXT_PAGE_ROWS+1]
    offset_pages: std::collections::VecDeque<(usize, usize, Vec<u32>)>,
    /// (col_idx) → string data bytes for the most recently accessed region
    string_pages: std::collections::VecDeque<(usize, Vec<u8>, u32)>, // (col, data, base_offset)
}

impl TextPageCache {
    fn new() -> Self {
        Self {
            offset_pages: std::collections::VecDeque::with_capacity(4),
            string_pages: std::collections::VecDeque::with_capacity(4),
        }
    }

    fn get_offsets(&self, col_idx: usize, page_idx: usize) -> Option<&[u32]> {
        for (ci, pi, offsets) in &self.offset_pages {
            if *ci == col_idx && *pi == page_idx {
                return Some(offsets);
            }
        }
        None
    }

    fn put_offsets(&mut self, col_idx: usize, page_idx: usize, offsets: Vec<u32>) {
        while self.offset_pages.len() >= 4 {
            self.offset_pages.pop_back();
        }
        self.offset_pages
            .retain(|(c, p, _)| !(*c == col_idx && *p == page_idx));
        self.offset_pages.push_front((col_idx, page_idx, offsets));
    }

    fn get_strings(&self, col_idx: usize) -> Option<(&[u8], u32)> {
        for (ci, data, base) in &self.string_pages {
            if *ci == col_idx {
                return Some((data, *base));
            }
        }
        None
    }

    fn clear(&mut self) {
        self.offset_pages.clear();
        self.string_pages.clear();
    }
}

/// A simple bounded LRU for column decode cache. Keeps memory bounded even
/// under adversarial access patterns.
struct BoundedColCache {
    entries: std::collections::VecDeque<(usize, CachedCol)>,
    /// Running total of decoded bytes held in `entries` (guarded by the same
    /// Mutex as `entries`). The per-entry count bound (COL_CACHE_CAP) limits
    /// width, not total bytes — this tracks bytes for the store-level budget.
    bytes: usize,
}

impl BoundedColCache {
    fn new() -> Self {
        Self {
            entries: std::collections::VecDeque::with_capacity(COL_CACHE_CAP),
            bytes: 0,
        }
    }

    #[allow(dead_code)]
    fn get(&mut self, col_idx: usize) -> Option<&CachedCol> {
        // Move to front (MRU).
        if let Some(pos) = self.entries.iter().position(|(k, _)| *k == col_idx) {
            if pos != 0 {
                if let Some(entry) = self.entries.remove(pos) {
                    self.entries.push_front(entry);
                }
            }
            return self.entries.front().map(|(_, v)| v);
        }
        None
    }

    fn insert(&mut self, col_idx: usize, val: CachedCol) {
        // Evict oldest if at capacity.
        while self.entries.len() >= COL_CACHE_CAP {
            if let Some((_, v)) = self.entries.pop_back() {
                self.bytes = self.bytes.saturating_sub(cached_col_bytes(&v));
            }
        }
        // Remove existing entry for this key (if any).
        self.entries.retain(|(k, v)| {
            if *k == col_idx {
                self.bytes = self.bytes.saturating_sub(cached_col_bytes(v));
                false
            } else {
                true
            }
        });
        self.bytes += cached_col_bytes(&val);
        self.entries.push_front((col_idx, val));
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }

    /// Total decoded bytes currently cached (for budget accounting).
    fn bytes(&self) -> usize {
        self.bytes
    }

    /// Read-only view of the cache entries (for the store's split budget
    /// accounting).
    fn entries(&self) -> impl Iterator<Item = &(usize, CachedCol)> {
        self.entries.iter()
    }
}

/// Decoded heap bytes of a cached column chunk.
fn cached_col_bytes(c: &CachedCol) -> usize {
    match c {
        CachedCol::Fixed(f) => f.heap_bytes(),
        CachedCol::Text(t) => t.heap_bytes(),
        CachedCol::Vector(v) => v.heap_bytes(),
        CachedCol::Spatial(gs) => gs.len() * 32 + 16,
        CachedCol::Batch(b) => b.heap_bytes(),
    }
}

/// Immutable columnar segment = a `ColumnarSSTable` plus bookkeeping metadata,
/// with a bounded lazy per-column decode cache. The cache avoids re-decompressing
/// a column segment on every `get_row` call — critical for PK point query latency.
/// Bounded to COL_CACHE_CAP entries so memory never grows unbounded.
pub struct Segment {
    /// Shared so merge cursors can hold a ref without cloning the SSTable.
    pub sst: Arc<ColumnarSSTable>,
    pub id: u64,
    pub row_count: usize,
    pub created_at: Instant,
    /// Bounded column decode cache: col_idx → decoded segment (max COL_CACHE_CAP).
    /// Used by SCAN paths (multiple rows from same column).
    col_cache: Mutex<BoundedColCache>,
    /// Page-level text cache for POINT QUERIES: stores small windows of offset
    /// entries + string data (~10KB total) instead of full column decode (~31MB).
    /// This keeps point-query peak RSS low while maintaining 6µs latency.
    text_page_cache: Mutex<TextPageCache>,
    /// Set once a merge was stopped because a value of this segment could not
    /// be read. Later merges skip this segment at once instead of walking the
    /// whole table again to fail at the same value. A reopen lifts it.
    merge_stop: std::sync::OnceLock<String>,
}

impl Segment {
    /// Remember why a merge that copied this segment was stopped.
    pub fn note_merge_stop(&self, reason: String) {
        let _ = self.merge_stop.set(reason);
    }

    /// Why a merge that copied this segment was stopped, if one was.
    pub fn merge_stop_reason(&self) -> Option<&str> {
        self.merge_stop.get().map(String::as_str)
    }

    /// Clear the column decode cache to free memory (call after bulk operations).
    pub fn clear_cache(&self) {
        self.col_cache.lock().clear();
        self.sst.clear_column_heads();
        // 🚀 Keep text_page_cache: it's tiny (~40KB/segment) and provides
        // critical cross-query locality for point queries. Clearing it on
        // every 4096th query (POINT_QUERY_EVICT_INTERVAL) caused text column
        // re-decode thrashing. Only clear on writes (clear_all_caches).
    }

    /// Clear ALL caches including text_page_cache (used on writes/compaction).
    pub fn clear_all_caches(&self) {
        self.col_cache.lock().clear();
        self.text_page_cache.lock().clear();
        self.sst.clear_column_heads();
    }

    /// Decoded bytes currently held in this segment's col_cache (excluding the
    /// tiny text_page_cache). Used by the store to enforce a total budget.
    pub fn cached_col_bytes(&self) -> usize {
        self.col_cache.lock().bytes() + self.sst.column_head_bytes()
    }

    /// (vector_bytes, other_bytes) split of the col_cache. The store enforces
    /// SEPARATE budgets: decoded VECTOR columns are the vector top-k hot path
    /// (streaming a 153MB column costs ~80ms/query vs ~6ms cached) and get a
    /// larger budget; text/fixed decodes stream cheaply and stay tight.
    pub fn cached_bytes_split(&self) -> (usize, usize) {
        let cache = self.col_cache.lock();
        let mut vec_b = 0usize;
        let mut other_b = 0usize;
        for (_, c) in cache.entries() {
            let b = cached_col_bytes(c);
            if matches!(c, CachedCol::Vector(_)) {
                vec_b += b;
            } else {
                other_b += b;
            }
        }
        (vec_b, other_b)
    }

    /// Diagnostic: (col_cache, file_data, keys_data, fence) heap bytes.
    pub fn debug_resident_bytes(&self) -> (usize, usize, usize, usize) {
        let (fd, keys, fence) = self.sst.debug_resident_bytes();
        (self.cached_col_bytes(), fd, keys, fence)
    }

    /// Read a fixed-width column, using the cross-query col_cache.
    /// On cache miss, decodes and caches the column segment. On hit,
    /// returns the cached FixedSegment (zero allocation, zero decode).
    /// 🔁 VEC M0: 段列整列读为 [`ColumnVector`]（零 `Value` 物化）。
    ///
    /// - Integer/Timestamp/Float: `FixedSegment` raw 切片直接拷贝（M1 起
    ///   聚合/谓词可在切片上自动向量化）；
    /// - Bool: 1 字节/行 → 位图；
    /// - Text: `get_str` 批量切 `Arc<str>`（文本本质需要每串一次分配）；
    /// - Tensor/Spatial: 逐行 `Value` fallback（knn 保持现有 `&[f32]` SIMD
    ///   路径，不走本 API）。
    ///
    /// 类型不匹配/压缩损坏返回 `None`（调用方回退行式路径）。
    pub fn read_column_batch(
        &self,
        col_idx: usize,
        ct: &crate::types::ColumnType,
    ) -> Option<std::sync::Arc<crate::storage::colbatch::ColumnVector>> {
        {
            let mut cache = self.col_cache.lock();
            if let Some(CachedCol::Batch(b)) = cache.get(col_idx) {
                return Some(std::sync::Arc::clone(b));
            }
        }
        let built = self.build_column_batch(col_idx, ct)?;
        let arc = std::sync::Arc::new(built);
        self.col_cache
            .lock()
            .insert(col_idx, CachedCol::Batch(std::sync::Arc::clone(&arc)));
        Some(arc)
    }

    /// 🔁 VEC: 段内 row 顺序的 composite key 列表 (跨段 newest-wins 去重用)。
    /// 🔑 先 load_full_keys — 未加载时 key() 回退 fence 估计 (全段同值,
    /// dedup 曾把 100 行折叠成 1)。
    pub fn keys(&self) -> Vec<u64> {
        let _ = self.sst.load_full_keys();
        (0..self.row_count)
            .map(|i| self.sst.row_map.key_opt(i).unwrap_or(0))
            .collect()
    }

    /// 🔁 VEC: 段内行是否被墓碑标记。
    pub fn is_row_deleted(&self, i: usize) -> bool {
        self.sst.row_map.is_deleted(i)
    }

    /// 🔁 VEC: 段内是否存在任何墓碑。
    pub fn has_any_deleted(&self) -> bool {
        self.sst.row_map.has_any_deleted()
    }

    /// 🔁 VEC: 批的**活行** selection — 剔除墓碑行（DELETE tombstone flush
    /// 进段后 deleted 位图标记; read_column_batch 的列数据仍含占位 —
    /// 调用方必须与本 selection 相交, 否则已删行被计入 (M1 差分:
    /// DELETE 后 COUNT 多 1)。None = 全部行有效（无删除, 快路径）。
    pub fn live_row_selection(&self) -> Option<crate::storage::colbatch::SelectionVec> {
        if !self.sst.row_map.has_any_deleted() {
            return None;
        }
        let n = self.row_count;
        let mut sel = crate::storage::colbatch::SelectionVec::with_capacity(n);
        for i in 0..n {
            if !self.sst.row_map.is_deleted(i) {
                sel.push(i as u32);
            }
        }
        Some(sel)
    }

    fn build_column_batch(
        &self,
        col_idx: usize,
        ct: &crate::types::ColumnType,
    ) -> Option<crate::storage::colbatch::ColumnVector> {
        use crate::storage::colbatch::{ColData, ColumnVector, ValidityBitmap};
        use crate::types::ColumnType;
        let n = self.row_count;
        match ct {
            ColumnType::Integer | ColumnType::Timestamp | ColumnType::Date => {
                let seg = self.sst.read_fixed_i64_lenient(col_idx).ok()?;
                let valid = ValidityBitmap::from_null_bytes(seg.null_bitmap_bytes(), n);
                Some(ColumnVector::from_i64_slice(seg.raw_i64_slice(), valid))
            }
            ColumnType::Float => {
                let seg = self.sst.read_fixed_i64_lenient(col_idx).ok()?;
                let valid = ValidityBitmap::from_null_bytes(seg.null_bitmap_bytes(), n);
                Some(ColumnVector::from_f64_slice(
                    seg.raw_f64_typed_slice(),
                    valid,
                ))
            }
            ColumnType::Boolean => {
                let seg = self.sst.read_fixed_i64_lenient(col_idx).ok()?;
                let valid = ValidityBitmap::from_null_bytes(seg.null_bitmap_bytes(), n);
                let bytes = seg.raw_f64_slice(); // 即 data 字节（Bool 1B/行）
                let mut bits = vec![0u64; n.div_ceil(64)];
                for (i, &b) in bytes.iter().take(n).enumerate() {
                    if b != 0 {
                        bits[i / 64] |= 1u64 << (i % 64);
                    }
                }
                Some(ColumnVector {
                    data: ColData::Bool(bits),
                    valid,
                })
            }
            ColumnType::Text => {
                let ts = self.sst.read_text(col_idx).ok()?;
                let mut valid = ValidityBitmap::with_capacity(n);
                let mut buf: Vec<std::sync::Arc<str>> = Vec::with_capacity(n);
                for i in 0..n {
                    match ts.get_str(i) {
                        Some(s) => {
                            buf.push(std::sync::Arc::from(s));
                            valid.push(true);
                        }
                        None => {
                            buf.push(std::sync::Arc::from(""));
                            valid.push(false);
                        }
                    }
                }
                Some(ColumnVector {
                    data: ColData::Utf8(buf),
                    valid,
                })
            }
            ColumnType::Blob => {
                let ts = self.sst.read_binary(col_idx).ok()?;
                let mut valid = ValidityBitmap::with_capacity(n);
                let mut vals: Vec<crate::types::Value> = Vec::with_capacity(n);
                for i in 0..n {
                    match ts.get_bytes(i) {
                        Some(b) => {
                            vals.push(crate::types::Value::Blob(crate::types::ArcBytes::new(
                                b.to_vec(),
                            )));
                            valid.push(true);
                        }
                        None => {
                            vals.push(crate::types::Value::Null);
                            valid.push(false);
                        }
                    }
                }
                Some(ColumnVector {
                    data: ColData::Values(vals),
                    valid,
                })
            }
            ColumnType::Tensor(_) | ColumnType::Spatial => {
                let mut cv = ColumnVector::with_type_capacity(ct, n);
                for i in 0..n {
                    let v = self.read_var_value_at(col_idx, i);
                    if !cv.push_value(&v) {
                        return None;
                    }
                }
                Some(cv)
            }
        }
    }

    pub fn read_fixed_cached(&self, col_idx: usize) -> Option<FixedSegment> {
        // Arc inside the cache → this clone is a pointer bump + FixedSegment
        // shallow copy (num_rows + enum ptrs), NOT a column memcpy.
        Some((*self.read_fixed_cached_arc(col_idx)?).clone())
    }

    /// 🚀 H1: Arc-sharing variant for parallel kernels (morsels share one
    /// decode instead of each cloning the column bytes).
    pub fn read_fixed_cached_arc(&self, col_idx: usize) -> Option<std::sync::Arc<FixedSegment>> {
        {
            let mut cache = self.col_cache.lock();
            if let Some(CachedCol::Fixed(f)) = cache.get(col_idx) {
                return Some(std::sync::Arc::clone(f));
            }
        }
        // 0.18.8: the lenient form — a block that is not what was written takes
        // the rows in it, not the whole column. A caller that copies values
        // onward asks `CachedCol::is_unreadable` before it trusts a NULL.
        let seg = std::sync::Arc::new(self.sst.read_fixed_i64_lenient(col_idx).ok()?);
        self.col_cache
            .lock()
            .insert(col_idx, CachedCol::Fixed(std::sync::Arc::clone(&seg)));
        Some(seg)
    }

    /// Read a text column, using the cross-query col_cache.
    /// On cache miss, decodes and caches. On hit, returns cached TextSegment.
    pub fn read_text_cached(&self, col_idx: usize) -> Option<TextSegment> {
        {
            let mut cache = self.col_cache.lock();
            if let Some(CachedCol::Text(t)) = cache.get(col_idx) {
                return Some(t.clone());
            }
        }
        let seg = self.sst.read_text(col_idx).ok()?;
        self.col_cache
            .lock()
            .insert(col_idx, CachedCol::Text(seg.clone()));
        Some(seg)
    }

    /// Read a spatial column through the cross-query col_cache. A column
    /// that cannot be read is `None`.
    pub fn read_spatial_cached(
        &self,
        col_idx: usize,
    ) -> Option<Arc<Vec<(crate::types::RowId, crate::types::Geometry)>>> {
        self.try_read_spatial_cached(col_idx).ok()
    }

    /// [`Self::read_spatial_cached`] for a caller that must not mistake an
    /// unreadable column for an empty one.
    pub fn try_read_spatial_cached(
        &self,
        col_idx: usize,
    ) -> crate::Result<Arc<Vec<(crate::types::RowId, crate::types::Geometry)>>> {
        {
            let mut cache = self.col_cache.lock();
            if let Some(CachedCol::Spatial(gs)) = cache.get(col_idx) {
                return Ok(Arc::clone(gs));
            }
        }
        let gs = Arc::new(self.sst.try_read_spatial(col_idx)?);
        self.col_cache
            .lock()
            .insert(col_idx, CachedCol::Spatial(Arc::clone(&gs)));
        Ok(gs)
    }

    /// The decoded vector column if it is already in the col_cache (no I/O,
    /// no decode, no insertion).
    pub fn cached_vectors(&self, col_idx: usize) -> Option<VectorSegment> {
        let mut cache = self.col_cache.lock();
        match cache.get(col_idx) {
            Some(CachedCol::Vector(v)) => Some(v.clone()),
            _ => None,
        }
    }

    /// Read a vector column as an aligned, decoded `VectorSegment`, using the
    /// cross-query col_cache (so repeated kNN scans don't re-read and
    /// re-decode the column; the store's byte budget bounds what stays).
    pub fn read_vectors_cached(&self, col_idx: usize) -> Option<VectorSegment> {
        {
            let mut cache = self.col_cache.lock();
            if let Some(CachedCol::Vector(v)) = cache.get(col_idx) {
                return Some(v.clone());
            }
        }
        let seg = self.sst.read_vector_segment(col_idx).ok()?;
        self.col_cache
            .lock()
            .insert(col_idx, CachedCol::Vector(seg.clone()));
        Some(seg)
    }

    /// Release mmap pages from RSS via MADV_DONTNEED. The OS will re-fault
    /// pages on next access. Call after bulk reads (e.g. compaction) to keep
    /// peak RSS low on memory-constrained embedded devices.
    pub fn release_pages(&self) {
        self.sst.release_pages();
    }

    /// Hint sequential read-ahead (MADV_SEQUENTIAL). Call before compaction/
    /// merge so the kernel prefetches pages, reducing page-fault stalls.
    pub fn advise_sequential(&self) {
        self.sst.advise_sequential();
    }

    pub fn open(path: &std::path::Path, id: u64) -> crate::Result<Self> {
        let sst = ColumnarSSTable::open(path)?;
        let row_count = sst.num_rows;
        Ok(Self {
            sst: Arc::new(sst),
            id,
            row_count,
            created_at: Instant::now(),
            col_cache: Mutex::new(BoundedColCache::new()),
            text_page_cache: Mutex::new(TextPageCache::new()),
            merge_stop: std::sync::OnceLock::new(),
        })
    }

    /// Get a row by composite key. For fixed-width columns, uses O(1) direct
    /// byte read (no full-column decode). For text columns, uses O(1)
    /// `read_text_at` on point queries (single-row), avoiding the O(N)
    /// full-column decode that dominates point query latency at scale.
    pub fn get_row_cached(
        &self,
        key: u64,
        col_types: &[crate::types::ColumnType],
    ) -> Option<Vec<crate::types::Value>> {
        // Find row index via sparse fence index, then decode.
        let idx = self.sst.find_row_by_key(key)?;
        if self.sst.row_map.is_deleted(idx) {
            return None;
        }
        Some(self.decode_row_at(idx, col_types, true))
    }

    /// Decode a row at a known index — skips the fence-index lookup.
    /// Used by store.get() which already found the index via find_row_by_key,
    /// avoiding a duplicate binary search + key block read (~2-3µs saved).
    /// Caller MUST verify the row is not deleted before calling this.
    /// Single-column point read at a RESOLVED row index (C1): decodes ONLY
    /// column `ci` — fixed tags via the O(1) direct byte read (falling back to
    /// the cached full-column decode for Snappy segments, exactly like
    /// decode_row_at), text via the paged window read, vector/spatial via the
    /// bounded per-row read. A value that cannot be read is NULL.
    ///
    /// 🔑 decode_row_at enumerates the PASSED type slice (`ci` = slice index),
    /// so slicing one type reads column 0 — projected point reads of any
    /// later column got the WRONG column (or Null) before this existed.
    pub fn read_column_at_idx(
        &self,
        idx: usize,
        ci: usize,
        ct: &crate::types::ColumnType,
    ) -> crate::types::Value {
        self.read_column_at_idx_with(idx, ci, ct, false)
            .unwrap_or(crate::types::Value::Null)
    }

    /// [`Self::read_column_at_idx`] for a caller that copies the value onward
    /// (a segment merge): a value whose bytes cannot be read is an error, so
    /// that the merge stops instead of writing NULL over real data.
    pub fn try_read_column_at_idx(
        &self,
        idx: usize,
        ci: usize,
        ct: &crate::types::ColumnType,
    ) -> crate::Result<crate::types::Value> {
        self.read_column_at_idx_with(idx, ci, ct, true)
    }

    /// [`Self::read_column_at_idx`] for the number itself: the `i64` of the
    /// fixed-width column `ci` at `idx`, with no `Value` built for it — the
    /// same reads, a lookup by an integer primary key checks its row by this
    /// number, and a `Value` for it cost a fifth of the point read. `None`:
    /// NULL, a value of another type, a column the segment does not have, or
    /// bytes that cannot be read.
    pub fn read_i64_at_idx(
        &self,
        idx: usize,
        ci: usize,
        ct: &crate::types::ColumnType,
    ) -> Option<i64> {
        use crate::types::Value;
        if !matches!(self.sst.column_tags.get(ci), Some(t) if t.is_fixed()) {
            return match self.read_column_at_idx(idx, ci, ct) {
                Value::Integer(v) => Some(v),
                _ => None,
            };
        }
        match self.sst.read_fixed_i64_at(ci, idx) {
            Ok(stored) => stored,
            Err(_) => {
                let cached = CachedCol::Fixed(self.read_fixed_cached_arc(ci)?);
                match decode_cached_value(&cached, idx, ct) {
                    Value::Integer(v) => Some(v),
                    _ => None,
                }
            }
        }
    }

    /// Both forms of the single-column read. They differ in a fixed-width
    /// column that is not stored plain (point reads cannot read it by
    /// offset): it is decoded whole, the lenient way — 🔴 0.18.8, a block
    /// that is not what was written takes the rows whose bytes lie in it,
    /// not the whole column. The lenient read hands those rows out as NULL;
    /// the strict one refuses them. (Until now the lenient read stood on the
    /// strict decode, so such a column read NULL for every row until a scan
    /// had put the lenient decode in the cache.)
    fn read_column_at_idx_with(
        &self,
        idx: usize,
        ci: usize,
        ct: &crate::types::ColumnType,
        strict: bool,
    ) -> crate::Result<crate::types::Value> {
        use crate::types::Value;
        let unreadable = |what: &str| {
            crate::StorageError::InvalidData(format!("column {ci} cannot be read: {what}"))
        };
        let tag = self.sst.column_tags.get(ci).copied();

        if matches!(tag, Some(t) if t.is_fixed()) {
            match self.sst.read_fixed_i64_at(ci, idx) {
                Ok(Some(v)) => {
                    let mut out = Vec::with_capacity(1);
                    push_fixed_value(&mut out, v, ct);
                    return Ok(out.pop().unwrap_or(Value::Null));
                }
                Ok(None) => return Ok(Value::Null),
                Err(_) => {} // compressed segment — cached full-column decode
            }
            let Some(seg) = self.read_fixed_cached_arc(ci) else {
                let why = self
                    .sst
                    .damage_reason()
                    .unwrap_or("its bytes cannot be decoded")
                    .to_string();
                return Err(unreadable(&why));
            };
            if strict && seg.is_unreadable(idx) {
                return Err(unreadable("its bytes are not what was written"));
            }
            let cached = CachedCol::Fixed(seg);
            return Ok(decode_cached_value(&cached, idx, ct));
        }

        if matches!(tag, Some(ColumnTypeTag::Text)) {
            let s = self.read_text_paged(ci, idx)?;
            return Ok(s.map(|s| Value::Text(s.into())).unwrap_or(Value::Null));
        }

        // 🔒 BLOB: full-column decode + verbatim byte slice (no page-level
        // path, no col_cache — payloads can be large and caching them would
        // break the query memory budget; blob point reads are rare).
        if matches!(tag, Some(ColumnTypeTag::Blob)) {
            let t = self
                .sst
                .read_binary(ci)
                .map_err(|e| unreadable(&e.to_string()))?;
            if t.is_unreadable(idx) {
                return Err(unreadable("its offsets do not line up with its bytes"));
            }
            return Ok(t
                .get_bytes(idx)
                .map(|b| Value::Blob(crate::types::ArcBytes::new(b.to_vec())))
                .unwrap_or(Value::Null));
        }

        if matches!(
            tag,
            Some(ColumnTypeTag::Vector) | Some(ColumnTypeTag::Spatial)
        ) || matches!(
            ct,
            crate::types::ColumnType::Tensor(_) | crate::types::ColumnType::Spatial
        ) {
            return self.try_read_var_value_at(ci, idx);
        }

        Ok(Value::Null)
    }

    pub fn get_row_at_idx(
        &self,
        idx: usize,
        col_types: &[crate::types::ColumnType],
    ) -> Vec<crate::types::Value> {
        self.decode_row_at(idx, col_types, true)
    }

    /// [`Self::get_row_at_idx`] for a caller that copies the row onward — a
    /// scan that feeds `INSERT … SELECT`, an index build, an UPDATE's new
    /// version. Every column goes through
    /// [`Self::try_read_column_at_idx`]: a value that cannot be read is an
    /// error, never a NULL that would be taken for the old value.
    pub fn try_get_row_at_idx(
        &self,
        idx: usize,
        col_types: &[crate::types::ColumnType],
    ) -> crate::Result<Vec<crate::types::Value>> {
        col_types
            .iter()
            .enumerate()
            .map(|(ci, ct)| {
                self.try_read_column_at_idx(idx, ci, ct)
                    .map_err(|e| self.unreadable_row_error(ci, &e.to_string()))
            })
            .collect()
    }

    /// A strict row read failed: name the segment file — that is what the
    /// operator has to look at.
    fn unreadable_row_error(&self, ci: usize, what: &str) -> crate::StorageError {
        crate::StorageError::Corruption(format!(
            "segment {:010}.sst: column {ci} cannot be read: {what}",
            self.id
        ))
    }

    /// 整列缓存视图下的行读取器（见 [`CachedRowReader`]）。
    pub fn cached_row_reader<'a>(
        &'a self,
        col_types: &'a [crate::types::ColumnType],
    ) -> CachedRowReader<'a> {
        CachedRowReader::new(self, col_types)
    }

    /// Get a row for scan paths: text columns use the bounded col_cache (full
    /// column decode once, reused across rows). This is faster than per-row
    /// `read_text_at` when scanning many rows from the same segment.
    pub fn get_row_for_scan(
        &self,
        key: u64,
        col_types: &[crate::types::ColumnType],
    ) -> Option<Vec<crate::types::Value>> {
        self.get_row_inner(key, col_types, false)
    }

    fn get_row_inner(
        &self,
        key: u64,
        col_types: &[crate::types::ColumnType],
        point_query: bool,
    ) -> Option<Vec<crate::types::Value>> {
        // Find row index via sparse fence index (O(1) memory).
        let idx = self.sst.find_row_by_key(key)?;
        if self.sst.row_map.is_deleted(idx) {
            return None;
        }
        Some(self.decode_row_at(idx, col_types, point_query))
    }

    /// Decode all columns of a row at a known index. No fence-index lookup.
    fn decode_row_at(
        &self,
        idx: usize,
        col_types: &[crate::types::ColumnType],
        point_query: bool,
    ) -> Vec<crate::types::Value> {
        use crate::types::Value;

        let mut row = Vec::with_capacity(col_types.len());
        for (ci, ct) in col_types.iter().enumerate() {
            let tag = self.sst.column_tags.get(ci).copied();

            if matches!(tag, Some(t) if t.is_fixed()) {
                // Try O(1) direct byte read first. For uncompressed segments
                // (flag=0) this succeeds without touching the rest of the column.
                // For Snappy-compressed segments (flag=1) it falls back to a
                // full-column decode — so we cache the decoded column in col_cache
                // to avoid re-decompressing on every point query.
                match self.sst.read_fixed_i64_at(ci, idx) {
                    Ok(Some(v)) => {
                        push_fixed_value(&mut row, v, ct);
                        continue;
                    }
                    Ok(None) => {
                        row.push(Value::Null);
                        continue;
                    }
                    Err(_) => {
                        // Compressed segment or read error — fall through to
                        // cached full-column decode below.
                    }
                }
                // Cached full-column decode (same path as scan).
                {
                    let mut cache = self.col_cache.lock();
                    if let Some(cached) = cache.get(ci) {
                        row.push(decode_cached_value(cached, idx, ct));
                        continue;
                    }
                }
                if let Ok(seg) = self.sst.read_fixed_i64_lenient(ci) {
                    let cached = CachedCol::Fixed(std::sync::Arc::new(seg));
                    row.push(decode_cached_value(&cached, idx, ct));
                    self.col_cache.lock().insert(ci, cached);
                } else {
                    row.push(Value::Null);
                }
                continue;
            }

            // Text column.
            if matches!(tag, Some(ColumnTypeTag::Text)) {
                if point_query {
                    // 🚀 Page-level cache: read a small window of offsets
                    // (2KB for 512 rows) + string data via a single batch
                    // read, instead of caching the entire text column (~31MB).
                    // This keeps peak RSS low (<5MB per text column) while
                    // serving sequential point queries at 6µs latency.
                    let val = self.read_text_paged(ci, idx).unwrap_or(None);
                    match val {
                        Some(s) => row.push(Value::Text(s.into())),
                        None => row.push(Value::Null),
                    }
                    continue;
                }
                // Scan path: use col_cache (full-column decode, reused).
                {
                    let mut cache = self.col_cache.lock();
                    if let Some(cached) = cache.get(ci) {
                        row.push(decode_cached_value(cached, idx, ct));
                        continue;
                    }
                }
                let decoded = self.sst.read_text(ci).ok().map(CachedCol::Text);
                if let Some(d) = decoded {
                    row.push(decode_cached_value(&d, idx, ct));
                    self.col_cache.lock().insert(ci, d);
                } else {
                    row.push(Value::Null);
                }
                continue;
            }

            // Vector / Spatial: bounded per-row read. These used to fall
            // through to the "unknown type" arm below, so every point lookup
            // and ORDER BY … LIMIT materialization returned NULL for flushed
            // embeddings while full scans (read_vectors) were correct.
            if matches!(
                tag,
                Some(ColumnTypeTag::Vector) | Some(ColumnTypeTag::Spatial)
            ) {
                row.push(self.read_var_value_at(ci, idx));
                continue;
            }

            // 🔖 BLOB: same layout as Text. Scan path shares the col_cache
            // (decode once per column); no page-level path — blob point
            // reads are rare and payloads don't deserve paged caching.
            if matches!(tag, Some(ColumnTypeTag::Blob)) {
                {
                    let mut cache = self.col_cache.lock();
                    if let Some(cached) = cache.get(ci) {
                        row.push(decode_cached_value(cached, idx, ct));
                        continue;
                    }
                }
                let decoded = self.sst.read_binary(ci).ok().map(CachedCol::Text);
                if let Some(d) = decoded {
                    row.push(decode_cached_value(&d, idx, ct));
                    self.col_cache.lock().insert(ci, d);
                } else {
                    row.push(Value::Null);
                }
                continue;
            }

            // Unknown column type.
            row.push(Value::Null);
        }
        row
    }

    /// Point-read one Vector or Spatial cell — the variable-width column
    /// kinds that have no per-column decoded cache (a whole vector column is
    /// far larger than the handful of rows a point path needs). Any other
    /// column kind or a NULL cell yields `Value::Null`, so does a read
    /// failure.
    pub fn read_var_value_at(&self, ci: usize, row_idx: usize) -> crate::types::Value {
        self.try_read_var_value_at(ci, row_idx)
            .unwrap_or(crate::types::Value::Null)
    }

    /// [`Self::read_var_value_at`] for a caller that copies the value onward
    /// (a segment merge): a cell whose column cannot be read is an error.
    pub fn try_read_var_value_at(
        &self,
        ci: usize,
        row_idx: usize,
    ) -> crate::Result<crate::types::Value> {
        use crate::types::Value;
        match self.sst.column_tags.get(ci).copied() {
            Some(ColumnTypeTag::Vector) => match self.sst.read_vector_at(ci, row_idx) {
                Ok(Some(v)) => Ok(Value::Vector(crate::types::ArcVec::new(v))),
                Ok(None) => Ok(Value::Null),
                // Compressed segment: decode the column once into the
                // budgeted col_cache rather than per row (10 point reads of
                // a Snappy'd 8MB column cost 20ms otherwise).
                Err(_) => {
                    let vs = self.read_vectors_cached(ci).ok_or_else(|| {
                        crate::StorageError::InvalidData(format!(
                            "the vector column {ci} cannot be read"
                        ))
                    })?;
                    Ok(vs
                        .row(row_idx)
                        .map(|r| Value::Vector(crate::types::ArcVec::new(r.to_vec())))
                        .unwrap_or(Value::Null))
                }
            },
            Some(ColumnTypeTag::Spatial) => {
                // 🔴 row_map.key() falls back to the fence estimate until the
                // segment's key array is loaded — the first key of the row's
                // fence block, i.e. ANOTHER row's key. A point read right
                // after a flush / reopen then looked up that row's geometry
                // instead: `WHERE id = 2` returned row 1's point, and an
                // UPDATE of any other column wrote that point back for good.
                self.sst.load_full_keys()?;
                let row_id = (self.sst.row_map.key(row_idx) & 0xFFFF_FFFF) as crate::types::RowId;
                // 🔴 0.18.7: 二分。这一列按行序存（`read_spatial` 逐行 push, 跳过 NULL
                // 与墓碑）; 段里的行按 key 升序, 同一张表的 key 高 32 位相同 ⇒ row_id
                // 升序。此前 `iter().find` 每读一格都从列头线性找: 逐行读一列是 O(n²)。
                // 合并走的就是这条路 —— 合并两个 32,000 行的段的 checkpoint: 空间列
                // 3.3 s, 同样行数的文本列 0.17 s（debug 实测, 0.18.6）; 行数翻倍, 时间
                // 翻近四倍。50 万个点、10 个段的表上 checkpoint 4.0 s → 0.2 s（release）。
                // 流式扫描、空间索引回填改成逐行读段之后也落在这里（同一张表 48 s /
                // 65 s → 78 ms / 954 ms, release）。回归: test_spatial_column_read_semantics。
                let gs = self.try_read_spatial_cached(ci)?;
                Ok(gs
                    .binary_search_by_key(&row_id, |(rid, _)| *rid)
                    .ok()
                    .map(|pos| Value::Spatial(Box::new(gs[pos].1.clone())))
                    .unwrap_or(Value::Null))
            }
            _ => Ok(Value::Null),
        }
    }

    /// Read a text value using page-level caching. Reads a small window of
    /// offset entries (covering TEXT_PAGE_ROWS rows around `row_idx`) and the
    /// corresponding string data, caching both for subsequent point queries.
    /// Memory per text column: ~10KB (vs ~31MB for full-column cache).
    ///
    /// `Ok(None)` is a NULL cell. A cell whose bytes cannot be read is an
    /// `Err`: a caller that copies the value onward (a segment merge) must not
    /// take it for NULL.
    fn read_text_paged(&self, col_idx: usize, row_idx: usize) -> crate::Result<Option<String>> {
        let unreadable = |what: &str| {
            crate::StorageError::InvalidData(format!(
                "the text column {col_idx} cannot be read: {what}"
            ))
        };
        let entry = self
            .sst
            .column_index
            .get(col_idx)
            .ok_or_else(|| unreadable("it is not in the segment"))?;
        let num_rows = self.sst.num_rows;
        let null_bytes = num_rows.div_ceil(8);

        // The flag byte (with the null bitmap, kept for a lazily loaded file)
        // says whether the page-level reader may read raw offsets here.
        let head = self
            .sst
            .column_head(col_idx)
            .map_err(|e| unreadable(&e.to_string()))?;
        let flag = head.flag();
        // 🔑 ANY compressed format (flag ≥ 1: Snappy=1, zstd=2, page-zstd=3)
        // can't serve raw-offset page reads — the bytes at these offsets are
        // compressed. The old code only checked flag == 1, so compact mode
        // (flag=3) point queries read zstd bytes as layout offsets and
        // silently returned "" / NULL / garbage strings.
        if flag >= 1 {
            // Compressed text — fall back to full-column cache.
            {
                let mut cache = self.col_cache.lock();
                if let Some(cached) = cache.get(col_idx) {
                    return match cached {
                        CachedCol::Text(t) if t.is_unreadable(row_idx) => {
                            Err(unreadable("its offsets do not line up with its bytes"))
                        }
                        CachedCol::Text(t) => Ok(t.get_str(row_idx).map(|s| s.to_string())),
                        _ => Err(unreadable("the column cache holds another kind of column")),
                    };
                }
            }
            let t = self
                .sst
                .read_text(col_idx)
                .map_err(|e| unreadable(&e.to_string()))?;
            let result = if t.is_unreadable(row_idx) {
                Err(unreadable("its offsets do not line up with its bytes"))
            } else {
                Ok(t.get_str(row_idx).map(|s| s.to_string()))
            };
            self.col_cache.lock().insert(col_idx, CachedCol::Text(t));
            return result;
        }

        // Uncompressed text — use page-level cache (file layout below).
        // File layout: [flag:1B][null_bitmap][offsets (num_rows+1)×4][strings]
        let data_base = entry.offset as usize + 1; // skip flag
        let offsets_region = data_base + null_bytes;
        let strings_region = offsets_region + (num_rows + 1) * 4;
        // 🔴 0.18.7: 偏移和字符串只能落在本列自己的条目里。此前只按整个文件划界,
        // 短了一截的列读到的是邻列的字节。
        let seg_end = entry.offset as usize + entry.size as usize;
        if strings_region > seg_end {
            return Err(unreadable("it holds fewer bytes than its rows need"));
        }
        // 🔴 0.18.8: 这一对偏移只有整张表核对过才可信 —— 单看一对, 说不出它指的是不是
        // 别的行的字节。此前偏移倒着走的行在这里读成空串, 指到字节区外面的是 NULL。
        let layout = self
            .sst
            .text_layout(col_idx)
            .map_err(|e| unreadable(&e.to_string()))?;
        if layout.is_unreadable(row_idx) {
            return Err(unreadable("its offsets do not line up with its bytes"));
        }

        match head.null_at(row_idx) {
            None => {
                return Err(unreadable(
                    "the null bit of the row is not what was written",
                ))
            }
            Some(true) => return Ok(None), // NULL
            Some(false) => {}
        }

        // Read the offset pair for this row (start, end) — 8 bytes.
        let off_pos = offsets_region + row_idx * 4;
        let (start, end) = if !self.sst.file_data.is_empty() {
            if off_pos + 8 > seg_end {
                return Err(unreadable("its offsets lie outside the column"));
            }
            let s = u32::from_le_bytes(self.sst.file_data[off_pos..off_pos + 4].try_into().unwrap())
                as usize;
            let e = u32::from_le_bytes(
                self.sst.file_data[off_pos + 4..off_pos + 8]
                    .try_into()
                    .unwrap(),
            ) as usize;
            (s, e)
        } else {
            // Check page cache for this row's offset window.
            let page_idx = row_idx / TEXT_PAGE_ROWS;
            {
                let cache = self.text_page_cache.lock();
                if let Some(offsets) = cache.get_offsets(col_idx, page_idx) {
                    let local_idx = row_idx - page_idx * TEXT_PAGE_ROWS;
                    if local_idx + 1 < offsets.len() {
                        let start = offsets[local_idx] as usize;
                        let end = offsets[local_idx + 1] as usize;
                        // Try string page cache.
                        if let Some((sdata, sbase)) = cache.get_strings(col_idx) {
                            if start >= sbase as usize && end <= sbase as usize + sdata.len() {
                                let bytes = &sdata[start - sbase as usize..end - sbase as usize];
                                return Ok(Some(String::from_utf8_lossy(bytes).into_owned()));
                            }
                        }
                        // Read string from file directly.
                        let str_pos = strings_region + start;
                        let len = end.saturating_sub(start);
                        if len == 0 {
                            return Ok(Some(String::new()));
                        }
                        if str_pos + len > seg_end {
                            return Err(unreadable("a value lies outside the column"));
                        }
                        // Sanity check against CORRUPTION, not length: a value
                        // can never be longer than its whole column region.
                        // (The old `len > 65536 → None` guard rejected every
                        // legitimate >64KB TEXT on the point-query path — the
                        // value silently became NULL after a flush.)
                        if len > entry.size as usize {
                            return Err(unreadable("a value is longer than the column"));
                        }
                        let mut str_buf = vec![0u8; len];
                        if self.sst.read_raw(str_pos, &mut str_buf).is_ok() {
                            return Ok(Some(String::from_utf8_lossy(&str_buf).into_owned()));
                        }
                        return Err(unreadable("a value cannot be read"));
                    }
                }
            }
            // Cache miss — read the offset window for this page.
            let window_start = page_idx * TEXT_PAGE_ROWS;
            let window_end = (window_start + TEXT_PAGE_ROWS + 1).min(num_rows + 1);
            let window_count = window_end - window_start;
            let buf_start = offsets_region + window_start * 4;
            let mut off_buf = vec![0u8; window_count * 4];
            if self.sst.read_raw(buf_start, &mut off_buf).is_err() {
                // Fallback: read just this row's offset pair.
                let mut buf8 = [0u8; 8];
                if self.sst.read_raw(off_pos, &mut buf8).is_err() {
                    return Err(unreadable("its offsets cannot be read"));
                }
                let s = u32::from_le_bytes([buf8[0], buf8[1], buf8[2], buf8[3]]) as usize;
                let e = u32::from_le_bytes([buf8[4], buf8[5], buf8[6], buf8[7]]) as usize;
                (s, e)
            } else {
                let offsets: Vec<u32> = off_buf
                    .chunks_exact(4)
                    .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                    .collect();
                let local_idx = row_idx - window_start;
                let start = offsets.get(local_idx).copied().unwrap_or(0) as usize;
                let end = offsets.get(local_idx + 1).copied().unwrap_or(0) as usize;
                // Cache the offset window.
                self.text_page_cache
                    .lock()
                    .put_offsets(col_idx, page_idx, offsets);
                (start, end)
            }
        };

        // Read string bytes.
        let len = end.saturating_sub(start);
        if len == 0 {
            return Ok(Some(String::new()));
        }
        // Sanity check against CORRUPTION, not length (see the matched guard
        // above): cap at the column region size, not an arbitrary 64KB.
        if len > entry.size as usize {
            return Err(unreadable("a value is longer than the column"));
        }
        let str_pos = strings_region + start;
        if str_pos + len > seg_end {
            return Err(unreadable("a value lies outside the column"));
        }
        if !self.sst.file_data.is_empty() {
            if let Some(bytes) = self.sst.file_data.get(str_pos..str_pos + len) {
                return Ok(Some(String::from_utf8_lossy(bytes).into_owned()));
            }
            return Err(unreadable("a value is outside the file"));
        }
        let mut str_buf = vec![0u8; len];
        if self.sst.read_raw(str_pos, &mut str_buf).is_ok() {
            return Ok(Some(String::from_utf8_lossy(&str_buf).into_owned()));
        }
        Err(unreadable("a value cannot be read"))
    }
}

/// Push a decoded fixed-width value into a row based on the column type.
fn push_fixed_value(row: &mut Vec<crate::types::Value>, v: i64, ct: &crate::types::ColumnType) {
    use crate::types::{ColumnType, Value};
    match ct {
        ColumnType::Integer => row.push(Value::Integer(v)),
        ColumnType::Float => row.push(Value::Float(f64::from_bits(v as u64))),
        ColumnType::Boolean => row.push(Value::Bool(v != 0)),
        ColumnType::Timestamp => {
            row.push(Value::Timestamp(crate::types::Timestamp::from_micros(v)))
        }
        ColumnType::Date => row.push(Value::Date(crate::types::Date::from_days(v as i32))),
        _ => row.push(Value::Null),
    }
}

impl CachedCol {
    /// 0.18.8: this row of the decoded column cannot be read — it is NULL in
    /// the column, and a caller that copies values onward refuses it.
    pub(crate) fn is_unreadable(&self, idx: usize) -> bool {
        match self {
            CachedCol::Fixed(f) => f.is_unreadable(idx),
            CachedCol::Text(t) => t.is_unreadable(idx),
            _ => false,
        }
    }

    fn unreadable_why(&self) -> String {
        match self {
            CachedCol::Fixed(_) => "its bytes are not what was written".to_string(),
            CachedCol::Text(_) => {
                "its offsets do not line up with its bytes, or its bytes are not what was \
                 written"
                    .to_string()
            }
            _ => "it cannot be read as written".to_string(),
        }
    }
}

fn decode_cached_value(
    cached: &CachedCol,
    idx: usize,
    ct: &crate::types::ColumnType,
) -> crate::types::Value {
    use crate::types::{ColumnType, Value};
    match (cached, ct) {
        // 🔑 VEC 批缓存变体: 点查的缓存解码路径曾只认 Fixed/Text —
        // vec SELECT 后 col_cache 里是 Batch, 点查 (WHERE id=?) 对每个
        // 列落到 catch-all Value::Null (UPDATE 旧行全 NULL → "id cannot
        // be null", 默认开后 test_no_bloat 抓出)。
        (CachedCol::Batch(b), _) => match b.get(idx) {
            Value::Integer(m) if matches!(ct, ColumnType::Timestamp) => {
                Value::Timestamp(crate::types::Timestamp::from_micros(m))
            }
            Value::Integer(m) if matches!(ct, ColumnType::Date) => {
                Value::Date(crate::types::Date::from_days(m as i32))
            }
            v => v,
        },
        (CachedCol::Fixed(f), ColumnType::Integer) => {
            f.get_i64(idx).map(Value::Integer).unwrap_or(Value::Null)
        }
        (CachedCol::Fixed(f), ColumnType::Date) => f
            .get_i64(idx)
            .map(|d| Value::Date(crate::types::Date::from_days(d as i32)))
            .unwrap_or(Value::Null),
        (CachedCol::Fixed(f), ColumnType::Float) => {
            f.get_f64(idx).map(Value::Float).unwrap_or(Value::Null)
        }
        (CachedCol::Fixed(f), ColumnType::Boolean) => {
            f.get_bool(idx).map(Value::Bool).unwrap_or(Value::Null)
        }
        (CachedCol::Fixed(f), ColumnType::Timestamp) => f
            .get_i64(idx)
            .map(|v| Value::Timestamp(crate::types::Timestamp::from_micros(v)))
            .unwrap_or(Value::Null),
        (CachedCol::Text(t), ColumnType::Text) => t
            .get_str(idx)
            .map(|s| Value::Text(s.into()))
            .unwrap_or(Value::Null),
        // 🔖 BLOB columns cache as Text segments (same byte layout); decode
        // verbatim bytes — no UTF-8 lossy conversion.
        (CachedCol::Text(t), ColumnType::Blob) => t
            .get_bytes(idx)
            .map(|b| Value::Blob(crate::types::ArcBytes::new(b.to_vec())))
            .unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

/// 按行号读整行的扫描视图: 定长 / 文本 / BLOB 列走整列缓存（`col_cache`，
/// 跨查询复用），每行只有内存读取。
///
/// 🔑 与 `Segment::get_row_at_idx` 的分工: 那个是给点查询用的 —— 定长列每个
/// 值一次 pread、文本列逐行分页读盘，逐行扫描时约 3µs/行。这里建立读取器
/// 要把各列整列读出来解码（句柄每段只取一次 —— 每行去取会把文本列的句柄
/// 整个拷贝一遍），所以只在"已经访问了不少行还没凑够"时才值得切过来
/// （`col_segment_general_scan` 的混合策略）。向量 / 空间列仍逐行读。
pub struct CachedRowReader<'a> {
    seg: &'a Segment,
    col_types: &'a [crate::types::ColumnType],
    /// 每列的缓存句柄; 向量 / 空间 / 段里没有的列是 None。
    cols: Vec<Option<CachedCol>>,
}

impl<'a> CachedRowReader<'a> {
    fn new(seg: &'a Segment, col_types: &'a [crate::types::ColumnType]) -> Self {
        let cols = cached_cols(seg, col_types);
        Self {
            seg,
            col_types,
            cols,
        }
    }

    pub fn row(&self, idx: usize) -> Vec<crate::types::Value> {
        decode_row_cached(self.seg, &self.cols, self.col_types, idx)
    }
}

/// 每列的整列缓存句柄; 向量 / 空间 / 段里没有的列是 None。
fn cached_cols(seg: &Segment, col_types: &[crate::types::ColumnType]) -> Vec<Option<CachedCol>> {
    (0..col_types.len())
        .map(|ci| {
            let tag = seg.sst.column_tags.get(ci).copied();
            if matches!(tag, Some(t) if t.is_fixed()) {
                seg.read_fixed_cached_arc(ci).map(CachedCol::Fixed)
            } else if matches!(tag, Some(ColumnTypeTag::Text | ColumnTypeTag::Blob)) {
                seg.read_text_cached(ci).map(CachedCol::Text)
            } else {
                None
            }
        })
        .collect()
}

/// 按 [`cached_cols`] 的句柄解码一整行; 没有句柄的列（向量 / 空间）逐行读。
fn decode_row_cached(
    seg: &Segment,
    cols: &[Option<CachedCol>],
    col_types: &[crate::types::ColumnType],
    idx: usize,
) -> Vec<crate::types::Value> {
    use crate::types::Value;
    let mut row = Vec::with_capacity(col_types.len());
    for (ci, ct) in col_types.iter().enumerate() {
        let v = match cols.get(ci) {
            Some(Some(cached)) => decode_cached_value(cached, idx, ct),
            _ => {
                let tag = seg.sst.column_tags.get(ci).copied();
                if matches!(
                    tag,
                    Some(ColumnTypeTag::Vector) | Some(ColumnTypeTag::Spatial)
                ) || matches!(
                    ct,
                    crate::types::ColumnType::Tensor(_) | crate::types::ColumnType::Spatial
                ) {
                    seg.read_var_value_at(ci, idx)
                } else {
                    Value::Null
                }
            }
        };
        row.push(v);
    }
    row
}

/// [`CachedRowReader`] 的可存放形式: 段由 `Arc` 持有, 可以放进迭代器里逐行往下走
/// （`MoteDB::scan_table_rows_streaming` 按段读多段的表）。
///
/// 两种读法。[`OwnedRowReader::new`] 与 [`CachedRowReader::row`] 相同: 读不出来的值是
/// NULL —— 给只读的 SELECT 用, 一个坏值不让整张表查不了。
///
/// 🔴 0.18.8: [`OwnedRowReader::new_strict`] 给"读了要往下写"的调用方
/// （`MoteDB::scan_table_rows_streaming_strict`）: UPDATE 的新版本、建索引、导出。此前它们
/// 也拿 NULL: 一列解不开, 每一行的这一列都是 NULL, 调用方照样往下走, 把 NULL 写回了表、
/// 写进了索引和导出文件。现在解不开的列、文本列里偏移对不上的行、读不出来的向量 / 空间值
/// 都是错误。
pub(crate) struct OwnedRowReader {
    seg: Arc<Segment>,
    col_types: Vec<crate::types::ColumnType>,
    cols: Vec<Option<CachedCol>>,
    /// 严格的形式: 段里有的某一列整列解不开的原因; 段里没有的列（加列之前的段）是
    /// NULL, 不在此列。宽松的形式不用它。
    undecodable: Vec<Option<String>>,
}

impl OwnedRowReader {
    pub(crate) fn new(seg: Arc<Segment>, col_types: Vec<crate::types::ColumnType>) -> Self {
        let cols = cached_cols(&seg, &col_types);
        Self {
            seg,
            col_types,
            cols,
            undecodable: Vec::new(),
        }
    }

    pub(crate) fn row(&self, idx: usize) -> Vec<crate::types::Value> {
        decode_row_cached(&self.seg, &self.cols, &self.col_types, idx)
    }

    pub(crate) fn new_strict(seg: Arc<Segment>, col_types: Vec<crate::types::ColumnType>) -> Self {
        let cols = cached_cols(&seg, &col_types);
        let mut undecodable = vec![None; col_types.len()];
        for ci in 0..col_types.len() {
            if cols[ci].is_some() {
                continue;
            }
            let Some(&tag) = seg.sst.column_tags.get(ci) else {
                continue; // a column added after this segment was written: NULL is its value
            };
            // 向量 / 空间列逐行读, 不在这里。
            undecodable[ci] = if tag.is_fixed() {
                seg.sst.read_fixed_i64(ci).err()
            } else if matches!(tag, ColumnTypeTag::Text | ColumnTypeTag::Blob) {
                seg.sst.read_text_strict(ci).err()
            } else {
                None
            }
            .map(|e| e.to_string());
        }
        Self {
            seg,
            col_types,
            cols,
            undecodable,
        }
    }

    pub(crate) fn try_row(&self, idx: usize) -> crate::Result<Vec<crate::types::Value>> {
        let unreadable = |ci: usize, what: &str| self.seg.unreadable_row_error(ci, what);
        let mut row = Vec::with_capacity(self.col_types.len());
        for (ci, ct) in self.col_types.iter().enumerate() {
            if let Some(Some(err)) = self.undecodable.get(ci) {
                return Err(unreadable(ci, err));
            }
            match self.cols.get(ci) {
                // The cached handles only exist for columns that decoded; a
                // text column that decoded may still hold unreadable rows.
                Some(Some(cached)) => {
                    // 0.18.8: the cache holds the lenient form — text rows
                    // whose offsets do not line up, rows whose bytes are not
                    // what was written.
                    if cached.is_unreadable(idx) {
                        return Err(unreadable(ci, &cached.unreadable_why()));
                    }
                    row.push(decode_cached_value(cached, idx, ct));
                }
                // Vector / spatial (read per row), and a column this segment
                // predates (NULL is its value).
                _ => row.push(self.seg.try_read_column_at_idx(idx, ci, ct)?),
            }
        }
        Ok(row)
    }
}
