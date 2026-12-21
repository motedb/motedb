//! Timestamp Index Operations
//!
//! Extracted from database_legacy.rs
//! Provides timestamp range query and index rebuild functionality

use crate::types::RowId;
use crate::Result;

use crate::database::core::MoteDB;

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

/// 🔑 P1 lazy-file layout wrapper around the timestamp B-tree index
/// (`indexes/timestamp.idx`).
///
/// The on-disk file materializes on the first WRITE-path use (row indexing,
/// recovery insert, rebuild). Read-only paths (range query, stats, flush,
/// checkpoint rebuild) treat an uninitialized index as empty — uninitialized
/// ⟺ no row with a Timestamp column value was ever inserted in any run, so
/// they have nothing to read. Databases without TIMESTAMP columns never
/// create the file or the `indexes/` directory.
#[derive(Clone)]
pub(crate) struct LazyTsIndex {
    path: PathBuf,
    inner: Arc<OnceLock<Arc<parking_lot::RwLock<crate::index::btree::BTree>>>>,
}

impl LazyTsIndex {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self {
            path,
            inner: Arc::new(OnceLock::new()),
        }
    }

    /// Get or create the index handle. First call materializes the on-disk
    /// file (`BTree::with_config` creates parent directories).
    pub(crate) fn ensure(&self) -> Result<Arc<parking_lot::RwLock<crate::index::btree::BTree>>> {
        if let Some(idx) = self.inner.get() {
            return Ok(Arc::clone(idx));
        }
        let idx = Arc::new(parking_lot::RwLock::new(
            crate::index::btree::BTree::with_config(
                self.path.clone(),
                crate::index::btree::BTreeConfig {
                    unique_keys: false, // Allow duplicate timestamps
                    allow_updates: true,
                    ..Default::default()
                },
            )?,
        ));
        // Lost a concurrent init race: discard ours and hand out the winner.
        let _ = self.inner.set(idx);
        Ok(Arc::clone(
            self.inner.get().expect("initialized above or by winner"),
        ))
    }

    /// Access without initializing: `None` when the index was never
    /// materialized in this process run (and, invariantly, holds no data).
    pub(crate) fn get_if_init(
        &self,
    ) -> Option<Arc<parking_lot::RwLock<crate::index::btree::BTree>>> {
        self.inner.get().cloned()
    }
}

/// Query performance profile
#[derive(Debug, Clone)]
pub struct QueryProfile {
    pub index_time_us: u64,
    pub memtable_time_us: u64,
    pub memtable_load_us: u64,
    pub memtable_scan_us: u64,
    pub memtable_size: usize,
    pub merge_time_us: u64,
    pub total_time_us: u64,
    pub index_results: usize,
    pub memtable_results: usize,
    pub total_results: usize,
}

/// MemTable scan profile
#[derive(Debug, Clone)]
pub struct MemTableScanProfile {
    pub load_time_us: u64,
    pub scan_time_us: u64,
    pub total_time_us: u64,
    pub memtable_size: usize,
    pub matched_results: usize,
}

impl MoteDB {
    /// Rebuild timestamp index from LSM storage (incremental, range-scan optimized)
    ///
    /// Uses LSM range scan instead of N point lookups — O(SSTable_count) instead of O(N).
    /// Only processes entries with timestamp > max_indexed_ts.
    pub fn rebuild_timestamp_index(&self) -> Result<()> {
        use std::time::Instant;
        let start = Instant::now();

        // P1 lazy fast path: when NO registered table has a TIMESTAMP column,
        // there is nothing to index ever — skip the scan without touching the
        // lazy index file (a TIMESTAMP-free database must not materialize
        // indexes/ at checkpoint).
        //
        // NOTE: the "index initialized" check is NOT sufficient here —
        // runtime inserts index rows as they land (index_row_timestamp), so
        // an uninitialized index can still have indexable rows in segments
        // written by paths that skip it (e.g. legacy bulk loads).
        let any_ts_table = self.table_registry.list_tables()?.iter().any(|t| {
            self.table_registry
                .get_table(t)
                .map(|s| {
                    s.columns
                        .iter()
                        .any(|c| matches!(c.col_type, crate::types::ColumnType::Timestamp))
                })
                .unwrap_or(false)
        });
        if !any_ts_table {
            return Ok(());
        }

        // Get max indexed timestamp to avoid reprocessing (0 when the lazy
        // index was never materialized — full scan indexes everything).
        let ts_handle = self.timestamp_index.get_if_init();
        // 🔴 0.18.7: 要补进索引的最小时间戳。索引文件已经在（哪怕它现在是空的）就只补
        // 比它里面最大的那个更新的; 从来没建过就全部补。此前两种情况都写成 `> max`，
        // 没建过时 `max` 取 0，恰好等于纪元（0 微秒）的行被漏掉。
        let min_ts_to_index: u64 = match &ts_handle {
            Some(idx) => idx.read().max_key()?.unwrap_or(0).saturating_add(1),
            None => 0,
        };

        // Every live row of every table (one pass per table).
        let mut entries_to_index = Vec::new();
        for table_name in self.table_registry.list_tables()? {
            for (ts_micros, row_id) in self.live_timestamp_entries(&table_name)? {
                if ts_micros >= min_ts_to_index {
                    entries_to_index.push((ts_micros, row_id));
                }
            }
        }

        // Batch insert into index (materializes the lazy file on first entries)
        let count = entries_to_index.len();
        if count > 0 {
            let ts_idx = self.timestamp_index.ensure()?;
            let mut ts_index = ts_idx.write();
            for (timestamp, row_id) in entries_to_index {
                ts_index.insert(timestamp, row_id)?;
            }
            debug_log!(
                "[rebuild_timestamp_index] Added {} entries in {:?}",
                count,
                start.elapsed()
            );
        }

        Ok(())
    }

    /// `(timestamp key, row id)` of every live row of `table_name` that has a
    /// Timestamp value — the table's entries in the timestamp index, read from
    /// the rows themselves.
    pub(crate) fn live_timestamp_entries(&self, table_name: &str) -> Result<Vec<(u64, RowId)>> {
        let schema = match self.table_registry.get_table(table_name) {
            Ok(s) => s,
            Err(_) => return Ok(Vec::new()),
        };
        let Some(ts_pos) = schema
            .columns
            .iter()
            .position(|c| matches!(c.col_type, crate::types::ColumnType::Timestamp))
        else {
            return Ok(Vec::new());
        };
        let mut entries = Vec::new();

        // 🔴 0.18.7: ColSegmentStore 的表按段读时间列（每个 key 取最新版本、跳过
        // 墓碑）。此前重建只认 `columnar_sstables` 里"整张表一段"的那份旧视图，
        // 多段的表落到下面的 LSM 扫描上 —— 而列存表的行不在 LSM 里。时间索引文件
        // 丢了（或者坏了）之后重开再 checkpoint，多段的列存表一行也重建不出来，
        // `query_timestamp_range` 此后一直查不到它们。
        // 表的存储是按需建立的（重开之后还没有语句碰过它时, 登记表里没有它的条目）:
        // 这里取不到就按盘上的段建一个, 不合并。
        if let Ok(store) = self.get_or_create_col_segment_store(table_name, &[]) {
            let _ = store.flush_buffer();
            let col = schema.columns[ts_pos].position;
            for (key, row) in store.scan_projected_filtered(None, &[col], &|_| true) {
                if let Some(crate::types::Value::Timestamp(ts)) = row.first() {
                    entries.push((ts.as_micros_u64(), (key & 0xFFFFFFFF) as RowId));
                }
            }
            return Ok(entries);
        }

        // 🚀 Columnar fast path: read timestamps directly from FixedSegment
        if let Some(col_sst) = self.columnar_sstables.get(table_name) {
            let col_def = &schema.columns[ts_pos];
            if let Ok(seg) = col_sst.read_fixed_i64(col_def.position) {
                col_sst.load_full_keys()?;
                for i in 0..col_sst.num_rows {
                    if col_sst.row_map.is_deleted(i) {
                        continue;
                    }
                    if let Some(ts_micros) = seg.get_i64(i) {
                        let row_id = (col_sst.row_map.key(i) & 0xFFFFFFFF) as RowId;
                        entries.push((ts_micros as u64, row_id));
                    }
                }
            }
            return Ok(entries);
        }

        // Fallback: LSM scan
        let prefix = self.compute_table_prefix(table_name);
        let start_key = prefix << 32;
        let end_key = (prefix + 1) << 32;
        let scan_iter = match self.lsm_engine.scan_range_streaming(start_key, end_key) {
            Ok(iter) => iter,
            Err(_) => return Ok(entries),
        };
        // 🔑 Schema-aware decode: decode_any decodes every fixed column
        // as Integer, so Timestamp values never matched and raw-format
        // rows were silently skipped from the index.
        let col_types = schema.col_types().to_vec();
        for result in scan_iter {
            let (composite_key, value) = match result {
                Ok(r) => r,
                Err(_) => continue,
            };
            let data_bytes: Vec<u8> = match &value.data {
                crate::storage::lsm::ValueData::Inline(bytes) => bytes.to_vec(),
                crate::storage::lsm::ValueData::Blob(blob_ref) => {
                    match self.lsm_engine.resolve_blob(blob_ref) {
                        Ok(data) => data,
                        Err(_) => continue,
                    }
                }
            };
            if let Ok(row) = crate::storage::row_format::decode(&data_bytes, &col_types) {
                if let Some(crate::types::Value::Timestamp(ts)) = row.get(ts_pos) {
                    entries.push((ts.as_micros_u64(), (composite_key & 0xFFFFFFFF) as RowId));
                }
            }
        }
        Ok(entries)
    }

    /// The tables with a TIMESTAMP column — the tables the timestamp index
    /// has entries of.
    pub(crate) fn timestamp_tables(&self) -> Vec<String> {
        self.table_registry
            .list_tables()
            .unwrap_or_default()
            .into_iter()
            .filter(|t| {
                self.table_registry
                    .get_table(t)
                    .map(|s| {
                        s.columns
                            .iter()
                            .any(|c| matches!(c.col_type, crate::types::ColumnType::Timestamp))
                    })
                    .unwrap_or(false)
            })
            .collect()
    }

    /// Whether one of `tables` holds a live row under `row_id` whose
    /// timestamp key is `ts_key` — whether the index entry `(ts_key, row_id)`
    /// still stands for a row.
    fn timestamp_entry_live_in(&self, ts_key: u64, row_id: RowId, tables: &[String]) -> bool {
        tables.iter().any(|table| {
            matches!(
                self.get_table_row(table, row_id),
                Ok(Some(ref row)) if row
                    .iter()
                    .find_map(|v| match v {
                        crate::types::Value::Timestamp(ts) => Some(ts.as_micros_u64()),
                        _ => None,
                    })
                    == Some(ts_key)
            )
        })
    }

    /// 🔴 0.18.8: take the timestamp entries out of the index that no table
    /// holds a row for. The index is the database's, keyed by row id alone:
    /// a DELETE takes its row's entry out, but rows that left another way —
    /// segments given up by `FORGET MISSING SEGMENTS` — left theirs, and
    /// `query_timestamp_range` went on answering with their row ids. After a
    /// reopen those ids are handed out again, and the entries answered for
    /// the new rows.
    ///
    /// Every entry is asked of the tables, so this is called only when the
    /// database is whole — a row in a segment that cannot be read is not a
    /// dead one. Returns how many entries were taken out.
    pub(crate) fn purge_dead_timestamp_entries(&self) -> Result<usize> {
        let Some(idx) = self.timestamp_index.get_if_init() else {
            return Ok(0);
        };
        let tables = self.timestamp_tables();
        let mut dead: Vec<(u64, RowId)> = Vec::new();
        idx.read().for_each_entry(&mut |ts_key, row_id| {
            if !self.timestamp_entry_live_in(ts_key, row_id, &tables) {
                dead.push((ts_key, row_id));
            }
        })?;
        if dead.is_empty() {
            return Ok(0);
        }
        let mut index = idx.write();
        for (ts_key, row_id) in &dead {
            index.remove_entry(*ts_key, *row_id)?;
        }
        Ok(dead.len())
    }

    /// 🔴 0.18.8: the entries of a table that is being dropped — `entries`
    /// are its rows', read before the drop ([`Self::live_timestamp_entries`]).
    /// One that still stands for a row of another table (`other_tables` hold
    /// the remaining tables with a TIMESTAMP column) stays.
    pub(crate) fn drop_timestamp_entries(
        &self,
        entries: Vec<(u64, RowId)>,
        other_tables: &[String],
    ) -> Result<usize> {
        let Some(idx) = self.timestamp_index.get_if_init() else {
            return Ok(0);
        };
        let mut removed = 0usize;
        let mut index = idx.write();
        for (ts_key, row_id) in entries {
            if !other_tables.is_empty()
                && self.timestamp_entry_live_in(ts_key, row_id, other_tables)
            {
                continue;
            }
            if index.remove_entry(ts_key, row_id)? {
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// Query by timestamp range
    ///
    /// # Example
    /// ```ignore
    /// let row_ids = db.query_timestamp_range(1000, 2000)?;
    /// ```
    pub fn query_timestamp_range(&self, start: i64, end: i64) -> Result<Vec<RowId>> {
        ensure_open!(self);
        self.query_timestamp_range_inner(start, end, None)
            .map(|(ids, _)| ids)
    }

    /// Query by timestamp range with a limit (stops scanning early)
    pub fn query_timestamp_range_with_limit(
        &self,
        start: i64,
        end: i64,
        limit: usize,
    ) -> Result<Vec<RowId>> {
        ensure_open!(self);
        self.query_timestamp_range_inner(start, end, Some(limit))
            .map(|(ids, _)| ids)
    }

    /// Query by timestamp range with performance profiling
    pub fn query_timestamp_range_with_profile(
        &self,
        start: i64,
        end: i64,
    ) -> Result<(Vec<RowId>, QueryProfile)> {
        ensure_open!(self);
        self.query_timestamp_range_inner(start, end, None)
    }

    /// Inner implementation shared by range query variants
    fn query_timestamp_range_inner(
        &self,
        start: i64,
        end: i64,
        limit: Option<usize>,
    ) -> Result<(Vec<RowId>, QueryProfile)> {
        let total_start = std::time::Instant::now();

        // 1. Query from persisted index (flushed data). P1 lazy: an
        // uninitialized index holds no rows — query without materializing.
        let index_start = std::time::Instant::now();
        // 🔴 索引的键是非负的微秒（`Timestamp::as_micros_u64` 把纪元之前的时间戳一律记在
        // 0 上）。此前两端直接 `as u64`: 起点为负时变成一个比终点还大的无符号数, 索引里
        // 什么也查不到 —— `query_timestamp_range(i64::MIN, i64::MAX)` 这个"全部"的写法
        // 返回 0 行, 任何横跨纪元的范围也是。现在:
        //   - 两端夹到 0 以上再查;
        //   - 范围里含着纪元（0 这个键）时, 记在 0 上的那些候选行逐个取回、按真实的
        //     时间戳核对 —— 纪元之前的时间戳在索引里分不出先后, 也和恰好等于 0 的分不开,
        //     不核对就会把范围之外的行也算进来。
        let lo = start.max(0) as u64;
        let hi = end.max(0) as u64;
        let mut index_results: Vec<(u64, RowId)> = if start > end {
            Vec::new()
        } else {
            match self.timestamp_index.get_if_init() {
                None => Vec::new(),
                Some(idx) => {
                    let guard = idx.read();
                    if start >= 0 {
                        match limit {
                            Some(lim) => guard.range_with_limit(&lo, &hi, lim)?,
                            None => guard.range(&lo, &hi)?,
                        }
                    } else {
                        // 记在 0 上的全部取出来核对; 之后的键照常按范围取
                        let mut out = guard.range(&0, &0)?;
                        if hi >= 1 {
                            match limit {
                                Some(lim) => {
                                    let rest = lim.saturating_sub(out.len());
                                    if rest > 0 {
                                        out.extend(guard.range_with_limit(&1, &hi, rest)?);
                                    }
                                }
                                None => out.extend(guard.range(&1, &hi)?),
                            }
                        }
                        out
                    }
                }
            }
        };
        // 范围里含着 0 这个键（起点不晚于纪元）: 记在 0 上的候选行逐个核对
        if start <= 0 && start <= end {
            index_results.retain(|(key, row_id)| {
                if *key != 0 {
                    return true;
                }
                match self.row_timestamp_of(*row_id) {
                    // 行已经不在了: 索引里留下的条目不再返回
                    None => false,
                    Some(ts) => ts >= start && ts <= end,
                }
            });
        }
        let mut result_ids: Vec<RowId> = index_results
            .into_iter()
            .map(|(_, row_id)| row_id)
            .collect();
        let index_duration = index_start.elapsed();

        // 2. Query from LSM MemTable (unflushed data)
        let memtable_start = std::time::Instant::now();
        let (lsm_row_ids, memtable_profile) =
            self.scan_memtable_by_timestamp_with_profile(start, end)?;
        let memtable_duration = memtable_start.elapsed();

        // 3. Merge and deduplicate
        let merge_start = std::time::Instant::now();

        let index_count = result_ids.len();
        let memtable_count = lsm_row_ids.len();

        result_ids.extend(lsm_row_ids);
        result_ids.sort_unstable();
        result_ids.dedup();

        let merge_duration = merge_start.elapsed();
        let total_duration = total_start.elapsed();

        let profile = QueryProfile {
            index_time_us: index_duration.as_micros() as u64,
            memtable_time_us: memtable_duration.as_micros() as u64,
            memtable_load_us: memtable_profile.load_time_us,
            memtable_scan_us: memtable_profile.scan_time_us,
            memtable_size: memtable_profile.memtable_size,
            merge_time_us: merge_duration.as_micros() as u64,
            total_time_us: total_duration.as_micros() as u64,
            index_results: index_count,
            memtable_results: memtable_count,
            total_results: result_ids.len(),
        };

        Ok((result_ids, profile))
    }

    /// 一个 row_id 当前行里的第一个时间戳（与写入索引时取的是同一个值）。row_id 不带表名,
    /// 逐个带 TIMESTAMP 列的表去找。找不到（行已删除）返回 `None`。
    fn row_timestamp_of(&self, row_id: RowId) -> Option<i64> {
        let tables = self.table_registry.list_tables().ok()?;
        for table in tables {
            let has_ts = self
                .table_registry
                .get_table(&table)
                .map(|s| {
                    s.columns
                        .iter()
                        .any(|c| matches!(c.col_type, crate::types::ColumnType::Timestamp))
                })
                .unwrap_or(false);
            if !has_ts {
                continue;
            }
            if let Ok(Some(row)) = self.get_table_row(&table, row_id) {
                return row.iter().find_map(|v| match v {
                    crate::types::Value::Timestamp(ts) => Some(ts.as_micros()),
                    _ => None,
                });
            }
        }
        None
    }

    /// Scan LSM MemTable with profiling
    fn scan_memtable_by_timestamp_with_profile(
        &self,
        start: i64,
        end: i64,
    ) -> Result<(Vec<RowId>, MemTableScanProfile)> {
        let total_start = std::time::Instant::now();

        // 1. Load incremental MemTable data
        let load_start = std::time::Instant::now();
        let memtable_entries = self.lsm_engine.scan_memtable_incremental()?;
        let load_duration = load_start.elapsed();
        let memtable_size = memtable_entries.len();

        // 2. Scan and filter
        let scan_start = std::time::Instant::now();
        let mut row_ids = Vec::with_capacity(memtable_entries.len() / 10);

        // 🔑 Schema-aware decode with a per-call cache (keyed by table_id
        // from the composite key). decode_any decodes fixed columns as
        // Integer, so Timestamp values never matched — raw-format rows in
        // the memtable were invisible to range queries.
        let mut schema_cache: std::collections::HashMap<
            u32,
            (Vec<crate::types::ColumnType>, Vec<usize>),
        > = std::collections::HashMap::new();

        for (composite_key, value_bytes) in memtable_entries {
            let row_id = (composite_key & 0xFFFFFFFF) as RowId;
            let table_id = (composite_key >> 32) as u32;

            let (col_types, ts_positions) = match schema_cache.get(&table_id) {
                Some(e) => e,
                None => {
                    let entry = self
                        .table_registry
                        .get_table_name_by_id(table_id)
                        .ok()
                        .and_then(|n| self.table_registry.get_table(&n).ok())
                        .map(|s| {
                            let cts = s.col_types().to_vec();
                            let pos: Vec<usize> = s
                                .columns
                                .iter()
                                .enumerate()
                                .filter(|(_, c)| {
                                    matches!(c.col_type, crate::types::ColumnType::Timestamp)
                                })
                                .map(|(i, _)| i)
                                .collect();
                            (cts, pos)
                        })
                        .unwrap_or_default();
                    schema_cache.entry(table_id).or_insert(entry)
                }
            };

            if let Ok(row) = crate::storage::row_format::decode(&value_bytes, col_types) {
                for &p in ts_positions {
                    if let Some(crate::types::Value::Timestamp(ts)) = row.get(p) {
                        let timestamp = ts.as_micros();
                        if timestamp >= start && timestamp <= end {
                            row_ids.push(row_id);
                        }
                        break;
                    }
                }
            }
        }
        let scan_duration = scan_start.elapsed();

        let total_duration = total_start.elapsed();

        let profile = MemTableScanProfile {
            load_time_us: load_duration.as_micros() as u64,
            scan_time_us: scan_duration.as_micros() as u64,
            total_time_us: total_duration.as_micros() as u64,
            memtable_size,
            matched_results: row_ids.len(),
        };

        Ok((row_ids, profile))
    }

    /// Get timestamp index statistics
    pub fn timestamp_index_stats(&self) -> crate::index::btree::BTreeStats {
        match self.timestamp_index.get_if_init() {
            Some(idx) => idx.read().stats(),
            None => crate::index::btree::BTreeStats::default(),
        }
    }
}
