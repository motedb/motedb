//! Vector Index Operations (Similarity Search)
//!
//! Extracted from database_legacy.rs
//! Provides DiskANN-based vector similarity search

use crate::database::core::MoteDB;
use crate::index::vamana::{DiskANNIndex, VamanaConfig};
use crate::types::{RowId, Value};
use crate::{Result, StorageError};
use parking_lot::RwLock;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// 🔴 每个向量索引的健康记账（SQL 执行器的新鲜度护栏用）。
///
/// `missed`: 自上一次（重）建以来，写路径喂这个索引失败的次数。这类错误写路径只打
/// 日志（`crud.rs`），行在表里、不在索引里 —— 这正是护栏要找的"该在索引里却不在的行"。
/// `rebuilt_for`: 上一次后台重建是为哪个状态（索引里的向量数, 喂索引失败的次数）发起的。
/// `unindexable`: 入不了图的行（向量含 NaN、维度不对, 索引量化时拒收）——
/// 上一次建图时扫描到的 row id。这些行在表里, 却不会出现在索引里。
#[derive(Default)]
pub(crate) struct VectorIndexHealth {
    missed: dashmap::DashMap<String, AtomicU64>,
    unindexable:
        std::sync::Mutex<std::collections::HashMap<String, std::collections::HashSet<RowId>>>,
    rebuilt_for: std::sync::Mutex<std::collections::HashMap<String, (usize, u64)>>,
}

impl VectorIndexHealth {
    /// 上一次后台重建是为哪个状态（索引里的向量数, 喂索引失败的次数）发起的; 本进程里
    /// 没重建过就是 `None`
    pub(crate) fn rebuilt_for(&self, index_name: &str) -> Option<(usize, u64)> {
        self.rebuilt_for.lock().ok()?.get(index_name).copied()
    }

    /// 上一次建图时入不了图的行数
    pub(crate) fn unindexable_count(&self, index_name: &str) -> usize {
        self.unindexable
            .lock()
            .ok()
            .and_then(|m| m.get(index_name).map(|ids| ids.len()))
            .unwrap_or(0)
    }

    /// 建图完成: 记下这一次扫描到、索引没收的行（替换上一次的）
    pub(crate) fn set_unindexable(&self, index_name: &str, ids: std::collections::HashSet<RowId>) {
        if let Ok(mut map) = self.unindexable.lock() {
            map.insert(index_name.to_string(), ids);
        }
    }

    /// 多行写入的一批向量里哪些行入不了图（量化拒收: 维度不对、含 NaN）
    pub(crate) fn unindexable_in_batch(
        dimension: usize,
        vectors: &[(RowId, Vec<f32>)],
    ) -> std::collections::HashSet<RowId> {
        vectors
            .iter()
            .filter(|(_, v)| v.len() != dimension || v.iter().any(|f| f.is_nan()))
            .map(|(id, _)| *id)
            .collect()
    }

    /// 一批向量里入不了图的行记下来; 这一批里收得了的行不再算（原来入不了图的, 比如
    /// 向量从 NaN 改成了正常值）
    pub(crate) fn note_batch(
        &self,
        index_name: &str,
        batch: &[(RowId, Vec<f32>)],
        unindexable: std::collections::HashSet<RowId>,
    ) {
        let _ = self.unindexable.lock().map(|mut map| {
            let entry = map.entry(index_name.to_string()).or_default();
            for (id, _) in batch {
                entry.remove(id);
            }
            entry.extend(unindexable);
        });
    }

    /// 这一行进了索引（单行写入喂成功了）: 不再算入不了图的
    pub(crate) fn remove_unindexable(&self, index_name: &str, row_id: RowId) {
        if let Ok(mut map) = self.unindexable.lock() {
            if let Some(ids) = map.get_mut(index_name) {
                ids.remove(&row_id);
            }
        }
    }

    pub(crate) fn note_rebuilt_for(&self, index_name: &str, state: (usize, u64)) {
        if let Ok(mut map) = self.rebuilt_for.lock() {
            map.insert(index_name.to_string(), state);
        }
    }
}

#[cfg(test)]
mod opts_tests {
    use super::*;
    use crate::database::index_metadata::{IndexMetadata, IndexType};
    use crate::types::{ColumnDef, ColumnType, TableSchema, Value};

    fn seeded(path: &std::path::Path, opts: &[(String, f64)]) {
        let db = MoteDB::create(path).unwrap();
        db.create_table(TableSchema::new(
            "v".to_string(),
            vec![
                ColumnDef::new("id".to_string(), ColumnType::Integer, 0),
                ColumnDef::new("emb".to_string(), ColumnType::Tensor(4), 1),
            ],
        ))
        .unwrap();
        for i in 0..200i64 {
            db.insert_row_to_table(
                "v",
                vec![
                    Value::Integer(i),
                    Value::Vector(crate::types::ArcVec::new(vec![i as f32, 0.0, 0.0, 0.0])),
                ],
            )
            .unwrap();
        }
        db.index_registry
            .register(IndexMetadata::new(
                "vi".to_string(),
                "v".to_string(),
                "emb".to_string(),
                IndexType::Vector,
            ))
            .unwrap();
        db.create_vector_index_with("vi", 4, None, opts).unwrap();
    }

    /// (max_degree, build_search_list, search_list)
    fn knobs(db: &MoteDB) -> (usize, Option<usize>, usize) {
        let index = db.vector_indexes.get("vi").expect("index is loaded");
        let guard = index.value().read();
        let c = guard.config();
        (c.max_degree, c.build_search_list, c.search_list_size)
    }

    #[test]
    fn with_knobs_survive_reopen_and_recovery_rebuild() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("knobs.mote");
        let opts = vec![
            ("max_degree".to_string(), 17.0),
            ("build_search_list".to_string(), 33.0),
            ("search_list".to_string(), 777.0),
        ];
        seeded(&path, &opts);
        {
            let db = MoteDB::open(&path).unwrap();
            assert_eq!(knobs(&db), (17, Some(33), 777), "after a clean reopen");
            // 上一次关闭不干净: 重开时按表重建，旋钮照旧
            db.meta_store.set_clean_close(false).unwrap();
        }
        let db = MoteDB::open(&path).unwrap();
        assert_eq!(
            knobs(&db),
            (17, Some(33), 777),
            "after the recovery rebuild"
        );
        let n = db.vector_index_stats("vi").unwrap().total_vectors;
        assert_eq!(n, 200, "the rebuilt index holds every row");
    }

    #[test]
    fn recreate_without_knobs_does_not_inherit_them() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("plain.mote");
        seeded(&path, &[("search_list".to_string(), 555.0)]);
        let db = MoteDB::open(&path).unwrap();
        assert_eq!(knobs(&db).2, 555, "search_list persisted");
        // 同一个索引名、不带旋钮重建: 不继承上一个的旋钮
        db.create_vector_index_with("vi", 4, None, &[]).unwrap();
        assert_eq!(knobs(&db).2, 300, "recreated with the default search_list");
    }
}

/// 新鲜度护栏看到的三个数（[`MoteDB::vector_index_coverage`]）。0.18.6 的护栏拿"表的
/// 活行数"当"该在索引里的向量数": emb 为 NULL 的行、DELETE 留下的墓碑、UPDATE 盖住的
/// 旧版本都被算成"该在索引里却不在"，表里一有这种行，每条查询都判索引不新鲜 ——
/// 退回全表暴力扫，再触发一次后台全量重建。
#[cfg(test)]
mod coverage_tests {
    use super::*;
    use crate::database::index_metadata::{IndexMetadata, IndexType};
    use crate::types::{ArcVec, ColumnDef, ColumnType, TableSchema, Value};

    const N: usize = 200;

    /// 第 `i` 行的向量: 相邻两行相距 4，自己离自己是 0
    fn vector(i: usize) -> Value {
        Value::Vector(ArcVec::new(vec![i as f32 * 4.0, 1.0, 0.0, 0.0]))
    }

    fn row(i: usize) -> Vec<Value> {
        vec![Value::Integer(i as i64), vector(i)]
    }

    /// 表 `v (id, emb)`, `N` 行; 第 `i` 行给 `None` 就是 emb = NULL。建好索引 `vi`
    fn seeded(
        path: &std::path::Path,
        emb: impl Fn(usize) -> Option<Value>,
    ) -> (MoteDB, Vec<RowId>) {
        let db = MoteDB::create(path).unwrap();
        db.create_table(TableSchema::new(
            "v".to_string(),
            vec![
                ColumnDef::new("id".to_string(), ColumnType::Integer, 0),
                ColumnDef::new("emb".to_string(), ColumnType::Tensor(4), 1),
            ],
        ))
        .unwrap();
        let mut row_ids = Vec::with_capacity(N);
        for i in 0..N {
            let value = emb(i).unwrap_or(Value::Null);
            row_ids.push(
                db.insert_row_to_table("v", vec![Value::Integer(i as i64), value])
                    .unwrap(),
            );
        }
        db.index_registry
            .register(IndexMetadata::new(
                "vi".to_string(),
                "v".to_string(),
                "emb".to_string(),
                IndexType::Vector,
            ))
            .unwrap();
        db.create_vector_index_with("vi", 4, None, &[]).unwrap();
        (db, row_ids)
    }

    /// (表里带向量的活行数的下界, 索引里的向量数, 喂索引失败的次数)
    fn coverage(db: &MoteDB) -> (usize, usize, u64) {
        db.vector_index_coverage("vi", "v", "emb")
            .expect("a plain vector column has a readable NULL bitmap")
    }

    /// 活行数的上界（护栏留有余量的那一侧; 永远 ≥ 下界）
    fn upper_bound(db: &MoteDB) -> usize {
        let store = db.col_segment_stores.get("v").unwrap();
        store.value().vector_live_bounds(1).unwrap().0
    }

    /// 写缓冲落成新段, 不合并: 旧段里的旧版本、新段里的墓碑都还在 —— 自动刷盘之后、
    /// 下一次合并之前表就是这个样子
    fn flush_without_merge(db: &MoteDB) {
        let store = db.get_col_segment_store("v").unwrap();
        store.flush_buffer().unwrap();
        assert_eq!(
            store.segment_count(),
            2,
            "buffer flushed into a second segment"
        );
    }

    fn assert_fresh(db: &MoteDB, live: usize, what: &str) {
        let (lower, built, missed) = coverage(db);
        let upper = upper_bound(db);
        assert!(upper >= lower, "{what}: upper {upper} < lower {lower}");
        assert_eq!(built, live, "{what}: vectors in the index");
        assert_eq!(missed, 0, "{what}: failed index writes");
        assert_eq!(
            lower, built,
            "{what}: the guard must not see rows that are not in the index"
        );
    }

    #[test]
    fn null_vectors_are_not_unindexed_rows() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("nulls.mote");
        // 每 4 行一个 NULL: 表有 200 行, 索引里该有 150 个向量
        let (db, _) = seeded(&path, |i| (i % 4 != 0).then(|| vector(i)));
        assert_eq!(upper_bound(&db), 150, "NULL emb is not a vector");
        assert_fresh(&db, 150, "a quarter of the rows have NULL emb");
    }

    #[test]
    fn deleted_rows_are_not_unindexed_rows() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("deleted.mote");
        let (db, row_ids) = seeded(&path, |i| Some(vector(i)));
        // 单行 DELETE: 表里留下墓碑, 索引里少 50 个向量
        for (i, &rid) in row_ids.iter().enumerate().take(50) {
            db.delete_row_from_table("v", rid, row(i)).unwrap();
        }
        assert_fresh(&db, 150, "tombstones in the write buffer");
        // 落成段: 墓碑是新段里标了删除的条目, 旧段里的条目原样还在
        flush_without_merge(&db);
        assert_eq!(
            upper_bound(&db),
            200,
            "the base segment still holds every entry"
        );
        assert_fresh(&db, 150, "tombstones in a newer segment");
    }

    #[test]
    fn updated_rows_are_not_unindexed_rows() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("updated.mote");
        let (db, row_ids) = seeded(&path, |i| Some(vector(i)));
        // 单行 UPDATE 换向量: 索引里还是 200 个, 表里多出 50 个盖住旧版本的新条目
        for i in 0..50 {
            let mut new_row = row(i);
            new_row[1] = Value::Vector(ArcVec::new(vec![i as f32 * 4.0, 2.0, 0.0, 0.0]));
            db.update_row_in_table("v", row_ids[i], row(i), new_row)
                .unwrap();
        }
        assert_eq!(
            upper_bound(&db),
            250,
            "superseded versions stay until a merge"
        );
        assert_fresh(&db, 200, "new versions in the write buffer");
        flush_without_merge(&db);
        assert_eq!(upper_bound(&db), 250);
        assert_fresh(&db, 200, "new versions in a newer segment");
    }

    #[test]
    fn rows_removed_from_the_index_are_a_gap() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("gap.mote");
        let (db, row_ids) = seeded(&path, |i| Some(vector(i)));
        // 行还在表里、只是从索引里摘掉（写路径喂索引失败就是这个样子）
        for &rid in &row_ids[..30] {
            assert!(db.delete_vector(rid, "vi").unwrap());
        }
        let (lower, built, missed) = coverage(&db);
        assert_eq!((lower, built, missed), (200, 170, 0));
        assert_eq!(lower.saturating_sub(built), 30, "the guard sees the gap");
        // 摘掉的行再删掉（表里也没有了）: 没有缺口
        for (i, &rid) in row_ids.iter().enumerate().take(30) {
            db.delete_row_from_table("v", rid, row(i)).unwrap();
        }
        assert_fresh(&db, 170, "the rows are gone from the table too");
    }

    #[test]
    fn failed_index_writes_are_counted_until_the_next_rebuild() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("failed.mote");
        let (db, row_ids) = seeded(&path, |i| Some(vector(i)));
        assert_eq!(coverage(&db).2, 0);
        // 维度不对, 索引不收: 行在表里, 向量却没换进去
        assert!(db.update_vector(row_ids[7], "vi", &[1.0, 2.0]).is_err());
        assert_eq!(coverage(&db).2, 1);
        // 重建一次就从表里把所有向量读回来了
        db.create_vector_index_with("vi", 4, None, &[]).unwrap();
        assert_eq!(coverage(&db).2, 0, "a rebuilt index has no failed writes");
    }

    #[test]
    fn rows_the_index_cannot_hold_are_not_a_gap() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("nan.mote");
        // 每 10 行一个含 NaN 的向量（200 行里 20 行）: 索引的量化拒收, 行留在表里
        let (db, row_ids) = seeded(&path, |i| {
            Some(if i % 10 == 0 {
                Value::Vector(ArcVec::new(vec![f32::NAN, 1.0, 0.0, 0.0]))
            } else {
                vector(i)
            })
        });
        let (lower, expected, missed) = coverage(&db);
        assert_eq!(db.vector_index_len("vi"), Some(180));
        assert_eq!((lower, expected, missed), (200, 180 + 20, 0));
        // 一行改回正常的向量: 回到索引里, 不再算入不了图的
        db.update_row_in_table(
            "v",
            row_ids[10],
            vec![
                Value::Integer(10),
                Value::Vector(ArcVec::new(vec![f32::NAN, 1.0, 0.0, 0.0])),
            ],
            row(10),
        )
        .unwrap();
        assert_eq!(db.vector_index_len("vi"), Some(181));
        assert_eq!(coverage(&db), (200, 181 + 19, 0));
        // 一行入不了图的删掉: 表和"该有的"一起少
        db.delete_row_from_table(
            "v",
            row_ids[20],
            vec![
                Value::Integer(20),
                Value::Vector(ArcVec::new(vec![f32::NAN, 1.0, 0.0, 0.0])),
            ],
        )
        .unwrap();
        assert_eq!(coverage(&db), (199, 181 + 18, 0));
    }

    #[test]
    fn a_rebuild_is_not_repeated_for_an_unchanged_index() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("rebuild.mote");
        let (db, row_ids) = seeded(&path, |i| Some(vector(i)));
        for &rid in &row_ids[..30] {
            db.delete_vector(rid, "vi").unwrap();
        }
        let db = Arc::new(db);
        assert_eq!(db.vector_index_health.rebuilt_for("vi"), None);

        // 等后台重建跑完
        let settle = |db: &MoteDB| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            while db.vector_rebuild_in_progress() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "rebuild did not finish"
                );
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        };

        db.maybe_spawn_vector_rebuild("vi", 4, None, (170, 0));
        settle(&db);
        assert_eq!(
            db.vector_index_health.rebuilt_for("vi"),
            Some((170, 0)),
            "recorded as (vectors in the index, failed writes)"
        );
        assert_eq!(
            db.vector_index_len("vi"),
            Some(200),
            "the rebuild restores the rows"
        );

        // 状态没变: 修不好的"不新鲜"不会再让每条查询都重建一次
        db.maybe_spawn_vector_rebuild("vi", 4, None, (170, 0));
        assert!(
            !db.vector_rebuild_in_progress(),
            "no second rebuild was started"
        );
        assert_eq!(db.vector_index_health.rebuilt_for("vi"), Some((170, 0)));

        // 状态变了才值得再建: 索引里的向量数（写入、删除）, 或者喂索引又失败了一次
        db.maybe_spawn_vector_rebuild("vi", 4, None, (170, 1));
        settle(&db);
        assert_eq!(db.vector_index_health.rebuilt_for("vi"), Some((170, 1)));
        db.maybe_spawn_vector_rebuild("vi", 4, None, (200, 1));
        settle(&db);
        assert_eq!(db.vector_index_health.rebuilt_for("vi"), Some((200, 1)));
    }
}

/// Vector index statistics
#[derive(Debug)]
pub struct VectorIndexStats {
    pub total_vectors: usize,
    pub dimension: usize,
    pub cache_hit_rate: f32, // Changed from f64 to f32
    pub memory_usage: usize,
    pub disk_usage: usize,
}

impl MoteDB {
    /// `WITH (…)` 旋钮落在索引目录里的文件: 每行 `键=值`，只写显式给了的。
    const VECTOR_OPTS_FILE: &'static str = "mote.opts";

    /// 度量 + 旋钮 → 索引配置。建索引和重开加载走同一个函数，两边的校验一致。
    pub(crate) fn vector_config(
        metric: Option<&str>,
        vector_opts: &[(String, f64)],
    ) -> Result<VamanaConfig> {
        // Parse metric parameter
        let distance_kind = match metric {
            Some("cosine") => crate::distance::DistanceKind::Cosine,
            _ => crate::distance::DistanceKind::Euclidean, // default L2
        };

        let mut config = VamanaConfig::default().with_metric(distance_kind);
        // 🔖 SQL knobs: WITH (max_degree=…, build_search_list=…, search_list=…)
        for (key, value) in vector_opts {
            match key.as_str() {
                "max_degree" => {
                    let v = *value as usize;
                    if !(8..=256).contains(&v) {
                        return Err(crate::MoteDBError::InvalidArgument(format!(
                            "max_degree must be in 8..=256, got {v}"
                        )));
                    }
                    config.max_degree = v;
                }
                "build_search_list" => {
                    let v = *value as usize;
                    if v < 8 {
                        return Err(crate::MoteDBError::InvalidArgument(
                            "build_search_list must be >= 8".into(),
                        ));
                    }
                    config.build_search_list = Some(v);
                }
                "search_list" => {
                    let v = *value as usize;
                    if v < 10 {
                        return Err(crate::MoteDBError::InvalidArgument(
                            "search_list must be >= 10".into(),
                        ));
                    }
                    config.search_list_size = v;
                }
                other => {
                    return Err(crate::MoteDBError::InvalidArgument(format!(
                        "unknown vector index option '{other}'"
                    )));
                }
            }
        }
        Ok(config)
    }

    /// 把建索引时给的旋钮写进索引目录。没给旋钮时删掉旧文件 —— 在同一个目录上
    /// 重建一个不带旋钮的索引，不能继承上一个的。
    fn write_vector_opts(index_dir: &Path, vector_opts: &[(String, f64)]) -> Result<()> {
        let path = index_dir.join(Self::VECTOR_OPTS_FILE);
        if vector_opts.is_empty() {
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(StorageError::Io(e)),
            }
            return Ok(());
        }
        let mut text = String::new();
        for (key, value) in vector_opts {
            text.push_str(&format!("{key}={value}\n"));
        }
        std::fs::write(&path, text).map_err(StorageError::Io)
    }

    /// 索引目录里记下的旋钮。文件不存在、读不了、有认不出或越界的键，都按"没有
    /// 旋钮"处理（默认配置）。
    pub(crate) fn load_vector_opts(index_dir: &Path) -> Vec<(String, f64)> {
        let Ok(text) = std::fs::read_to_string(index_dir.join(Self::VECTOR_OPTS_FILE)) else {
            return Vec::new();
        };
        let opts: Vec<(String, f64)> = text
            .lines()
            .filter_map(|line| line.split_once('='))
            .filter_map(|(key, value)| {
                value
                    .trim()
                    .parse::<f64>()
                    .ok()
                    .map(|v| (key.trim().to_string(), v))
            })
            .collect();
        // 与建索引时同一套校验
        if Self::vector_config(None, &opts).is_err() {
            return Vec::new();
        }
        opts
    }

    /// Create a vector index with DiskANN
    ///
    /// 🚀 **方案B（高性能）**: 使用scan_range一次性扫描LSM
    ///
    /// # Performance
    /// - 方案A（旧）: O(N × log M) - 逐个get()，N=行数，M=SST数量
    /// - 方案B（新）: O(N) - 顺序扫描，自动跳过已删除数据
    ///
    /// # Example
    /// ```ignore
    /// db.create_vector_index("products_embedding", 768)?;
    /// ```
    ///
    /// 🔒 1.0 冻结签名(= v0.15.2):旋钮走 [`Self::create_vector_index_with`]。
    pub fn create_vector_index(
        &self,
        name: &str,
        dimension: usize,
        metric: Option<&str>,
    ) -> Result<()> {
        self.create_vector_index_with(name, dimension, metric, &[])
    }

    /// `create_vector_index` + WITH 旋钮(键值对),来自
    /// `CREATE VECTOR INDEX ... WITH (max_degree=…, build_search_list=…,
    /// search_list=…)`。
    pub fn create_vector_index_with(
        &self,
        name: &str,
        dimension: usize,
        metric: Option<&str>,
        vector_opts: &[(String, f64)],
    ) -> Result<()> {
        ensure_open!(self);
        // 🎯 统一路径：{db}.mote/indexes/vector_{name}/
        let indexes_dir = self.path.join("indexes");
        std::fs::create_dir_all(&indexes_dir)?;
        let index_dir = indexes_dir.join(format!("vector_{}", name));
        std::fs::create_dir_all(&index_dir)?;

        let config = Self::vector_config(metric, vector_opts)?;
        // 🔴 B18: 旋钮落盘。此前只在建索引的那一次生效 —— 重开时按默认配置加载
        // （`WITH (search_list = 1000, max_degree = 128)` 的索引重开之后按
        // search_list 300 / max_degree 64 查询），恢复路径的重建也按默认建。
        Self::write_vector_opts(&index_dir, vector_opts)?;
        let index = DiskANNIndex::create(&index_dir, dimension, config)?;
        let index_arc = Arc::new(RwLock::new(index));
        self.vector_indexes
            .insert(name.to_string(), index_arc.clone());

        // 🚀 方案B：使用scan_range高性能扫描
        // Resolve table_name and column_name from index_registry (supports custom names)
        let resolved = self.index_registry.resolve_index_name(name);
        let (table_name, column_name): (String, String) = match resolved {
            Some((t, c)) => (t, c),
            None => {
                // 没登记过的名字 —— Rust 的 create_vector_index。按 "{表}_{列}" 对现有的
                // 向量列认一遍, 认出来就登记（SQL 的 CREATE VECTOR INDEX 在调到这里之前
                // 已经登记了）。此前不登记: SHOW INDEXES 看不到这个索引, DROP INDEX 报
                // "not found", DROP TABLE 不清理, 重开时 WAL 重放触发的重建只认登记项;
                // 度量只在登记项里 —— cosine 的索引重开之后按欧氏距离排。表名取最长
                // 的那一个（表名里可以带下划线）。
                match self.resolve_index_target(
                    name,
                    Some(|ct| matches!(ct, crate::types::ColumnType::Tensor(_))),
                ) {
                    Some((table, column, _)) => {
                        let mut metadata = crate::database::index_metadata::IndexMetadata::new(
                            name.to_string(),
                            table.clone(),
                            column.clone(),
                            crate::database::index_metadata::IndexType::Vector,
                        );
                        metadata.metric = metric.map(str::to_string);
                        if let Err(e) = self.index_registry.register(metadata) {
                            self.vector_indexes.remove(name);
                            return Err(e);
                        }
                        (table, column)
                    }
                    // 认不出来: 照以前的写法按第一个下划线切开; 没有下划线就什么都不做
                    None => {
                        let parts: Vec<&str> = name.split('_').collect();
                        if parts.len() >= 2 {
                            (parts[0].to_string(), parts[1..].join("_"))
                        } else {
                            return Ok(());
                        }
                    }
                }
            }
        };
        let (table_name, column_name) = (table_name.as_str(), column_name.as_str());
        // 🔴 0.18.7: built from the rows that are loaded; a segment file that
        // cannot be opened keeps its rows out of the index for good. Nothing
        // is left behind: the empty index created above goes with the error.
        if let Some(store) = self.col_segment_stores.get(table_name) {
            if let Err(e) = store.refuse_over_damaged_segment("an index built now") {
                self.discard_index(&crate::database::index_metadata::IndexMetadata::new(
                    name.to_string(),
                    table_name.to_string(),
                    column_name.to_string(),
                    crate::database::index_metadata::IndexType::Vector,
                ));
                return Err(e);
            }
        }

        // 获取列在schema中的位置
        if let Ok(schema) = self.table_registry.get_table(table_name) {
            if let Some(col_def) = schema.columns.iter().find(|c| c.name == column_name) {
                let col_position = col_def.position;
                let start_time = std::time::Instant::now();
                let mut vectors_to_index = Vec::new();

                // 🚀 Columnar fast path: read vectors directly from column segment.
                // 🔑 SYNC FIRST: rows may still live in ColSegmentStore's write
                // buffer (never flushed) — without the sync the columnar view is
                // stale/empty and the build silently indexed 0 vectors.
                if self.col_segment_stores.contains_key(table_name) {
                    self.sync_col_segment_to_sstables(table_name);
                }
                if let Some(col_sst) = self.columnar_sstables.get(table_name) {
                    match col_sst.read_vectors(col_position) {
                        Ok(vectors) => {
                            vectors_to_index = vectors;
                            debug_log!(
                                "[create_vector_index] Columnar path: {} vectors in {:?}",
                                vectors_to_index.len(),
                                start_time.elapsed()
                            );
                        }
                        Err(e) => {
                            let _ = e;
                        } // columnar read failed, fall through
                    }
                }

                // 🔴 0.18.7: 表里有不止一段时 `columnar_sstables` 里没有这张表（见
                // sync_col_segment_to_sstables）—— 直接按段读向量列: 每段整列解码一次、
                // 每个 key 只取最新版本、跳过墓碑。以前走到这里的表已经被上面那次
                // sync 整表合并过, 建一个索引重写一遍全表。
                if vectors_to_index.is_empty() {
                    if let Some(store) = self.col_segment_stores.get(table_name) {
                        let _ = store.flush_buffer();
                        for (key, row) in
                            store.scan_projected_filtered(None, &[col_position], &|_| true)
                        {
                            if let Some(crate::types::Value::Vector(vec_data)) = row.first() {
                                vectors_to_index.push((
                                    (key & 0xFFFFFFFF) as RowId,
                                    vec_data.as_slice().to_vec(),
                                ));
                            }
                        }
                        debug_log!(
                            "[create_vector_index] segment path: {} vectors in {:?}",
                            vectors_to_index.len(),
                            start_time.elapsed()
                        );
                    }
                }

                // Fallback: streaming scan — covers LSM memtable/SSTables AND
                // columnar stores (it flushes + syncs internally). The old raw
                // lsm_engine.scan_range fallback only saw LSM data and returned
                // nothing for ColSegmentStore-resident tables.
                if vectors_to_index.is_empty() {
                    // 🔴 0.18.8: 严格读 —— 读不出来的向量是错误（记在 debug 日志里, 这一行
                    // 不进图; 新鲜度护栏照旧管这种缺行）, 不是 NULL。
                    match self.scan_table_rows_streaming_strict(table_name) {
                        Ok(iter) => {
                            for result in iter {
                                match result {
                                    Ok((row_id, row)) => {
                                        if let Some(crate::types::Value::Vector(vec_data)) =
                                            row.get(col_position)
                                        {
                                            vectors_to_index
                                                .push((row_id, vec_data.as_slice().to_vec()));
                                        }
                                    }
                                    Err(e) => {
                                        debug_log!("[create_vector_index] scan error: {}", e);
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            debug_log!("[create_vector_index] streaming scan失败: {}", e);
                        }
                    }
                }

                let scan_time = start_time.elapsed();

                if !vectors_to_index.is_empty() {
                    debug_log!(
                        "[create_vector_index] 扫描完成：{} 个向量，耗时 {:?}",
                        vectors_to_index.len(),
                        scan_time
                    );

                    let build_time = std::time::Instant::now();
                    // 🔴 索引收不了的向量: 维度不对、含 NaN（量化拒收）。这些行留在表
                    // 里、不进图 —— 记下来, 新鲜度护栏不再把它们当成"该在索引里却不在
                    // 的行"（否则这样的行超过 5% 时每条查询都判不新鲜）
                    let unindexable =
                        VectorIndexHealth::unindexable_in_batch(dimension, &vectors_to_index);
                    index_arc.write().batch_insert(&vectors_to_index)?;
                    self.vector_index_health.set_unindexable(name, unindexable);
                    // 🔴 新图是从表建出来的: 之前记下的喂索引失败都不再作数
                    self.vector_index_health
                        .missed
                        .insert(name.to_string(), AtomicU64::new(0));
                    debug_log!(
                        "[create_vector_index] 批量建索引完成！耗时 {:?}",
                        build_time.elapsed()
                    );
                } else {
                    debug_log!(
                        "[create_vector_index] 未找到任何向量数据（扫描耗时 {:?}）",
                        scan_time
                    );
                }
            }
        }

        Ok(())
    }

    /// 🔴 按表里的数据重建向量索引（不干净关闭之后的恢复路径）。维度取自列的定义，
    /// 度量沿用磁盘上的索引; 建图走 DDL 路径的 [`Self::create_vector_index_with`]
    /// （同一次全表扫 + 建图 + 落盘）。
    ///
    /// 旧索引先从表里摘掉（同一个目录要重新建）; 失败时新的也摘掉 ——
    /// `create_vector_index_with` 一建出来就把新索引放进表里、之后才开始扫表建图，
    /// 建图中途出错留下的是一个空的 / 半截的图。索引不在表里查询才改走精确扫描。
    pub(crate) fn rebuild_vector_index_from_table(
        &self,
        index_name: &str,
        table_name: &str,
        column: &str,
    ) -> Result<()> {
        let schema = self.table_registry.get_table(table_name)?;
        let dimension = match schema
            .columns
            .iter()
            .find(|c| c.name == column)
            .map(|c| &c.col_type)
        {
            Some(crate::types::ColumnType::Tensor(d)) => *d,
            _ => {
                return Err(StorageError::Index(format!(
                    "vector index '{}': column {}.{} is not a vector column",
                    index_name, table_name, column
                )))
            }
        };
        let metric = self
            .vector_index_metric(index_name)
            .filter(|m| m == "cosine");
        let opts = self.persisted_vector_opts(index_name);
        self.vector_indexes.remove(index_name);
        let built = self.create_vector_index_with(index_name, dimension, metric.as_deref(), &opts);
        if built.is_err() {
            self.vector_indexes.remove(index_name);
        }
        built
    }

    /// 这个索引建的时候给的 `WITH (…)` 旋钮（见 [`Self::load_vector_opts`]）。
    pub(crate) fn persisted_vector_opts(&self, index_name: &str) -> Vec<(String, f64)> {
        Self::load_vector_opts(
            &self
                .path
                .join("indexes")
                .join(format!("vector_{index_name}")),
        )
    }

    /// 🔴 `flush_vector_indexes` 的有界版本（见
    /// [`MoteDB::try_flush_text_indexes_bounded`]）: 某个索引的写锁在 `timeout`
    /// 内拿不到，或落盘失败，返回 false —— 调用方据此不盖"干净关闭"的章。
    pub(crate) fn try_flush_vector_indexes_bounded(&self, timeout: std::time::Duration) -> bool {
        let mut all_flushed = true;
        for entry in self.vector_indexes.iter() {
            match entry.value().try_write_for(timeout) {
                Some(index) => {
                    if index.flush().is_err() {
                        all_flushed = false;
                    }
                }
                None => all_flushed = false,
            }
        }
        all_flushed
    }

    /// 🔴 喂向量索引失败记一笔（见 [`VectorIndexHealth`]）。
    fn note_vector_index_miss(&self, index_name: &str) {
        if let Some(count) = self.vector_index_health.missed.get(index_name) {
            count.fetch_add(1, Ordering::Relaxed);
        } else {
            self.vector_index_health
                .missed
                .insert(index_name.to_string(), AtomicU64::new(1));
        }
    }

    /// 🔴 新鲜度护栏用的三个数: 表里带向量的活行数的下界（见
    /// [`crate::storage::col_segment::ColSegmentStore::vector_live_bounds`]）、索引里
    /// **该有**的向量数（已有的 + 入不了图的）、喂索引失败的次数。表没有列存、或者向量列被压缩过（读不了 NULL 位图）时
    /// 返回 `None`, 调用方退回按行数估。
    pub(crate) fn vector_index_coverage(
        &self,
        index_name: &str,
        table_name: &str,
        column: &str,
    ) -> Option<(usize, usize, u64)> {
        let position = self
            .table_registry
            .get_table(table_name)
            .ok()?
            .columns
            .iter()
            .find(|c| c.name == column)?
            .position;
        let store = self
            .col_segment_stores
            .get(table_name)
            .map(|e| Arc::clone(e.value()))?;
        let (upper, newer) = store.vector_live_bounds(position)?;
        Some((
            upper.saturating_sub(newer),
            self.vector_index_len(index_name)?
                + self.vector_index_health.unindexable_count(index_name),
            self.vector_index_health
                .missed
                .get(index_name)
                .map(|c| c.load(Ordering::Relaxed))
                .unwrap_or(0),
        ))
    }

    /// Update vector for a row
    ///
    /// # Example
    /// ```ignore
    /// let embedding = vec![0.1, 0.2, 0.3, ...]; // 768-dim vector
    /// db.update_vector(row_id, "products_embedding", &embedding)?;
    /// ```
    pub fn update_vector(&self, row_id: RowId, index_name: &str, vector: &[f32]) -> Result<()> {
        let index_ref = self.vector_indexes.get(index_name).ok_or_else(|| {
            StorageError::Index(format!("Vector index '{}' not found", index_name))
        })?;

        // update() rewrites the fixed-size entry (and incrementally repairs
        // the node's graph edges); insert() only covers ids the index has
        // never seen. Calling insert() alone made updates of existing rows
        // fail with "already exists".
        {
            let guard = index_ref.value().write();
            let updated = guard.update(row_id, vector.to_vec());
            if updated.is_err() {
                self.note_vector_index_miss(index_name);
            }
            if !updated? {
                if let Err(e) = guard.insert(row_id, vector.to_vec()) {
                    self.note_vector_index_miss(index_name);
                    return Err(e);
                }
            }
        }
        // 这一行现在在索引里（原来入不了图的, 比如向量从 NaN 改成了正常值）
        self.vector_index_health
            .remove_unindexable(index_name, row_id);
        Ok(())
    }

    /// Delete vector from index
    ///
    /// # Example
    /// ```ignore
    /// db.delete_vector(row_id, "products_embedding")?;
    /// ```
    pub fn delete_vector(&self, row_id: RowId, index_name: &str) -> Result<bool> {
        let index_ref = self.vector_indexes.get(index_name).ok_or_else(|| {
            StorageError::Index(format!("Vector index '{}' not found", index_name))
        })?;

        let deleted = index_ref.value().write().delete(row_id);
        if deleted.is_err() {
            self.note_vector_index_miss(index_name);
        }
        // 行删掉了（不论它原来在不在索引里）: 不再算入不了图的
        self.vector_index_health
            .remove_unindexable(index_name, row_id);
        deleted
    }

    /// Batch update vectors for multiple rows (optimized)
    ///
    /// # Performance
    /// - 10-100x faster than individual inserts
    /// - Batches graph building operations
    ///
    /// # Example
    /// ```ignore
    /// let vectors = vec![
    ///     (1, vec![0.1, 0.2, 0.3]),
    ///     (2, vec![0.4, 0.5, 0.6]),
    ///     (3, vec![0.7, 0.8, 0.9]),
    /// ];
    /// db.batch_update_vectors("products_embedding", vectors)?;
    /// ```
    pub fn batch_update_vectors(
        &self,
        index_name: &str,
        vectors: Vec<(RowId, Vec<f32>)>,
    ) -> Result<usize> {
        let index_ref = self.vector_indexes.get(index_name).ok_or_else(|| {
            StorageError::Index(format!("Vector index '{}' not found", index_name))
        })?;

        // 🔴 索引收不了的向量（维度不对、含 NaN）被量化拒收: 行留在表里、不进图 ——
        // 记下来, 新鲜度护栏不再把它们当成"该在索引里却不在的行"
        let dimension = index_ref.value().read().dimension();
        let unindexable = VectorIndexHealth::unindexable_in_batch(dimension, &vectors);
        self.vector_index_health
            .note_batch(index_name, &vectors, unindexable);
        let count = index_ref.value().write().batch_insert(&vectors);
        if count.is_err() {
            self.note_vector_index_miss(index_name);
        }
        count
    }

    /// Batch insert vectors (alias for batch_update_vectors)
    pub fn batch_insert_vectors(
        &self,
        index_name: &str,
        vectors: &[(RowId, Vec<f32>)],
    ) -> Result<usize> {
        self.batch_update_vectors(index_name, vectors.to_vec())
    }

    /// 🔧 FIX: Find vector index name by table and column
    /// This returns the actual user-specified index name, not auto-generated
    pub fn find_vector_index_name(&self, table_name: &str, column_name: &str) -> Result<String> {
        self.table_registry
            .find_vector_index(table_name, column_name)
    }

    /// Check if a vector index exists
    pub fn has_vector_index(&self, index_name: &str) -> bool {
        self.vector_indexes.contains_key(index_name)
    }

    /// 🔒 B3 新鲜度护栏（0.18）: 图内节点数 = 索引覆盖的行数（构建时
    /// 全量入图）。执行器用它对比 live 行数判定"增量未入图占比"。
    /// Declared dimension of a vector index (for query-time validation).
    pub fn vector_index_dim(&self, index_name: &str) -> Option<usize> {
        let index_ref = self.vector_indexes.get(index_name)?;
        let dim = index_ref.value().read().dimension();
        Some(dim)
    }

    pub fn vector_index_len(&self, index_name: &str) -> Option<usize> {
        self.vector_indexes
            .get(index_name)
            .map(|r| r.value().read().len())
    }

    /// 🔒 B3: 索引的度量（后台重建沿用原度量，cosine 重建不得变 L2）。
    pub fn vector_index_metric(&self, index_name: &str) -> Option<String> {
        let guard = self.vector_indexes.get(index_name)?;
        let is_cosine = matches!(
            guard.value().read().metric(),
            crate::distance::DistanceKind::Cosine
        );
        Some(if is_cosine {
            "cosine".to_string()
        } else {
            String::new()
        })
    }

    /// Search for nearest neighbors (merges DiskANN index + memtable data)
    ///
    /// # LSM Architecture
    /// - Searches both persisted DiskANN index (SSTable data)
    /// - Scans MemTable for new vectors
    /// - Merges and re-ranks results
    ///
    /// # Example
    /// ```ignore
    /// let query = vec![0.5, 0.5, 0.5]; // 3-dim query vector
    /// let results = db.vector_search("products_embedding", &query, 10)?;
    /// for (row_id, distance) in results {
    ///     println!("ID: {}, Distance: {:.4}", row_id, distance);
    /// }
    /// ```
    pub fn vector_search(
        &self,
        index_name: &str,
        query: &[f32],
        k: usize,
    ) -> Result<Vec<(RowId, f32)>> {
        ensure_open!(self);
        debug_log!("[vector_search] START: index={}, k={}", index_name, k);

        let index_ref = self.vector_indexes.get(index_name).ok_or_else(|| {
            StorageError::Index(format!("Vector index '{}' not found", index_name))
        })?;

        debug_log!("[vector_search] 获取index_guard...");
        let index_guard = index_ref.value().read();
        let metric = index_guard.metric();

        debug_log!("[vector_search] 开始搜索DiskANN index...");
        // 🔑 A4: 不再 ×2 — executor 侧已经过度取数 (k_over = max(2k, k+16))
        // 供 rerank_exact 精确重排; 此处再翻倍只是让 rerank 多取一倍整行
        // (64→32 个候选行取回, rerank 成本减半)。幽灵行过滤发生在
        // search() 内部 (过滤后才 take(k)), 无需外层冗余。
        let mut index_results = index_guard.search(query, k)?;
        drop(index_guard);

        // 🔍 Debug: 打印前5个结果
        if !index_results.is_empty() {
            debug_log!("[vector_search] 🔍 DiskANN返回的前5个结果:");
            for (_i, (_id, _dist)) in index_results.iter().take(5).enumerate() {
                debug_log!(
                    "[vector_search]   {}. id={}, distance={:.4}",
                    _i + 1,
                    _id,
                    _dist
                );
            }
        }

        debug_log!(
            "[vector_search] DiskANN index搜索完成，结果数: {}",
            index_results.len()
        );

        // 2. 🆕 Scan memtable for vector data
        // Resolve table_name and column_name from index_registry (supports custom names)
        let resolved = self.index_registry.resolve_index_name(index_name);
        let (table_name, column_name): (&str, String) = match &resolved {
            Some((t, c)) => (t.as_str(), c.clone()),
            None => {
                // Fallback: parse "table_column" format
                let parts: Vec<&str> = index_name.split('_').collect();
                if parts.len() < 2 {
                    index_results.truncate(k);
                    return Ok(index_results);
                }
                (parts[0], parts[1..].join("_"))
            }
        };

        // Get column position from table registry
        let col_position = match self.table_registry.get_table(table_name) {
            Ok(schema) => schema
                .columns
                .iter()
                .find(|c| c.name == column_name)
                .map(|c| c.position),
            Err(_) => None,
        };

        if col_position.is_none() {
            // Schema not found, just return index results (backward compatible)
            index_results.truncate(k);
            return Ok(index_results);
        }
        let col_position = col_position.unwrap();

        // Scan memtable for vectors in this column
        // Only scan entries belonging to the correct table
        let table_prefix = self.table_registry.get_table_id(table_name).unwrap_or(0) as u64;
        let mut memtable_results = Vec::new();
        self.lsm_engine
            .scan_memtable_incremental_with(|composite_key, row_bytes| {
                // Filter by table prefix (upper 32 bits)
                let entry_prefix = composite_key >> 32;
                if entry_prefix != table_prefix {
                    return Ok(()); // Skip entries from other tables
                }

                let row_id = (composite_key & 0xFFFFFFFF) as RowId;

                // Parse row to get vector value at col_position
                // Row format: bincode-serialized Vec<Value>
                if let Ok(row_values) = crate::storage::row_format::decode_any(row_bytes) {
                    if let Some(Value::Vector(vec_data)) = row_values.get(col_position) {
                        if vec_data.len() == query.len() {
                            // 🚀 SIMD 加速（AVX2/SSE/NEON），替代标量循环。
                            // 🔑 顺带修 bug：旧 Euclidean 分支返回平方距离（无 sqrt），
                            // 与 DiskANN 结果（真实距离）混排时排序错误。现在统一用
                            // metric.distance()（真实距离），与 DiskANN 一致。
                            let distance = metric.distance(vec_data.as_slice(), query);
                            memtable_results.push((row_id, distance));
                        }
                    }
                }
                Ok(())
            })?;

        // 🔍 Debug: 打印memtable扫描结果
        if !memtable_results.is_empty() {
            debug_log!(
                "[vector_search] 🔍 Memtable扫描到{}个向量",
                memtable_results.len()
            );
            debug_log!(
                "[vector_search] 🔍 Memtable前5个: {:?}",
                &memtable_results
                    .iter()
                    .take(5)
                    .map(|(id, dist)| (id, format!("{:.4}", dist)))
                    .collect::<Vec<_>>()
            );
        } else {
            debug_log!("[vector_search] 🔍 Memtable为空（数据已全部flush到SST）");
        }

        // 2b. 🔒 B3（0.18）: ColSegmentStore 写缓冲合并——LSM memtable 为
        // 空的列段表，新行全在列段缓冲里（图冻结于构建时刻看不见 →
        // 新锚点查询漏候选，实测增量窗口 recall p50 掉到 0.9）。
        let buffer_results: Vec<(RowId, f32)> = self
            .col_segment_stores
            .get(table_name)
            .map(|store| {
                store
                    .value()
                    .buffered_vector_column(col_position)
                    .into_iter()
                    .filter(|(_, v)| v.len() == query.len())
                    .map(|(key, v)| {
                        // composite key → row_id（低 32 位）。
                        let row_id = (key & 0xFFFFFFFF) as RowId;
                        (row_id, metric.distance(v.as_slice(), query))
                    })
                    .collect()
            })
            .unwrap_or_default();

        // 3. Merge index_results and memtable_results (+ buffer_results)
        if !buffer_results.is_empty() {
            index_results.extend(buffer_results);
        }
        if !memtable_results.is_empty() {
            debug_log!("[vector_search] ⚠️ 合并memtable结果...");
            let _before_len = index_results.len();
            index_results.extend(memtable_results);
            debug_log!(
                "[vector_search] 合并后: {} -> {} 个结果",
                _before_len,
                index_results.len()
            );

            // Sort by distance and take top-k
            index_results
                .sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));

            // 🔍 Debug: 打印合并后的前5个
            debug_log!("[vector_search] 🔍 合并排序后前5个:");
            for (_i, (_id, _dist)) in index_results.iter().take(5).enumerate() {
                debug_log!(
                    "[vector_search]   {}. id={}, distance={:.4}",
                    _i + 1,
                    _id,
                    _dist
                );
            }
        }
        index_results.truncate(k);

        debug_log!("[vector_search] 🔍 最终返回{}个结果", index_results.len());
        if !index_results.is_empty() {
            debug_log!(
                "[vector_search] 🔍 最终结果前5个ID: {:?}",
                &index_results
                    .iter()
                    .take(5)
                    .map(|(id, _)| id)
                    .collect::<Vec<_>>()
            );
        }

        Ok(index_results)
    }

    /// Get vector index statistics
    ///
    /// # Example
    /// ```ignore
    /// let stats = db.vector_index_stats("products_embedding")?;
    /// println!("Total vectors: {}", stats.total_vectors);
    /// println!("Dimension: {}", stats.dimension);
    /// println!("Cache hit rate: {:.2}%", stats.cache_hit_rate * 100.0);
    /// ```
    pub fn vector_index_stats(&self, name: &str) -> Result<VectorIndexStats> {
        let index_ref = self
            .vector_indexes
            .get(name)
            .ok_or_else(|| StorageError::Index(format!("Vector index '{}' not found", name)))?;

        let index_guard = index_ref.value().read();
        let stats = index_guard.stats();
        let storage_stats = index_guard.storage_stats();

        Ok(VectorIndexStats {
            total_vectors: stats.node_count,
            dimension: stats.dimension,
            cache_hit_rate: storage_stats.cache_hit_rate,
            memory_usage: (storage_stats.vector_memory_kb + storage_stats.graph_memory_kb) * 1024,
            disk_usage: (storage_stats.vector_disk_kb + storage_stats.graph_disk_kb) * 1024,
        })
    }

    /// Flush vector indexes to disk
    ///
    /// Persists DiskANN graph and vectors to disk
    pub fn flush_vector_indexes(&self) -> Result<()> {
        // 🚀 DashMap: 直接遍历，无需收集
        for entry in self.vector_indexes.iter() {
            entry.value().write().flush()?;
        }
        Ok(())
    }
}
