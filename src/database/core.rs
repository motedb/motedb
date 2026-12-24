//! Database Core - MoteDB Structure and Initialization
//!
//! Extracted from database_legacy.rs (4,798 lines) as part of modularization
//! This module contains:
//! - MoteDB struct definition
//! - create() / create_with_config()
//! - open() with WAL recovery
//! - Index loading helpers

use crate::cache::RowCache;
use crate::catalog::TableRegistry;
use crate::config::DBConfig;
use crate::index::column_value::ColumnValueIndex;
use crate::index::ioctree::IOctreeIndex;
use crate::index::text_fts::TextFTSIndex;
use crate::index::vamana::{DiskANNIndex, VamanaConfig};
use crate::storage::LSMEngine;
use crate::txn::coordinator::TransactionCoordinator;
use crate::txn::version_store::VersionStore;
use crate::txn::wal::{WALManager, WALRecord};
use crate::types::RowId;
use crate::{MoteDBError, Result, StorageError};
use dashmap::DashMap;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64};
use std::sync::{Arc, Mutex};

/// Vector index statistics

/// MoteDB instance
pub struct MoteDB {
    /// Database file path
    pub(crate) path: PathBuf,

    /// WAL manager
    pub(crate) wal: Arc<WALManager>,

    /// LSM-Tree storage engine (main data storage)
    pub(crate) lsm_engine: Arc<LSMEngine>,

    /// Timestamp index (using BTree for persistent storage).
    /// 🔑 P1 lazy-file layout: the file materializes on first write-path use —
    /// databases without TIMESTAMP columns never create `indexes/`.
    pub(crate) timestamp_index: crate::database::indexes::timestamp::LazyTsIndex,

    /// Next row ID (lock-free atomic counter)
    pub(crate) next_row_id: Arc<AtomicU64>,

    /// 🔴 0.18.8: tables dropped since the WAL was last cut, and tables the WAL
    /// still has records of although they are gone (found when the WAL is
    /// replayed at `open`). A WAL record names its table by name: a table made
    /// again under such a name before the next cut took the old records at the
    /// next replay — the rows of the dropped table came back, as garbage under
    /// another schema. [`Self::create_table`] cuts the WAL first for such a
    /// name; a checkpoint empties the set.
    pub(crate) dropped_in_wal: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,

    /// Global write LSN — monotonically increasing counter used as the unified
    /// timestamp for all LSM Value writes. Initialized to max(current_time_micros,
    /// max_row_id + 1) on open, guaranteeing it exceeds any pre-existing timestamp.
    pub(crate) write_lsn: Arc<AtomicU64>,

    /// 🔑 Global write serialization lock. Held during autocommit write
    /// operations (INSERT/UPDATE/DELETE) to prevent lost-update races
    /// (e.g. concurrent `SET v=v+1` reading the same old value). Reads
    /// are not affected (still concurrent).
    pub(crate) write_lock: Arc<parking_lot::Mutex<()>>,

    /// 🚀 Per-table-striped autocommit write locks. Same-table autocommit
    /// writes still serialize (RMW/PK-uniqueness semantics unchanged);
    /// writes to DIFFERENT tables proceed in parallel so WAL group-commit
    /// can actually batch concurrent writers. `backup_to` takes all stripes
    /// + write_lock (big-lock equivalence); statements whose table can't be
    /// extracted cheaply fall back to the global write_lock.
    pub(crate) autocommit_locks: Arc<Vec<Arc<parking_lot::Mutex<()>>>>,

    /// 🚀 Phase 4: Per-table AUTO_INCREMENT counters
    /// Format: table_name → next_id
    /// 🚀 Optimized: DashMap for lock-free reads after first insert per table.
    ///    First insert acquires shard lock, subsequent inserts are lock-free (AtomicI64 only).
    pub(crate) table_auto_increment: Arc<DashMap<String, Arc<AtomicI64>>>,

    /// Number of partitions
    pub(crate) num_partitions: u8,

    /// Transaction coordinator
    pub(crate) txn_coordinator: Arc<TransactionCoordinator>,

    /// Version store for MVCC
    pub(crate) version_store: Arc<VersionStore>,

    /// Pending index updates counter (for triggering background flush)
    /// 🚀 P0 CRITICAL FIX: 使用 AtomicUsize 避免锁竞争，解决 CPU 飙升问题
    pub(crate) pending_updates: Arc<std::sync::atomic::AtomicUsize>,

    /// 🚀 Vector indexes (DiskANN) - 使用 DashMap 提升并发性能
    pub(crate) vector_indexes: Arc<DashMap<String, Arc<RwLock<DiskANNIndex>>>>,

    /// i-Octree indexes (3D point cloud) for embodied intelligence
    pub(crate) ioctree_indexes: Arc<DashMap<String, Arc<RwLock<IOctreeIndex>>>>,

    /// 🚀 Text indexes (FTS with single-file B-Tree) - 使用 DashMap 提升并发性能
    pub(crate) text_indexes: Arc<DashMap<String, Arc<RwLock<TextFTSIndex>>>>,
    /// 🔖 Dataset snapshot references (v0.14): table → segment ids pinned by
    /// any `COMMIT DATASET`. Loaded from the `_dataset_commits` table on
    /// open; consulted by the per-store GC filter so compaction never
    /// deletes a snapshot-referenced segment file.
    pub(crate) dataset_refs: Arc<DashMap<String, std::collections::HashSet<u64>>>,

    /// 🚀 Column value indexes (for WHERE optimization) - 使用 DashMap 提升并发性能
    pub(crate) column_indexes: Arc<DashMap<String, Arc<ColumnValueIndex>>>,

    /// Columnar segment store for TimeSeries tables (Gorilla-compressed immutable segments)
    pub(crate) columnar_store: Arc<crate::storage::ColumnarStore>,

    /// Columnar SSTable for this table (if compaction has produced one).
    /// Stored per table: table_name → ColumnarSSTable
    pub(crate) columnar_sstables:
        Arc<DashMap<String, Arc<crate::storage::lsm::columnar::ColumnarSSTable>>>,

    /// Columnar write buffer — accumulates INSERT rows across batches.
    /// Zero encoding overhead: Values pushed directly to per-column arrays.
    /// Finalized during flush/vacuum to a columnar SSTable.
    pub(crate) columnar_write_bufs: Arc<
        DashMap<
            String,
            Arc<parking_lot::Mutex<crate::storage::lsm::columnar::ColumnarSSTableBuilder>>,
        >,
    >,

    /// 🆕 Multi-segment columnar store (append-only + compaction).
    /// Replaces the single-SSTable full-rewrite path. Each table that opts in
    /// gets a ColSegmentStore; writes append delta segments (O(1)), reads
    /// multi-way merge. Coexists with the legacy fields during migration.
    pub(crate) col_segment_stores:
        Arc<DashMap<String, Arc<crate::storage::col_segment::ColSegmentStore>>>,

    /// 🔑 P3 unified metadata container (`meta.bin`): catalog + index
    /// metadata + LSN + clean-close flag in one sectioned file.
    pub(crate) meta_store: std::sync::Arc<crate::database::meta_store::MetaStore>,

    /// 🔑 容器模式: read-only open — every write path is refused, and the
    /// lock / WAL-append / background write threads / close-time stamping
    /// are skipped entirely (the container was checkpointed at export).
    pub(crate) read_only: bool,

    /// 🔑 P2 global layout: the single `columnar_ms/MANIFEST` shared by every
    /// ColSegmentStore (one manifest file + one fd per database, not per
    /// table). Constructed at create/open (folding any legacy per-table
    /// manifests in) and handed to every store.
    pub(crate) col_manifest: crate::storage::col_segment::SharedManifest,

    /// 🚀 In-memory PK lookup: table_name → (PK_value_key → RowId)
    /// Bypasses disk-based column index for O(1) PK → row_id resolution.
    /// Only populated for non-AUTO_INCREMENT primary keys.
    /// Bounded by LRU eviction — falls back to disk index on cache miss.
    pub(crate) pk_lookup: Arc<DashMap<String, Arc<crate::database::pk_cache::PkLookupCache>>>,

    /// Per-table live row count (for COUNT(*) fast path).
    /// Incremented on INSERT, decremented on DELETE.
    pub(crate) table_row_count: Arc<DashMap<String, Arc<AtomicU64>>>,

    /// 🔒 WW-conflict registry (2026-10-24 round-7): last commit stamp per
    /// (table, row). Explicit-txn UPDATE/DELETE buffer absolute rows and are
    /// applied at COMMIT with NO version-chain arbitration (they bypass
    /// version_store) — two concurrent `BEGIN; UPDATE v=v+1; COMMIT` loops
    /// lost exactly half the increments (last-committer-wins on stale
    /// snapshots). commit_transaction now validates first-committer-wins
    /// against this registry; autocommit writes stamp it (autocommit already
    /// serializes under write_lock, but a txn committing over a concurrent
    /// autocommit write must still detect the conflict).
    pub(crate) row_commit_ts: Arc<DashMap<(String, RowId), u64>>,
    /// Monotonic stamp clock for row_commit_ts (separate from write_lsn to
    /// keep WAL-offset semantics clean).
    pub(crate) row_commit_clock: Arc<AtomicU64>,

    /// Table registry (catalog)
    pub(crate) table_registry: Arc<TableRegistry>,

    /// 🆕 Index metadata registry
    pub(crate) index_registry: Arc<crate::database::index_metadata::IndexRegistry>,

    /// 🚀 P1: Row cache (hot data cache)
    pub(crate) row_cache: Arc<RowCache>,

    /// 🚀 Phase 3+: Index update strategy
    pub(crate) index_update_strategy: crate::config::IndexUpdateStrategy,

    /// 🚀 P0: Query timeout (seconds)
    pub(crate) query_timeout_secs: Option<u64>,

    /// Maximum rows a single SELECT may return (prevents OOM).
    pub(crate) max_result_rows: Option<usize>,

    /// 🚀 compact_storage: zstd 压缩 segment 的 Fixed/Text 列。
    pub(crate) compact_storage: bool,

    /// Decoded col_cache byte budget per table (from DBConfig, MB).
    pub(crate) col_cache_budget_mb: Option<usize>,

    /// Decoded VECTOR-column cache budget per table (from DBConfig, MB).
    pub(crate) vector_cache_budget_mb: Option<usize>,

    /// PK lookup cache capacity per table (LRU eviction)
    pub(crate) pk_lookup_capacity: usize,

    /// Column index in-memory write buffer size (bytes)
    pub(crate) column_index_buffer_size: usize,

    /// 🆕 防止递归 flush 的标志
    pub(crate) is_flushing: Arc<AtomicBool>,

    /// 🔒 Checkpoint mutex: prevents concurrent checkpoints (auto + manual)
    /// which can cause deadlock via timestamp_index write lock contention
    pub(crate) checkpoint_mutex: Arc<Mutex<()>>,

    /// 🛡️ Database closed flag — all operations check this and return error if true
    pub(crate) is_closed: Arc<AtomicBool>,

    /// Auto-checkpoint thread (if enabled)
    auto_checkpoint_thread: Option<AutoCheckpointThread>,

    /// Shared flag: true when the async index-build pipeline is running.
    /// Shared across all clones so `is_async_index_pipeline_active()` works
    /// correctly even for cloned MoteDB instances (auto-checkpoint thread).
    is_pipeline_active: Arc<AtomicBool>,
    /// 🔒 B3: 向量索引后台重建进行中（同一时刻至多一个; 单例防抖）。
    vector_rebuild_active: Arc<AtomicBool>,
    /// 🔴 每个向量索引的健康记账: 喂索引失败的次数、后台重建的去重。
    pub(crate) vector_index_health: Arc<crate::database::indexes::vector::VectorIndexHealth>,

    /// Async index build pipeline: sender (None if pipeline disabled)
    index_build_tx: Option<std::sync::mpsc::Sender<IndexBuildBatch>>,

    /// Number of index build batches sent but not yet processed by the background thread.
    /// Used by `wait_for_indexes_ready()` to know when indexes are caught up.
    pending_index_batches: Arc<std::sync::atomic::AtomicUsize>,

    /// Counter for index build errors (incremented by background thread, readable by user)
    pub index_build_errors: Arc<std::sync::atomic::AtomicUsize>,

    /// Counter for flush errors (incremented by background auto-flush thread)
    pub flush_errors: Arc<std::sync::atomic::AtomicUsize>,

    /// Background index builder thread
    index_builder_thread: Option<IndexBuilderThread>,

    /// Auto-flush background thread: single dedicated thread replaces per-batch spawns
    auto_flush_thread: Option<AutoFlushThread>,

    /// File lock to prevent concurrent database opens on the same directory.
    /// Holds an exclusive flock on `.lock` file. Released on Drop OR explicitly
    /// via release_lock() so that close() allows a subsequent open() on the
    /// same directory (the test/multi-handle scenario). Wrapped in a Mutex
    /// because close() runs on a &self MoteDB.
    _lock_file: std::sync::Mutex<Option<std::fs::File>>,
    /// 🔒 B1 共享只读: 本实例持的是 flock SH（非 EX）——Drop 的干净关闭
    /// 盖章/FTS flush 仅限 EX 持有者（只读者零落盘）。
    lock_is_shared: bool,

    /// True for clone_for_callback() instances — skip Drop checkpoint.
    _is_clone: bool,
}

/// Auto-checkpoint background thread
struct AutoCheckpointThread {
    /// Thread handle
    handle: Option<std::thread::JoinHandle<()>>,

    /// Stop signal
    should_stop: Arc<AtomicBool>,

    /// Ends the thread's sleep the moment `should_stop` is set
    sleep: Arc<StopSignal>,
}

/// A stop flag a background thread sleeps on. [`StopSignal::sleep_for`] returns
/// at once once [`StopSignal::stop`] has been called — a thread that sleeps in
/// fixed chunks notices the flag only when its current chunk ends, and
/// `close()`, which waits for the threads to exit, inherits that latency.
#[derive(Default)]
struct StopSignal {
    stopped: parking_lot::Mutex<bool>,
    wake: parking_lot::Condvar,
}

impl StopSignal {
    fn stop(&self) {
        *self.stopped.lock() = true;
        self.wake.notify_all();
    }

    /// Sleep for `duration`, less if stopped meanwhile.
    fn sleep_for(&self, duration: std::time::Duration) {
        let mut stopped = self.stopped.lock();
        if !*stopped {
            let _ = self.wake.wait_for(&mut stopped, duration);
        }
    }
}

/// Index build job sent through the async pipeline
struct IndexBuildBatch {
    /// Raw row bytes grouped by table_name — decoded lazily in the builder thread
    tables_data: std::collections::HashMap<String, Vec<(RowId, Vec<u8>)>>,
}

/// Background index builder thread
struct IndexBuilderThread {
    /// Thread handle
    handle: Option<std::thread::JoinHandle<()>>,

    /// Stop signal
    should_stop: Arc<AtomicBool>,

    /// The builder's own channel: a batch with no tables on it wakes a thread
    /// that is waiting for work, so that it sees `should_stop` now rather than
    /// when its wait runs out.
    wake_tx: std::sync::mpsc::Sender<IndexBuildBatch>,
}

/// Auto-flush background thread: single thread handles all auto-flush requests
struct AutoFlushThread {
    /// Channel to signal flush requests
    flush_tx: std::sync::mpsc::Sender<()>,

    /// Thread handle
    handle: Option<std::thread::JoinHandle<()>>,

    /// Stop signal
    should_stop: Arc<AtomicBool>,
}

/// Corrupt-loaded text indexes from the last load_text_indexes call
/// (name, table) — the open path backfills them from source data.
static REBUILD_TEXT_EXTRA: std::sync::Mutex<Vec<(String, String)>> =
    std::sync::Mutex::new(Vec::new());

/// Guard held while an autocommit write executes.
#[allow(dead_code)] // 字段持有活 guard（drop 即释放锁）——"never read" 是
                    // 警告误报：守卫的全部意义在于存活期间持有锁。
pub(crate) enum AutocommitWriteGuard<'a> {
    Stripe(parking_lot::MutexGuard<'a, ()>),
    Global(parking_lot::MutexGuard<'a, ()>),
}

/// FNV-1a over a plain identifier — stripe index for autocommit writes.
fn table_stripe(table: &str, stripes: usize) -> usize {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in table.bytes() {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash % stripes as u64) as usize
}

/// Extract the target table of an autocommit INSERT/UPDATE/DELETE for stripe
/// locking. Deliberately conservative: plain ASCII identifiers only, no
/// comments/parens/quirks — anything unusual returns None and the caller
/// falls back to the global write_lock (same serialization as before, never
/// less). The table names produced here only pick a LOCK; a mismatch can
/// cost concurrency but never correctness.
pub(crate) fn autocommit_write_stripe(sql: &str, stripes: usize) -> Option<usize> {
    let b = sql.as_bytes();
    if b.len() < 7 {
        return None;
    }
    let kw_ins = b[..6].eq_ignore_ascii_case(b"INSERT");
    let kw_upd = !kw_ins && b[..6].eq_ignore_ascii_case(b"UPDATE");
    let kw_del = !kw_ins && !kw_upd && b[..6].eq_ignore_ascii_case(b"DELETE");
    if !kw_ins && !kw_upd && !kw_del {
        return None;
    }

    let mut rest = &sql[6..];

    // INSERT [OR REPLACE | OR IGNORE] INTO <table>
    if kw_ins {
        rest = rest.trim_start();
        for or_kw in ["OR REPLACE", "OR IGNORE"] {
            let k = or_kw.len();
            let rb = rest.as_bytes();
            if rb.len() > k && rb[..k].eq_ignore_ascii_case(or_kw.as_bytes()) {
                rest = &rest[k..];
                rest = rest.trim_start();
                break;
            }
        }
        let rb = rest.as_bytes();
        if rb.len() <= 4 || !rb[..4].eq_ignore_ascii_case(b"INTO") {
            return None;
        }
        rest = rest[4..].trim_start();
    } else {
        // UPDATE <table> | DELETE FROM <table>
        rest = rest.trim_start();
        if kw_del {
            let rb = rest.as_bytes();
            if rb.len() <= 4 || !rb[..4].eq_ignore_ascii_case(b"FROM") {
                return None;
            }
            rest = rest[4..].trim_start();
        }
    }

    // Plain identifier: [A-Za-z_][A-Za-z0-9_]*
    let rb = rest.as_bytes();
    if rb.is_empty() || !(rb[0].is_ascii_alphabetic() || rb[0] == b'_') {
        return None;
    }
    let mut end = 1;
    while end < rb.len() && (rb[end].is_ascii_alphanumeric() || rb[end] == b'_') {
        end += 1;
    }
    let table = &rest[..end];
    if table.len() == rest.len() {
        // No terminator — malformed tail; be conservative
        return None;
    }
    Some(table_stripe(table, stripes))
}

impl MoteDB {
    /// Acquire the autocommit write lock for a statement: striped by table
    /// when the table is extractable, global otherwise.
    pub(crate) fn lock_autocommit_write<'a>(
        &'a self,
        sql_trimmed: &str,
    ) -> AutocommitWriteGuard<'a> {
        match autocommit_write_stripe(sql_trimmed, self.autocommit_locks.len()) {
            Some(idx) => AutocommitWriteGuard::Stripe(self.autocommit_locks[idx].lock()),
            None => AutocommitWriteGuard::Global(self.write_lock.lock()),
        }
    }

    /// Create a new database
    pub fn create<P: AsRef<Path>>(path: P) -> Result<Self> {
        Self::create_with_config(path, DBConfig::default())
    }

    /// Resolve the on-disk database directory for `create()`.
    ///
    /// 1. Path already ends with `.mote` → used verbatim.
    /// 2. Path is an existing directory (a TempDir, or a user-made data dir)
    ///    → the database lives INSIDE it (`{dir}/lsm`, `{dir}/wal`). This
    ///    fixes the orphan-dir hygiene bug: `create(tempdir.path())` used to
    ///    create a sibling `{tempdir}.mote` that TempDir never cleaned up.
    /// 3. Otherwise → legacy sibling `{stem}.mote`.
    /// Public wrapper for the api layer's shared-handle registry.
    pub fn resolve_create_path_public(path: &Path) -> PathBuf {
        Self::resolve_create_path(path)
    }

    /// Public wrapper for the api layer's shared-handle registry.
    pub fn resolve_open_path_public(path: &Path) -> PathBuf {
        Self::resolve_open_path(path)
    }

    fn resolve_create_path(path: &Path) -> PathBuf {
        if path.extension().and_then(|e| e.to_str()) == Some("mote") || path.is_dir() {
            path.to_path_buf()
        } else {
            path.with_extension("mote")
        }
    }

    /// Resolve the on-disk database directory for `open()`.
    ///
    /// Like [`Self::resolve_create_path`], but an existing directory is only
    /// accepted when it actually holds a database (`lsm/` or `wal/` inside) —
    /// `open()` must not silently adopt an unrelated empty directory.
    pub(crate) fn resolve_open_path(path: &Path) -> PathBuf {
        if path.extension().and_then(|e| e.to_str()) == Some("mote") {
            return path.to_path_buf();
        }
        // 🔑 An EXISTING directory that looks like a database opens verbatim.
        // The marker set spans layouts: `lsm/`+`wal/` (legacy), `meta.bin` /
        // `columnar_ms/` (P1+ lazy layout — wal/ only materializes on first
        // write, so the old markers missed freshly unpacked snapshots and
        // open() fell through to the sibling-`.mote` rule → ENOENT).
        if path.is_dir()
            && (path.join("meta.bin").is_file()
                || path.join("columnar_ms").is_dir()
                || path.join("lsm").is_dir()
                || path.join("wal").is_dir())
        {
            return path.to_path_buf();
        }
        path.with_extension("mote")
    }

    /// Create a new database with custom configuration
    pub fn create_with_config<P: AsRef<Path>>(path: P, config: DBConfig) -> Result<Self> {
        crate::configure_allocator_decay();
        config.validate()?;
        if config.read_only {
            return Err(StorageError::InvalidData(
                "read_only cannot be combined with create() — use \
                 Database::open_readonly (container mode)"
                    .into(),
            ));
        }
        let path = path.as_ref();
        let db_path = Self::resolve_create_path(path);

        // 🎯 统一目录结构：所有文件放在 {name}.mote/ 目录下
        if db_path.exists() && db_path.join("lsm").exists() {
            return Err(StorageError::InvalidData(format!(
                "Database already exists at {:?}; use open() instead of create()",
                db_path
            )));
        }
        std::fs::create_dir_all(&db_path)?;

        // 🔒 Acquire exclusive file lock to prevent concurrent opens
        let lock_file = Self::acquire_lock(&db_path)?;

        let wal_path = db_path.join("wal");
        let lsm_dir = db_path.join("lsm");
        let indexes_dir = db_path.join("indexes");

        let num_partitions = config.num_partitions;

        // Create WAL directory with config
        std::fs::create_dir_all(&wal_path)?;
        let wal_config = crate::txn::wal::WALConfig::from(config.wal_config.clone());
        let wal = Arc::new(WALManager::create_with_config(
            &wal_path,
            num_partitions,
            wal_config,
        )?);

        // 🔑 P1 lazy-file layout: the timestamp index (and the `indexes/`
        // directory) materialize on first write-path use — see LazyTsIndex.
        // User secondary indexes / FTS create `indexes/` on their own DDL.
        let timestamp_index = crate::database::indexes::timestamp::LazyTsIndex::new(
            indexes_dir.join("timestamp.idx"),
        );

        // Create LSM-Tree storage engine
        std::fs::create_dir_all(&lsm_dir)?;
        // Use edge-optimized LSM config if memtable_size_limit differs from default
        let lsm_config = crate::storage::lsm::LSMConfig::from_db_config(&config.lsm_config);
        let lsm_engine = Arc::new(LSMEngine::new(lsm_dir, lsm_config)?);

        // Create version store and transaction coordinator
        let version_store = Arc::new(VersionStore::new());
        let txn_coordinator = Arc::new(TransactionCoordinator::new(version_store.clone()));

        // 🔑 P3 unified metadata: one meta.bin for catalog + index metadata +
        // LSN + clean-close flag. (A fresh create has no legacy files; the
        // migrate call degenerates to creating the empty container.)
        let meta_store = Arc::new(crate::database::meta_store::MetaStore::open_or_migrate(
            &db_path,
        )?);

        // Create table registry (catalog)
        let table_registry = Arc::new(TableRegistry::new_with_meta(&db_path, meta_store.clone())?);

        // 🆕 Create index metadata registry
        let index_registry = Arc::new(
            crate::database::index_metadata::IndexRegistry::new_with_meta(
                &db_path,
                meta_store.clone(),
            ),
        );

        // 🚀 P1: Create row cache (default 10000 rows ≈ 10MB)
        let row_cache = Arc::new(RowCache::new(config.row_cache_size.unwrap_or(10000)));

        // Ensure "_default" table has a stable table_id (= 0)
        table_registry.ensure_default_table_id()?;

        // Shared row ID counter
        let next_row_id = Arc::new(AtomicU64::new(0));

        // Unified write LSN — start at current time micros to be higher than any row_id
        let init_lsn = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as u64)
            .unwrap_or(1);
        let write_lsn = Arc::new(AtomicU64::new(init_lsn));

        // Persist initial LSN so restart after clock change doesn't regress
        meta_store.update_section(
            crate::database::meta_store::MetaSection::Lsn,
            init_lsn.to_le_bytes().to_vec(),
        )?;

        // Create columnar store for TimeSeries tables (shares next_row_id and table_registry)
        let columnar_dir = db_path.join("columnar");
        // 🔑 P2 global layout: one shared columnar_ms manifest for the whole
        // database (a fresh create has no legacy per-table manifests — the
        // migrate call degenerates to open_or_create).
        let col_manifest = crate::storage::col_segment::migrate_to_global(
            &db_path,
            &std::collections::HashMap::new(),
        )?;
        let columnar_store = Arc::new(crate::storage::ColumnarStore::create(
            &columnar_dir,
            config.columnar_config.clone(),
            next_row_id.clone(),
            table_registry.clone(),
        )?);
        // Set WAL on columnar store for crash recovery
        columnar_store.set_wal(wal.clone());

        // 🚀 Recover columnar SSTables from disk (zero-encode INSERTs skip WAL)
        let columnar_sstables = Arc::new(DashMap::new());
        let indexes_dir = db_path.join("indexes");
        if indexes_dir.exists() {
            if let Ok(entries) = std::fs::read_dir(&indexes_dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().is_some_and(|e| e == "sst") {
                        if let Some(name) = path.file_stem().and_then(|n| n.to_str()) {
                            if name.ends_with("_col") {
                                let table_name = name.trim_end_matches("_col").to_string();
                                if let Ok(col_sst) =
                                    crate::storage::lsm::columnar::ColumnarSSTable::open(&path)
                                {
                                    let rows = col_sst.num_rows;
                                    columnar_sstables.insert(table_name.clone(), Arc::new(col_sst));
                                    debug_log!(
                                        "[Recovery] Loaded columnar SSTable for '{}' ({} rows)",
                                        table_name,
                                        rows
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }

        // 🚀 Ensure columnar SSTable exists for all tables.
        //    After WAL recovery, LSM has data but columnar may not. Build it.
        //    This guarantees all reads can use the columnar fast path.
        for table_name in table_registry.list_tables()? {
            if !columnar_sstables.contains_key(&table_name) {
                if let Ok(schema) = table_registry.get_table(&table_name) {
                    let col_types = schema.col_types();
                    match lsm_engine.compact_to_columnar(col_types) {
                        Ok((col_sst, _paths)) => {
                            columnar_sstables.insert(table_name.clone(), Arc::new(col_sst));
                            debug_log!("[Recovery] Built columnar SSTable for '{}'", table_name);
                        }
                        Err(_) => { /* LSM may be empty — skip */ }
                    }
                }
            }
        }

        let mut db = Self {
            path: db_path,
            wal,
            lsm_engine: lsm_engine.clone(),
            timestamp_index,
            next_row_id: next_row_id.clone(),
            dropped_in_wal: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
            write_lsn: write_lsn.clone(),
            write_lock: Arc::new(parking_lot::Mutex::new(())),
            autocommit_locks: Arc::new(
                (0..32)
                    .map(|_| Arc::new(parking_lot::Mutex::new(())))
                    .collect(),
            ),
            table_auto_increment: Arc::new(DashMap::new()),
            num_partitions,
            txn_coordinator,
            version_store,
            pending_updates: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            vector_indexes: Arc::new(DashMap::new()),
            ioctree_indexes: Arc::new(DashMap::new()),
            text_indexes: Arc::new(DashMap::new()),
            dataset_refs: Arc::new(DashMap::new()),
            column_indexes: Arc::new(DashMap::new()),
            columnar_store,
            columnar_sstables,
            columnar_write_bufs: Arc::new(DashMap::new()),
            col_segment_stores: Arc::new(DashMap::new()),
            col_manifest,
            meta_store: meta_store.clone(),
            read_only: config.read_only,
            pk_lookup: Arc::new(DashMap::new()),
            table_row_count: Arc::new(DashMap::new()),
            row_commit_ts: Arc::new(DashMap::new()),
            row_commit_clock: Arc::new(AtomicU64::new(1)),
            table_registry,
            index_registry,
            row_cache,
            index_update_strategy: config.index_update_strategy.clone(),
            query_timeout_secs: config.query_timeout_secs,
            pk_lookup_capacity: config.pk_lookup_capacity,
            column_index_buffer_size: config.column_index_buffer_size,
            max_result_rows: config.max_result_rows,
            compact_storage: config.compact_storage,
            col_cache_budget_mb: config.col_cache_budget_mb,
            vector_cache_budget_mb: config.vector_cache_budget_mb,
            is_flushing: Arc::new(AtomicBool::new(false)),
            is_pipeline_active: Arc::new(AtomicBool::new(false)),
            vector_rebuild_active: Arc::new(AtomicBool::new(false)),
            vector_index_health: Arc::new(Default::default()),
            pending_index_batches: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            index_build_errors: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            flush_errors: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            checkpoint_mutex: Arc::new(Mutex::new(())),
            is_closed: Arc::new(AtomicBool::new(false)),
            auto_checkpoint_thread: None,
            index_build_tx: None,
            index_builder_thread: None,
            auto_flush_thread: None,
            _lock_file: std::sync::Mutex::new(Some(lock_file)),
            lock_is_shared: false,
            _is_clone: false,
        };

        // 🚀 P1: Async Index Build Pipeline
        // Extract rows from memtable in the flush callback, send through a bounded channel.
        // A dedicated index builder thread receives and builds indexes asynchronously.
        // This eliminates deadlock: the flush thread never blocks on index locks.
        let (index_build_tx, index_builder_thread) =
            Self::start_index_builder_pipeline(db.clone_for_callback())?;
        db.index_build_tx = Some(index_build_tx);
        db.index_builder_thread = Some(index_builder_thread);
        db.is_pipeline_active
            .store(true, std::sync::atomic::Ordering::Relaxed);

        // Set flush callback
        {
            let tx = db.index_build_tx.clone().ok_or_else(|| {
                StorageError::Index("Index builder pipeline not initialized".into())
            })?;
            let registry = db.table_registry.clone();
            let pending = db.pending_index_batches.clone();
            let lsm = db.lsm_engine.clone();
            db.lsm_engine.set_flush_callback(move |memtable| {
                let result = Self::extract_and_send_index_batch(memtable, &tx, &registry, &lsm);
                if result.is_ok() && !memtable.is_empty() {
                    pending.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                result
            })?;
        }

        // 🚀 Start auto-checkpoint thread if enabled
        let auto_checkpoint_thread = config.effective_auto_checkpoint().map(|auto_config| {
            Self::start_auto_checkpoint_thread(db.clone_for_callback(), auto_config)
        });

        // Update db with the thread handle
        let mut db = db;
        db.auto_checkpoint_thread = auto_checkpoint_thread;

        // Start auto-flush background thread (single thread for all auto-flush requests)
        let auto_flush = Self::start_auto_flush_thread(db.clone_for_callback())?;
        db.auto_flush_thread = Some(auto_flush);

        Ok(db)
    }

    /// Check whether the async index-build pipeline is active.
    /// When active, `flush_impl` skips vector/text index flushing to avoid
    /// write-lock contention with the builder thread.
    pub(crate) fn is_async_index_pipeline_active(&self) -> bool {
        self.is_pipeline_active
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Wait until all pending index build batches have been processed.
    ///
    /// Call this after `flush()` to ensure column/vector/text indexes are
    /// fully built before running queries that depend on them.
    ///
    /// Returns `true` if all batches completed, `false` on timeout or if the
    /// builder thread has exited.
    pub fn wait_for_indexes_ready(&self) -> bool {
        self.wait_for_indexes_ready_timeout(std::time::Duration::from_secs(10))
    }

    /// 是否有 pending index batch（供 close() 判断是否需要等）。
    pub(crate) fn has_pending_index_batches(&self) -> bool {
        self.pending_index_batches
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
    }

    /// Wait for index readiness with a custom timeout.
    pub fn wait_for_indexes_ready_timeout(&self, timeout: std::time::Duration) -> bool {
        let start = std::time::Instant::now();
        loop {
            if self
                .pending_index_batches
                .load(std::sync::atomic::Ordering::Relaxed)
                == 0
            {
                return true;
            }
            // Check if index builder thread has crashed (thread handle finished but work remains)
            if let Some(ref thread) = self.index_builder_thread {
                if let Some(ref handle) = thread.handle {
                    if handle.is_finished() {
                        let pending = self
                            .pending_index_batches
                            .load(std::sync::atomic::Ordering::Relaxed);
                        warn_log!("[wait_for_indexes_ready] Index builder thread exited with {} batches pending", pending);
                        return false;
                    }
                }
            }
            if start.elapsed() > timeout {
                warn_log!(
                    "[wait_for_indexes_ready] Timed out after {:?}, pending={}",
                    timeout,
                    self.pending_index_batches
                        .load(std::sync::atomic::Ordering::Relaxed)
                );
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    /// Signal all background threads (index builder, auto-flush, auto-checkpoint)
    /// to stop. Used by `close()` so that `checkpoint_full()` can acquire all
    /// index write locks without contention.
    ///
    /// Each thread is woken as well as told: one that is sleeping out an
    /// interval would see the flag only when the interval ends, and `close()`
    /// waits for it (up to 100 ms per thread before 0.18.7).
    pub(crate) fn signal_background_threads_stop(&self) {
        if let Some(ref thread) = self.index_builder_thread {
            thread
                .should_stop
                .store(true, std::sync::atomic::Ordering::Release);
            // A batch with nothing in it: the loop ends on the flag right after.
            let _ = thread.wake_tx.send(IndexBuildBatch {
                tables_data: std::collections::HashMap::new(),
            });
        }
        if let Some(ref thread) = self.auto_flush_thread {
            thread
                .should_stop
                .store(true, std::sync::atomic::Ordering::Release);
            // Wake the auto-flush thread from its recv_timeout
            let _ = thread.flush_tx.send(());
        }
        if let Some(ref thread) = self.auto_checkpoint_thread {
            thread
                .should_stop
                .store(true, std::sync::atomic::Ordering::Release);
            thread.sleep.stop();
        }
    }

    /// Mark the async index pipeline as inactive. Called by close() AFTER the
    /// background threads have stopped and pending batches drained — from
    /// that point flush_all_indexes() is safe to run (it early-returns while
    /// the flag is set), so checkpoint persists vector/text/column indexes
    /// instead of silently dropping them.
    pub(crate) fn mark_index_pipeline_stopped(&self) {
        self.is_pipeline_active
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Wait for background threads to actually finish after signaling stop.
    /// Returns true if all threads stopped within the timeout.
    pub(crate) fn wait_for_background_threads_stop(&self, timeout: std::time::Duration) -> bool {
        let start = std::time::Instant::now();
        loop {
            let mut all_done = true;

            if let Some(ref thread) = self.index_builder_thread {
                if let Some(ref handle) = thread.handle {
                    if !handle.is_finished() {
                        all_done = false;
                    }
                }
            }

            if let Some(ref thread) = self.auto_flush_thread {
                if let Some(ref handle) = thread.handle {
                    if !handle.is_finished() {
                        all_done = false;
                    }
                }
            }

            if let Some(ref thread) = self.auto_checkpoint_thread {
                if let Some(ref handle) = thread.handle {
                    if !handle.is_finished() {
                        all_done = false;
                    }
                }
            }

            if all_done {
                return true;
            }

            if start.elapsed() > timeout {
                warn_log!(
                    "[wait_for_background_threads_stop] Timed out after {:?}",
                    timeout
                );
                return false;
            }

            // A thread that was signalled exits right away; one that is still
            // finishing work takes longer. Poll finely while it can matter.
            let elapsed = start.elapsed();
            std::thread::sleep(if elapsed < std::time::Duration::from_millis(100) {
                std::time::Duration::from_millis(1)
            } else {
                std::time::Duration::from_millis(10)
            });
        }
    }

    /// 🚀 强制 join 所有后台线程（阻塞直到退出）。
    /// 当 wait_for_background_threads_stop 超时时调用——确保 index-builder
    /// 退出释放 lsm_engine Arc，否则 LSM 线程泄漏（累积导致死锁）。
    /// take() 出 JoinHandle 并 join，最多等 join_timeout。
    pub(crate) fn join_background_threads(&self, join_timeout: std::time::Duration) {
        let try_join = |handle_opt: &Option<std::thread::JoinHandle<()>>, name: &str| {
            if let Some(handle) = handle_opt {
                if !handle.is_finished() {
                    // 线程还在跑——给它一点时间自然退出（should_stop 已设）。
                    // 不能 take()+join()（handle 在 &self 上不可变借用），用轮询。
                    let deadline = std::time::Instant::now() + join_timeout;
                    while !handle.is_finished() && std::time::Instant::now() < deadline {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    if !handle.is_finished() {
                        warn_log!(
                            "[join_background_threads] {} still running after {:?}",
                            name,
                            join_timeout
                        );
                    }
                }
            }
        };

        if let Some(ref thread) = self.index_builder_thread {
            try_join(&thread.handle, "index-builder");
        }
        if let Some(ref thread) = self.auto_flush_thread {
            try_join(&thread.handle, "auto-flush");
        }
        if let Some(ref thread) = self.auto_checkpoint_thread {
            try_join(&thread.handle, "auto-checkpoint");
        }
    }

    /// Clone self for callback (only what's needed)
    pub(crate) fn clone_for_callback(&self) -> Self {
        Self {
            path: self.path.clone(),
            wal: self.wal.clone(),
            lsm_engine: self.lsm_engine.clone(),
            timestamp_index: self.timestamp_index.clone(),
            next_row_id: self.next_row_id.clone(),
            // The same set: a checkpoint run by a background thread cuts the
            // same WAL.
            dropped_in_wal: self.dropped_in_wal.clone(),
            write_lsn: self.write_lsn.clone(),
            write_lock: self.write_lock.clone(),
            autocommit_locks: self.autocommit_locks.clone(),
            table_auto_increment: self.table_auto_increment.clone(), // 🚀 Phase 4
            num_partitions: self.num_partitions,
            txn_coordinator: self.txn_coordinator.clone(),
            version_store: self.version_store.clone(),
            pending_updates: self.pending_updates.clone(),
            index_build_errors: self.index_build_errors.clone(),
            flush_errors: self.flush_errors.clone(),
            vector_indexes: self.vector_indexes.clone(),
            ioctree_indexes: self.ioctree_indexes.clone(),
            text_indexes: self.text_indexes.clone(),
            dataset_refs: self.dataset_refs.clone(),
            column_indexes: self.column_indexes.clone(),
            columnar_store: self.columnar_store.clone(),
            columnar_sstables: self.columnar_sstables.clone(),
            columnar_write_bufs: self.columnar_write_bufs.clone(),
            col_segment_stores: self.col_segment_stores.clone(),
            col_manifest: self.col_manifest.clone(),
            meta_store: self.meta_store.clone(),
            read_only: self.read_only,
            pk_lookup: self.pk_lookup.clone(),
            table_row_count: self.table_row_count.clone(),
            row_commit_ts: self.row_commit_ts.clone(),
            row_commit_clock: self.row_commit_clock.clone(),
            table_registry: self.table_registry.clone(),
            index_registry: self.index_registry.clone(), // 🆕
            row_cache: self.row_cache.clone(),
            index_update_strategy: self.index_update_strategy.clone(),
            query_timeout_secs: self.query_timeout_secs, // 🚀 P0
            pk_lookup_capacity: self.pk_lookup_capacity,
            column_index_buffer_size: self.column_index_buffer_size,
            max_result_rows: self.max_result_rows,
            compact_storage: self.compact_storage,
            col_cache_budget_mb: self.col_cache_budget_mb,
            vector_cache_budget_mb: self.vector_cache_budget_mb,
            is_flushing: self.is_flushing.clone(),
            is_pipeline_active: self.is_pipeline_active.clone(), // shared — clones see true when pipeline runs
            vector_rebuild_active: self.vector_rebuild_active.clone(),
            vector_index_health: self.vector_index_health.clone(),
            pending_index_batches: self.pending_index_batches.clone(),
            checkpoint_mutex: self.checkpoint_mutex.clone(),
            is_closed: self.is_closed.clone(),
            auto_checkpoint_thread: None, // Don't clone thread (only owned by original)
            index_build_tx: None,         // Don't clone sender (only owned by original)
            index_builder_thread: None,   // Don't clone thread (only owned by original)
            auto_flush_thread: None,      // Don't clone thread (only owned by original)
            _lock_file: std::sync::Mutex::new(None), // Don't clone lock (only owned by original)
            lock_is_shared: false,
            _is_clone: true, // Skip Drop checkpoint for clones
        }
    }

    /// Open an existing database
    /// Open an existing database with default configuration
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        Self::open_with_config(path, DBConfig::default())
    }

    /// Open an existing database with custom configuration
    ///
    /// Use this to apply edge-optimized settings when reopening:
    /// ```ignore
    /// let config = DBConfig::for_edge();
    /// let db = MoteDB::open_with_config("data.mote", config)?;
    /// ```
    pub fn open_with_config<P: AsRef<Path>>(path: P, config: DBConfig) -> Result<Self> {
        crate::configure_allocator_decay();
        config.validate()?;
        let path = path.as_ref();
        let db_path = Self::resolve_open_path(path);

        // 🔒 Acquire exclusive file lock to prevent concurrent opens.
        // 🔑 容器模式: NO lock — read-only opens must coexist (many readers
        // share one extraction cache) and nothing is mutated.
        let lock_file = if config.strict_clean_open {
            // 🔒 B1: 活动目录共享只读 —— SH 锁（与写者 EX 互斥、与只读者并存）。
            Some(Self::acquire_lock_shared(&db_path)?)
        } else if config.read_only {
            // 容器模式: 无锁（解包副本，天然只读）。
            None
        } else {
            Some(Self::acquire_lock(&db_path)?)
        };

        // 🔒 Crash-evidence gate (v0.12.9): a clean Drop flushes the FTS
        // indexes and stamps this marker. Its absence ⇒ index durability is
        // suspect (crash / kill -9) ⇒ the stale-count check in the rebuild
        // loop below runs and rebuilds on mismatch. Captured BEFORE removal
        // (a crash mid-open must never leave a stale marker behind).
        // P3 file-layout: the flag lives in meta.bin's header; the P1-era
        // marker FILES (`.clean_close`, legacy `fts_indexes.fresh`) are
        // still honored once for databases last closed by an older build.
        let meta_store = Arc::new(crate::database::meta_store::MetaStore::open_or_migrate(
            &db_path,
        )?);
        let clean_close_marker = db_path.join(".clean_close");
        let legacy_marker = db_path.join("fts_indexes.fresh");
        // 🔑 容器模式 trusted-clean: the container was quiesced + checkpointed
        // at export — skip the crash-verify path (which would rebuild/flush
        // indexes, i.e. WRITE into the extraction cache).
        let clean_close = config.read_only
            || meta_store.clean_close()
            || clean_close_marker.exists()
            || legacy_marker.exists();
        // Consume durably — a crash mid-open must not re-observe `clean`.
        // 🔑 容器模式: skip — RO never writes, the extraction cache is scratch.
        if !config.read_only {
            meta_store.set_clean_close(false)?;
        }
        let _ = std::fs::remove_file(&clean_close_marker);
        let _ = std::fs::remove_file(&legacy_marker);

        // 🎯 统一目录结构：从 {name}.mote/ 目录读取
        let wal_path = db_path.join("wal");
        let lsm_dir = db_path.join("lsm");
        let indexes_dir = db_path.join("indexes");

        // Use config instead of hardcoded default
        let num_partitions = config.num_partitions;

        // 🔴 0.18.8: every partition file the log has, or no open. A database
        // opened with fewer partitions than it was written with read the files
        // `0..num_partitions` only: what the others still held — every row
        // acknowledged since the last checkpoint, after a crash — was never
        // replayed, without an error, and the next checkpoint let it go.
        let beyond = crate::txn::wal::partitions_beyond(&wal_path, num_partitions)?;
        if let Some(&highest) = beyond.last() {
            let mut at_least = num_partitions.max(1) as u32;
            while at_least <= highest as u32 {
                at_least *= 2;
            }
            return Err(StorageError::InvalidData(format!(
                "the write-ahead log holds partition files up to partition {highest}, beyond \
                 num_partitions = {num_partitions}: the database was written with more \
                 partitions, and opening it with fewer would drop what those files still hold. \
                 Open it with num_partitions = {at_least} (or any higher power of two) and run \
                 CHECKPOINT or close() before lowering the setting"
            )));
        }

        // Open or create WAL (pass user config — fixes config loss on reopen)
        let wal_config = crate::txn::wal::WALConfig::from(config.wal_config.clone());
        // 🔒 B1 共享只读: 只读打开（缺失分区不落文件、无后台线程; 干净
        // 目录的 wal/ 可能整个不存在——P1 惰性布局，不创建）。
        let wal = if config.strict_clean_open {
            Arc::new(WALManager::open_readonly(&wal_path, num_partitions)?)
        } else if wal_path.exists() {
            Arc::new(WALManager::open_with_config(
                &wal_path,
                num_partitions,
                wal_config,
            )?)
        } else {
            std::fs::create_dir_all(&wal_path)?;
            Arc::new(WALManager::create_with_config(
                &wal_path,
                num_partitions,
                wal_config,
            )?)
        };

        // Replay WAL records into LSM Engine.
        // Safety: In MoteDB's embedded single-process model, WAL records from committed
        // transactions are written atomically via batch_append(). Uncommitted records
        // (crash mid-batch) are detected by checksum verification and skipped.
        // TimeSeries data is replayed separately into the columnar store below.
        // 🔴 0.18.8: partitions in number order — the same at every open.
        // `recover()` hands back a HashMap: its order changed from open to
        // open, and every loop below replays one partition after another
        // (timestamps are given out in replay order, newest wins). A key's
        // records sit in its own partition, so they keep their order either
        // way. What this settles is the WAL 0.18.7 left behind: a multi-row
        // INSERT wrote its whole batch to partition 0 and the DELETE of one of
        // its rows to the row's own partition — with partition 0 replayed
        // last, the deleted row was back.
        let recovered_records: std::collections::BTreeMap<
            crate::types::PartitionId,
            Vec<WALRecord>,
        > = wal.recover()?.into_iter().collect();

        // 🔑 P1 lazy-file layout: open the persisted timestamp index ONLY if
        // the file exists (missing ⟺ no TIMESTAMP-first row was ever indexed
        // in any run). Never materialize it merely to count an empty tree.
        if !config.strict_clean_open {
            std::fs::create_dir_all(&indexes_dir)?;
        }
        let timestamp_storage = indexes_dir.join("timestamp.idx");
        let timestamp_index =
            crate::database::indexes::timestamp::LazyTsIndex::new(timestamp_storage.clone());
        // 🔴 0.18.8: opened here so that the first statement finds it — the lazy
        // handle is empty until then. No longer counted: its length was taken as
        // the highest row id, and it holds an entry per row with a timestamp of
        // EVERY table, keyed or not.
        if timestamp_storage.exists() {
            timestamp_index.ensure()?;
        }

        // 🔴 0.18.8: the highest INTERNAL row id — the row id of a table that keeps
        // its rows under such ids (no integer primary key). The row id of a table
        // with an integer primary key is the key itself and is not counted.
        // Read here from the WAL and further down from the segments. Until now
        // every row id counted: one row under key 4294967295 anywhere, and after
        // a reopen the counter stood at 2^32 — every table without an integer
        // primary key was out of ids (0.18.7 wrapped round and wrote over its
        // first rows; `pk_key` turns that into an error).
        let mut max_row_id: u64 = 0;

        // Open LSM-Tree storage engine
        if !config.strict_clean_open {
            std::fs::create_dir_all(&lsm_dir)?;
        }
        // Use edge-optimized LSM config if memtable_size_limit differs from default
        let lsm_config = crate::storage::lsm::LSMConfig::from_db_config(&config.lsm_config);
        let lsm_engine = Arc::new(LSMEngine::new(lsm_dir, lsm_config)?);

        // Load table registry BEFORE WAL replay so we can resolve table_name → table_id
        // for correct composite key construction.
        let table_registry = Arc::new(TableRegistry::new_with_meta(&db_path, meta_store.clone())?);
        table_registry.ensure_default_table_id()?;
        // Whether the rows of `table_name` live under internal ids — the WAL records
        // of the others do not count towards the row id counter.
        let uses_internal_ids = |table_name: &str| -> bool {
            table_registry
                .get_table(table_name)
                .map(|s| crate::database::pk_key::integer_pk_position(&s).is_none())
                // A table the catalog does not know: counted, to be on the safe side.
                .unwrap_or(true)
        };

        // Replay WAL records into LSM Engine using stable table_id
        debug_log!("[database] 恢复 WAL 记录到 LSM Engine...");
        let mut _recovered_count = 0;

        // Phase 1: Analysis — determine which transactions committed
        let mut committed_txns: std::collections::HashSet<u64> = std::collections::HashSet::new();
        let mut active_txns: std::collections::HashSet<u64> = std::collections::HashSet::new();
        // 🔴 0.18.8: tables the WAL still has records of that are gone — dropped
        // before the crash. The records are skipped below; they stay in the WAL
        // until it is cut, and a table made again under the name before that
        // would take them (see `dropped_in_wal`).
        let mut dropped_in_wal: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        for records in recovered_records.values() {
            for record in records {
                if let Some(name) = record.table_name() {
                    if table_registry.get_table(name).is_err() {
                        dropped_in_wal.insert(name.to_string());
                    }
                }
                match record {
                    WALRecord::Begin { txn_id, .. } => {
                        active_txns.insert(*txn_id);
                    }
                    WALRecord::Commit { txn_id, .. } => {
                        active_txns.remove(txn_id);
                        committed_txns.insert(*txn_id);
                    }
                    WALRecord::Rollback { txn_id } => {
                        active_txns.remove(txn_id);
                    }
                    _ => {}
                }
            }
        }

        // Update timestamp index — only for committed/auto-commit records.
        // Mirrors the live write path (crud.rs index_row_timestamp /
        // unindex_row_timestamp): the FIRST Timestamp value anywhere in the
        // row, not just column 0, and deletes/updates retract the old entry
        // so a replayed tail cannot resurrect ghost row ids.
        {
            let ts_of = |row: &crate::types::Row| -> Option<u64> {
                row.iter().find_map(|v| match v {
                    crate::types::Value::Timestamp(ts) => Some(ts.as_micros_u64()),
                    _ => None,
                })
            };
            // 🔑 Schema-aware decode: decode_any is width-fixed but types
            // are guessed (Timestamp reads as Integer), which silently
            // skipped this index.
            let decode_raw = |table_name: &str, raw: &[u8]| -> Option<crate::types::Row> {
                let col_types = table_registry
                    .get_table(table_name)
                    .map(|s| s.col_types().to_vec())
                    .unwrap_or_default();
                crate::storage::row_format::decode(raw, &col_types).ok()
            };
            let apply = |row_id: RowId, old_ts: Option<u64>, new_ts: Option<u64>| -> Result<()> {
                if old_ts.is_none() && new_ts.is_none() {
                    return Ok(());
                }
                let ts_idx = timestamp_index.ensure()?;
                let mut guard = ts_idx.write();
                if let Some(ts) = old_ts {
                    let _ = guard.remove_entry(ts, row_id);
                }
                if let Some(ts) = new_ts {
                    if let Err(e) = guard.insert(ts, row_id) {
                        warn_log!(
                            "[Recovery] Timestamp index insert failed for row {}: {}",
                            row_id,
                            e
                        );
                    }
                }
                Ok(())
            };
            for records in recovered_records.values() {
                for record in records {
                    let committed = |txn_id: &crate::txn::version_store::TransactionId| {
                        *txn_id == 0 || committed_txns.contains(txn_id)
                    };
                    match record {
                        WALRecord::Insert {
                            table_name,
                            row_id,
                            data,
                            txn_id,
                            ..
                        } => {
                            if uses_internal_ids(table_name) {
                                max_row_id = max_row_id.max(*row_id);
                            }
                            if committed(txn_id) {
                                apply(*row_id, None, ts_of(data))?;
                            }
                        }
                        WALRecord::InsertRaw {
                            table_name,
                            row_id,
                            raw_data,
                            txn_id,
                            ..
                        } => {
                            if uses_internal_ids(table_name) {
                                max_row_id = max_row_id.max(*row_id);
                            }
                            if committed(txn_id) {
                                let new_ts =
                                    decode_raw(table_name, raw_data).and_then(|r| ts_of(&r));
                                apply(*row_id, None, new_ts)?;
                            }
                        }
                        WALRecord::Update {
                            row_id,
                            old_data,
                            new_data,
                            txn_id,
                            ..
                        } => {
                            if committed(txn_id) {
                                apply(*row_id, ts_of(old_data), ts_of(new_data))?;
                            }
                        }
                        WALRecord::UpdateRaw {
                            table_name,
                            row_id,
                            raw_old,
                            raw_new,
                            txn_id,
                            ..
                        } => {
                            if committed(txn_id) {
                                let old_ts =
                                    decode_raw(table_name, raw_old).and_then(|r| ts_of(&r));
                                let new_ts =
                                    decode_raw(table_name, raw_new).and_then(|r| ts_of(&r));
                                apply(*row_id, old_ts, new_ts)?;
                            }
                        }
                        WALRecord::Delete {
                            row_id,
                            old_data,
                            txn_id,
                            ..
                        } => {
                            if committed(txn_id) {
                                // 🔴 0.18.8: a DELETE record names the row by
                                // its composite key — the table id above the row
                                // id — where every other record names the row
                                // id. (An autocommit DELETE does so still; a log
                                // written before the native record format did
                                // for every DELETE, and this arm reads those.)
                                // The loops below cut it down; this one handed
                                // it to the index as it was, the entry of the
                                // deleted row was never removed, and after a
                                // reopen `query_timestamp_range` answered with a
                                // row that is gone.
                                apply(*row_id & 0xFFFFFFFF, ts_of(old_data), None)?;
                            }
                        }
                        WALRecord::DeleteRaw {
                            table_name,
                            row_id,
                            raw_old,
                            txn_id,
                            ..
                        } => {
                            if committed(txn_id) {
                                let old_ts =
                                    decode_raw(table_name, raw_old).and_then(|r| ts_of(&r));
                                // The row is named by its composite key
                                // here, see the `Delete` arm above.
                                apply(*row_id & 0xFFFFFFFF, old_ts, None)?;
                            }
                        }
                        _ => {}
                    }
                }
            }
        }

        // Initialize write_lsn early for WAL recovery replay.
        // Must exceed any pre-existing timestamp AND the persisted LSN from
        // the last checkpoint (to survive clock regression across restarts).
        let current_micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as u64)
            .unwrap_or(1);
        let persisted_lsn = crate::database::meta_store::payload_as_u64(
            meta_store.load_section(crate::database::meta_store::MetaSection::Lsn),
        );
        // Migration fallback: a pre-P3 database persists its LSN in the
        // legacy `lsn_counter` file (consumed by MetaStore::open_or_migrate —
        // the section is already populated there).
        let init_lsn = current_micros
            .max(max_row_id + 1)
            .max(persisted_lsn)
            .saturating_add(1_000_000);
        let recovery_lsn = Arc::new(AtomicU64::new(init_lsn));

        // Phase 2: Redo — replay into LSM + columnar buffers simultaneously.
        // Columnar data is finalized below; LSM provides backward compat.
        // Prepare columnar builders for all tables (pre-allocate before replay)
        let col_builders: Arc<
            DashMap<
                String,
                Arc<parking_lot::Mutex<crate::storage::lsm::columnar::ColumnarSSTableBuilder>>,
            >,
        > = Arc::new(DashMap::new());
        for table_name in table_registry.list_tables()? {
            if let Ok(schema) = table_registry.get_table(&table_name) {
                let indexes_dir = db_path.join("indexes");
                std::fs::create_dir_all(&indexes_dir).ok();
                let col_path = indexes_dir.join(format!("{}_col.sst", &table_name));
                let builder = crate::storage::lsm::columnar::ColumnarSSTableBuilder::new(
                    col_path,
                    schema.col_types().to_vec(),
                );
                col_builders.insert(
                    table_name.clone(),
                    Arc::new(parking_lot::Mutex::new(builder)),
                );
            }
        }

        // 🔑 收集已提交的 DELETE 记录，供 ColSegmentStore 重建后回放 tombstone。
        // 旧代码 DeleteRaw/Delete 只写 LSM，但 ColSegmentStore（现代表 source of truth）
        // 的扫描路径不读 LSM tombstone —— 重启后从 columnar_ms/ 重建时没有删除标记，
        // 导致已删除行"复活"。这里先收集，待 ColSegmentStore 创建后回放。
        // 字段：(table_name, composite_key)

        for records in recovered_records.values() {
            for record in records {
                match record {
                    WALRecord::InsertRaw {
                        table_name,
                        row_id,
                        raw_data,
                        txn_id,
                        ..
                    } => {
                        if *txn_id != 0 && !committed_txns.contains(txn_id) {
                            continue;
                        }
                        let table_id = table_registry.get_table_id(table_name).unwrap_or(0);
                        let composite_key = ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF);
                        let ts = recovery_lsn.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let value = crate::storage::lsm::Value::new(raw_data.clone(), ts);
                        lsm_engine.put(composite_key, value)?;
                        // Also write to columnar buffer
                        if let Some(builder_arc) = col_builders.get(table_name) {
                            // 🔑 Schema-aware decode (decode_any misreads types).
                            let col_types = table_registry
                                .get_table(table_name)
                                .map(|s| s.col_types().to_vec())
                                .unwrap_or_default();
                            if let Ok(row) =
                                crate::storage::row_format::decode(raw_data, &col_types)
                            {
                                let key = (table_id as u64) << 32 | (*row_id & 0xFFFFFFFF);
                                let _ = builder_arc.value().lock().add_values(key, ts, false, &row);
                            }
                        }
                        _recovered_count += 1;
                    }
                    WALRecord::Insert {
                        table_name,
                        row_id,
                        data,
                        txn_id,
                        ..
                    } => {
                        if *txn_id != 0 && !committed_txns.contains(txn_id) {
                            continue;
                        }
                        let table_id = table_registry.get_table_id(table_name).unwrap_or(0);
                        let composite_key = ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF);
                        let row_data = bincode::serialize(data)?;
                        let ts = recovery_lsn.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let value = crate::storage::lsm::Value::new(row_data, ts);
                        lsm_engine.put(composite_key, value)?;
                        if let Some(builder_arc) = col_builders.get(table_name) {
                            let key = (table_id as u64) << 32 | (*row_id & 0xFFFFFFFF);
                            let _ = builder_arc.value().lock().add_values(key, ts, false, data);
                        }
                        _recovered_count += 1;
                    }
                    WALRecord::UpdateRaw {
                        table_name,
                        row_id,
                        raw_new,
                        txn_id,
                        ..
                    } => {
                        if *txn_id != 0 && !committed_txns.contains(txn_id) {
                            continue;
                        }
                        let table_id = table_registry.get_table_id(table_name).unwrap_or(0);
                        let composite_key = ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF);
                        let ts = recovery_lsn.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let value = crate::storage::lsm::Value::new(raw_new.clone(), ts);
                        lsm_engine.put(composite_key, value)?;
                        if let Some(builder_arc) = col_builders.get(table_name) {
                            // 🔑 Schema-aware decode (decode_any misreads types).
                            let col_types = table_registry
                                .get_table(table_name)
                                .map(|s| s.col_types().to_vec())
                                .unwrap_or_default();
                            if let Ok(row) = crate::storage::row_format::decode(raw_new, &col_types)
                            {
                                let key = (table_id as u64) << 32 | (*row_id & 0xFFFFFFFF);
                                let _ = builder_arc.value().lock().add_values(key, ts, false, &row);
                            }
                        }
                        _recovered_count += 1;
                    }
                    WALRecord::Update {
                        table_name,
                        row_id,
                        new_data,
                        txn_id,
                        ..
                    } => {
                        if *txn_id != 0 && !committed_txns.contains(txn_id) {
                            continue;
                        }
                        let table_id = table_registry.get_table_id(table_name).unwrap_or(0);
                        let composite_key = ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF);
                        let row_data = bincode::serialize(new_data)?;
                        let ts = recovery_lsn.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let value = crate::storage::lsm::Value::new(row_data, ts);
                        lsm_engine.put(composite_key, value)?;
                        if let Some(builder_arc) = col_builders.get(table_name) {
                            let key = (table_id as u64) << 32 | (*row_id & 0xFFFFFFFF);
                            let _ = builder_arc
                                .value()
                                .lock()
                                .add_values(key, ts, false, new_data);
                        }
                        _recovered_count += 1;
                    }
                    WALRecord::DeleteRaw {
                        table_name,
                        row_id,
                        txn_id,
                        ..
                    } => {
                        if *txn_id != 0 && !committed_txns.contains(txn_id) {
                            continue;
                        }
                        let table_id = table_registry.get_table_id(table_name).unwrap_or(0);
                        let composite_key = ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF);
                        let ts = recovery_lsn.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        lsm_engine.delete(composite_key, ts)?;
                        _recovered_count += 1;
                    }
                    WALRecord::Delete {
                        table_name,
                        row_id,
                        txn_id,
                        ..
                    } => {
                        if *txn_id != 0 && !committed_txns.contains(txn_id) {
                            continue;
                        }
                        let table_id = table_registry.get_table_id(table_name).unwrap_or(0);
                        let composite_key = ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF);

                        let ts = recovery_lsn.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        lsm_engine.delete(composite_key, ts)?;
                        _recovered_count += 1;
                    }
                    _ => {}
                }
            }
        }
        debug_log!(
            "[database] WAL 恢复完成，恢复了 {} 条记录",
            _recovered_count
        );

        // Create version store and transaction coordinator
        let version_store = Arc::new(VersionStore::new());
        let txn_coordinator = Arc::new(TransactionCoordinator::new(version_store.clone()));

        // 🆕 Load index metadata registry first (needed for metric info)
        let index_registry = Arc::new(
            crate::database::index_metadata::IndexRegistry::new_with_meta(
                &db_path,
                meta_store.clone(),
            ),
        );
        // 🔑 Tables that got WAL-replayed rows (committed inserts/updates/
        // deletes). Decides whether on-disk indexes are stale (crash
        // recovery ⇒ rebuild) or current (clean close flushed them ⇒ load
        // as-is). Keeps clean reopen O(recovered) instead of O(table).
        let replayed_tables: std::collections::HashSet<String> = {
            let mut set = std::collections::HashSet::new();
            for records in recovered_records.values() {
                for record in records {
                    let table = match record {
                        WALRecord::Insert {
                            table_name, txn_id, ..
                        }
                        | WALRecord::InsertRaw {
                            table_name, txn_id, ..
                        }
                        | WALRecord::Update {
                            table_name, txn_id, ..
                        }
                        | WALRecord::UpdateRaw {
                            table_name, txn_id, ..
                        }
                        | WALRecord::Delete {
                            table_name, txn_id, ..
                        }
                        | WALRecord::DeleteRaw {
                            table_name, txn_id, ..
                        } => {
                            if *txn_id != 0 && !committed_txns.contains(txn_id) {
                                continue;
                            }
                            table_name.clone()
                        }
                        _ => continue,
                    };
                    set.insert(table);
                }
            }
            set
        };

        if let Err(e) = index_registry.load() {
            debug_log!(
                "[database] ⚠️ Failed to load index_metadata: {:?}. Indexes will need rebuild.",
                e
            );
            // Not fatal — indexes can be rebuilt, but user should be warned
        }

        // 🔴 0.18.7: 0.18.6 及更早的 Rust API（create_column_index / create_vector_index /
        // create_text_index）建索引不登记。`indexes/` 里有文件、登记表里没有的, 名字认得出
        // 表和列的就补上登记项 —— 之后 SHOW INDEXES / DROP INDEX / DROP TABLE / WAL 重放
        // 之后的重建都对它生效。只读模式不补（登记要写元数据）。
        let adopted_indexes: Vec<(String, crate::database::index_metadata::IndexType)> =
            if config.read_only || config.strict_clean_open {
                Vec::new()
            } else {
                crate::database::index_metadata::adopt_unregistered_indexes(
                    &indexes_dir,
                    &index_registry,
                    &table_registry,
                )
            };

        // Load existing vector indexes (using metric from registry)
        let vector_indexes = Self::load_vector_indexes(&db_path, &index_registry)?;

        // Load existing text indexes
        let text_indexes = Self::load_text_indexes(
            &db_path,
            &index_registry,
            &replayed_tables,
            config.read_only,
        )?;

        // Load existing i-Octree indexes
        let ioctree_indexes = Self::load_ioctree_indexes(&db_path)?;

        // Load existing column indexes
        let column_indexes = Self::load_column_indexes(&db_path, &index_registry)?;

        // 🚀 P1: Create row cache (use config or default 10000)
        let row_cache = Arc::new(RowCache::new(config.row_cache_size.unwrap_or(10000)));

        // Shared row ID counter (initialized from WAL replay)
        let next_row_id = Arc::new(AtomicU64::new(max_row_id + 1));

        // Reuse the recovery_lsn as the database's write_lsn (it's already initialized high enough)
        let write_lsn = recovery_lsn;

        // Create columnar store for TimeSeries tables
        let columnar_dir = db_path.join("columnar");

        // Clean up leftover .mcdb.tmp files from interrupted columnar segment writes.
        // These are safe to delete because they were never registered with a SegmentManager.
        if columnar_dir.exists() {
            if let Ok(entries) = std::fs::read_dir(&columnar_dir) {
                for entry in entries.flatten() {
                    let sub_dir = entry.path();
                    if sub_dir.is_dir() {
                        if let Ok(sub_entries) = std::fs::read_dir(&sub_dir) {
                            for sub_entry in sub_entries.flatten() {
                                let path = sub_entry.path();
                                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                                    if name.ends_with(".mcdb.tmp") {
                                        debug_log!(
                                            "[database] Cleaning up temp columnar segment: {:?}",
                                            path
                                        );
                                        let _ = std::fs::remove_file(&path);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // 🔑 P2 global layout: fold legacy per-table manifests into the single
        // global columnar_ms/MANIFEST (no-op when already migrated).
        let name_to_id: std::collections::HashMap<String, u32> = table_registry
            .list_tables()?
            .into_iter()
            .filter_map(|n| table_registry.get_table_id(&n).ok().map(|id| (n, id)))
            .collect();
        let col_manifest = crate::storage::col_segment::migrate_to_global(&db_path, &name_to_id)?;
        let columnar_store = Arc::new(crate::storage::ColumnarStore::create(
            &columnar_dir,
            config.columnar_config.clone(),
            next_row_id.clone(),
            table_registry.clone(),
        )?);

        // 🔑 方案 E: legacy ColumnarStore is retained read-only for one
        // purpose — migrating pre-v0.15 TimeSeries .mcdb data into the
        // unified ColSegmentStore (below, after stores are created).
        for table_name in table_registry.list_tables()? {
            if let Ok(schema) = table_registry.get_table(&table_name) {
                if schema.table_type == crate::types::TableType::TimeSeries {
                    if let Ok(table_id) = table_registry.get_table_id(&table_name) {
                        if let Err(e) = columnar_store.register_table(table_id, &schema) {
                            debug_log!(
                                "[database] ⚠️ Failed to register columnar table '{}': {:?}",
                                table_name,
                                e
                            );
                        }
                    }
                }
            }
        }

        // Set WAL on columnar store for crash recovery
        columnar_store.set_wal(wal.clone());

        let mut db = Self {
            path: db_path,
            wal,
            lsm_engine: lsm_engine.clone(),
            timestamp_index,
            row_commit_ts: Arc::new(DashMap::new()),
            row_commit_clock: Arc::new(AtomicU64::new(1)),
            next_row_id,
            dropped_in_wal: Arc::new(std::sync::Mutex::new(dropped_in_wal)),
            write_lsn,
            write_lock: Arc::new(parking_lot::Mutex::new(())),
            autocommit_locks: Arc::new(
                (0..32)
                    .map(|_| Arc::new(parking_lot::Mutex::new(())))
                    .collect(),
            ),
            table_auto_increment: Arc::new(DashMap::new()),
            num_partitions,
            txn_coordinator,
            version_store,
            pending_updates: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            vector_indexes: Arc::new(Self::hashmap_to_dashmap(vector_indexes)),
            ioctree_indexes: Arc::new(Self::hashmap_to_dashmap(ioctree_indexes)),
            text_indexes: Arc::new(Self::hashmap_to_dashmap(text_indexes)),
            dataset_refs: Arc::new(DashMap::new()),
            column_indexes: Arc::new(Self::hashmap_to_dashmap(column_indexes)),
            columnar_store,
            columnar_sstables: Arc::new(DashMap::new()),
            columnar_write_bufs: Arc::new(DashMap::new()),
            col_segment_stores: Arc::new(DashMap::new()),
            col_manifest,
            meta_store: meta_store.clone(),
            read_only: config.read_only,
            pk_lookup: Arc::new(DashMap::new()),
            table_row_count: Arc::new(DashMap::new()),
            table_registry,
            index_registry,
            row_cache,
            index_update_strategy: config.index_update_strategy.clone(),
            query_timeout_secs: config.query_timeout_secs,
            pk_lookup_capacity: config.pk_lookup_capacity,
            column_index_buffer_size: config.column_index_buffer_size,
            max_result_rows: config.max_result_rows,
            compact_storage: config.compact_storage,
            col_cache_budget_mb: config.col_cache_budget_mb,
            vector_cache_budget_mb: config.vector_cache_budget_mb,
            is_flushing: Arc::new(AtomicBool::new(false)),
            is_pipeline_active: Arc::new(AtomicBool::new(false)),
            vector_rebuild_active: Arc::new(AtomicBool::new(false)),
            vector_index_health: Arc::new(Default::default()),
            pending_index_batches: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            index_build_errors: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            flush_errors: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            checkpoint_mutex: Arc::new(Mutex::new(())),
            is_closed: Arc::new(AtomicBool::new(false)),
            auto_checkpoint_thread: None,
            index_build_tx: None,
            index_builder_thread: None,
            auto_flush_thread: None,
            _lock_file: std::sync::Mutex::new(lock_file),
            lock_is_shared: config.strict_clean_open,
            _is_clone: false,
        };

        // Recover ColSegmentStore: scan columnar_ms/ for table dirs, replay
        // MANIFEST, load segments. Ensures data survives restart (ACID).
        let ms_dir = db.path.join("columnar_ms");
        if ms_dir.exists() {
            if let Ok(entries) = std::fs::read_dir(&ms_dir) {
                for entry in entries.flatten() {
                    if let Ok(meta) = entry.metadata() {
                        if meta.is_dir() {
                            let table_name = entry.file_name().to_string_lossy().to_string();
                            if let Ok(schema) = db.table_registry.get_table(&table_name) {
                                // 🔑 TimeSeries tables are served by the
                                let col_types = schema.col_types().to_vec();
                                let table_id = db
                                    .table_registry
                                    .get_table_id(&table_name)
                                    .unwrap_or(crate::storage::col_segment::LOCAL_TABLE_ID);
                                if let Ok(store) =
                                    crate::storage::col_segment::ColSegmentStore::create(
                                        &db.path,
                                        &table_name,
                                        col_types,
                                        Some((db.col_manifest.clone(), table_id)),
                                    )
                                {
                                    // 🔒 B1 共享只读: strictly-no-mutation 恢复
                                    //（脏目录报错而非修复）。
                                    if config.strict_clean_open {
                                        if let Err(e) = store.recover_from_disk_strict_clean() {
                                            return Err(crate::error::StorageError::InvalidData(
                                                format!(
                                                    "shared read-only open: {} \
                                                     (open the database read-write once, \
                                                     or CHECKPOINT, then retry)",
                                                    e
                                                ),
                                            ));
                                        }
                                    } else {
                                        store.recover_from_disk();
                                    }
                                    // 🚀 P0-1: 不在启动时强制 compaction。
                                    // prepare_for_query()（store.rs:474）会在首次查询时
                                    // 按需 compaction（segment_count >= 3 触发）+ 预加载单
                                    // segment file_data。启动时强制全量合并是 O(N) 写放大，
                                    // 是冷启动最大开销，且查询路径已能自动处理多 segment。
                                    store.set_compact_storage(db.compact_storage);
                                    store.set_col_cache_budget(
                                        db.col_cache_budget_mb
                                            .map(|mb| mb.saturating_mul(1024 * 1024))
                                            .unwrap_or(
                                                crate::storage::col_segment::DEFAULT_COL_CACHE_BUDGET_BYTES,
                                            ),
                                    );
                                    store.set_vector_cache_budget(
                                        db.vector_cache_budget_mb
                                            .map(|mb| mb.saturating_mul(1024 * 1024))
                                            .unwrap_or(
                                                crate::storage::col_segment::DEFAULT_VECTOR_COL_CACHE_BUDGET_BYTES,
                                            ),
                                    );
                                    // 🔖 Dataset-GC filter on the open path:
                                    // this construction bypasses
                                    // get_or_create_col_segment_store, and
                                    // without the filter a later sync would
                                    // delete COMMIT DATASET-pinned segments.
                                    let refs = db.dataset_refs.clone();
                                    let tname = table_name.clone();
                                    store.set_gc_filter(std::sync::Arc::new(move |id: u64| {
                                        refs.get(&tname).is_some_and(|set| set.contains(&id))
                                    }));
                                    db.col_segment_stores.insert(table_name, store);
                                }
                            }
                        }
                    }
                }
            }
            // 🔴 round-17: drop STALE legacy columnar entries for
            // ColSegmentStore tables. The "ensure columnar SSTable exists"
            // block below builds one from the WAL-redo LSM — for store-served
            // tables that is a SECOND materialization of the same rows
            // coexisting with the authoritative store. Readers consulting
            // both sources emitted every row twice (kill-recovery
            // double-visibility: 8 seed rows reopened as 16). The store is
            // authoritative; sync_col_segment_to_sstables re-populates the
            // legacy map on demand from the store's latest segment.
            for entry in db.col_segment_stores.iter() {
                db.columnar_sstables.remove(entry.key());
            }
            // 🔑 Recover next_row_id from ColSegmentStore segments so that
            // post-reopen INSERTs don't reuse a row_id from a previous session.
            // Without this, the non-AUTO_INCREMENT row_id counter resets to 0/1
            // after reopen, causing key collisions and data loss (the 3-cycle
            // count=2 bug — cycle 3 reused row_id 1 instead of allocating 2).
            // 🔴 0.18.8: only the tables that keep their rows under internal ids. The
            // row id of a table with an integer primary key is the key itself — it
            // was counted too, and one big key anywhere left no id for the others.
            let max_seg_row_id = db
                .col_segment_stores
                .iter()
                .filter(|e| {
                    db.table_registry
                        .get_table(e.key())
                        .map(|s| crate::database::pk_key::integer_pk_position(&s).is_none())
                        .unwrap_or(true)
                })
                .map(|e| e.value().max_row_id())
                .max()
                .unwrap_or(0);
            let current = db.next_row_id.load(std::sync::atomic::Ordering::Relaxed);
            if max_seg_row_id + 1 > current {
                db.next_row_id
                    .store(max_seg_row_id + 1, std::sync::atomic::Ordering::Relaxed);
            }
        }

        // 🔑 Replay WAL-committed records for STANDARD tables into their
        // ColSegmentStore (the store the read path actually uses) — rows AND
        // delete tombstones in ONE ordered pass. The redo phase restores the
        // LSM and a legacy columnar buffer, but not col_segment_stores.
        //
        // Ordering: the same composite key always maps to the same WAL
        // partition, and each partition's records are sequential, so a
        // per-partition-ordered walk preserves per-key order — the delete of
        // a key replays AFTER its inserts/updates, and the single
        // flush_buffer() at the end dedups newest-wins per key. (Two separate
        // replay passes — tombstones first, rows second — resurrected deleted
        // rows: the row pass flushed a NEWER segment holding OLDER data;
        // found by the kill -9 update/delete crash-injection test.)
        // 🔑 方案 E: migrate pre-v0.15 TimeSeries .mcdb data into the unified
        // ColSegmentStore. The legacy ColumnarStore is opened read-only for
        // this one pass; a table with rows on disk AND an empty unified view
        // (no segments, empty buffer) gets its rows appended + flushed.
        // Idempotent: after migration the unified view is non-empty.
        {
            let _ = db.columnar_store.flush_all();
            // 🧹 Orphan legacy dirs: `columnar/<table_id>/` for tables that
            // were DROPped in a pre-unification build stay forever (space
            // leak — the migration loop only visits registry tables). Sweep
            // ids the registry no longer knows.
            let legacy_dir = db.path.join("columnar");
            if legacy_dir.is_dir() {
                let live_ids: std::collections::HashSet<u32> = db
                    .table_registry
                    .list_tables()?
                    .iter()
                    .filter_map(|n| db.table_registry.get_table_id(n).ok())
                    .collect();
                if let Ok(entries) = std::fs::read_dir(&legacy_dir) {
                    for e in entries.flatten() {
                        let name = e.file_name();
                        let Some(name) = name.to_str() else { continue };
                        let Ok(id) = name.parse::<u32>() else {
                            continue;
                        };
                        if !live_ids.contains(&id) {
                            let _ = std::fs::remove_dir_all(e.path());
                        }
                    }
                }
            }
            for table_name in db.table_registry.list_tables()? {
                let Ok(schema) = db.table_registry.get_table(&table_name) else {
                    continue;
                };
                if schema.table_type != crate::types::TableType::TimeSeries {
                    continue;
                }
                let Ok(n_legacy) =
                    db.columnar_store
                        .query_time_range(&table_name, i64::MIN, i64::MAX, &[])
                else {
                    continue;
                };
                if n_legacy.is_empty() {
                    continue;
                }
                let Ok(store) = db.get_or_create_col_segment_store(&table_name, schema.col_types())
                else {
                    continue;
                };
                let unified_rows = store.segment_count() > 0 || store.buffered_rows() > 0;
                if unified_rows {
                    // Already migrated (or live data present) — only seed count.
                } else {
                    let positions: Vec<usize> = schema.columns.iter().map(|c| c.position).collect();
                    let tid = db.table_registry.get_table_id(&table_name).unwrap_or(0) as u64;
                    let mut migrated = 0u64;
                    for (row_id, sql_row) in &n_legacy {
                        let row: crate::types::Row = positions
                            .iter()
                            .map(|&pos| {
                                let name = &schema.columns[pos].name;
                                sql_row
                                    .get(name)
                                    .cloned()
                                    .unwrap_or(crate::types::Value::Null)
                            })
                            .collect();
                        let key = (tid << 32) | (*row_id & 0xFFFFFFFF);
                        let ts = db
                            .write_lsn
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if store.append_row_ref(key, ts, &row).is_ok() {
                            migrated += 1;
                        }
                    }
                    let _ = store.flush_buffer();
                    // 🔑 Legacy row_ids now live in the unified key space —
                    // advance next_row_id past them or the NEXT insert
                    // reuses an id and (newest-wins) silently REPLACES a
                    // migrated row.
                    let max_rid = n_legacy
                        .iter()
                        .map(|(rid, _)| *rid & 0xFFFFFFFF)
                        .max()
                        .unwrap_or(0);
                    db.next_row_id
                        .fetch_max(max_rid + 1, std::sync::atomic::Ordering::SeqCst);
                    debug_log!(
                        "[migration] TimeSeries '{}': {} legacy .mcdb rows → ColSegmentStore",
                        table_name,
                        migrated
                    );
                }
                // Seed the row counter — ONLY when the table has no
                // pending WAL rows (they replay AFTER this block and the
                // counter wouldn't include them → COUNT(*) would
                // under-report). With replayed rows, leave the counter
                // unseeded so COUNT(*) falls back to a scan (correct).
                let n = n_legacy.len() as u64;
                if n > 0 && !replayed_tables.contains(&table_name) {
                    let counter = db
                        .table_row_count
                        .entry(table_name.clone())
                        .or_insert_with(|| Arc::new(std::sync::atomic::AtomicU64::new(0)));
                    let cur = counter.load(std::sync::atomic::Ordering::Relaxed);
                    if cur < n {
                        counter.store(n, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            }
        }
        {
            enum ReplayOp {
                Row(crate::types::Row),
                /// 🔴 0.18.8: the new version of a row whose integer primary key
                /// changed — stored under the key of the new one, the old key
                /// closed.
                Moved {
                    to: u64,
                    row: crate::types::Row,
                },
                Tombstone,
            }
            // 🔴 0.18.8: an UPDATE moves such a row to the key of its new primary
            // key; its WAL record names the old key only. Replayed there, the
            // row came back under a key that is not its own — and above the
            // tombstone that had closed the old key, as a second row with the
            // new primary key.
            let moved_to = |table_name: &str, key: u64, row: &crate::types::Row| -> Option<u64> {
                let schema = db.table_registry.get_table(table_name).ok()?;
                crate::database::pk_key::moved_key(&schema, row, key)
            };
            let mut by_table: std::collections::HashMap<String, Vec<(u64, ReplayOp)>> =
                std::collections::HashMap::new();
            for records in recovered_records.values() {
                for record in records {
                    let (table_name, key, txn_id, op) = match record {
                        WALRecord::Insert {
                            table_name,
                            row_id,
                            data,
                            txn_id,
                            ..
                        } => {
                            let table_id = db.table_registry.get_table_id(table_name).unwrap_or(0);
                            (
                                table_name.clone(),
                                ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF),
                                *txn_id,
                                ReplayOp::Row(data.clone()),
                            )
                        }
                        WALRecord::InsertRaw {
                            table_name,
                            row_id,
                            raw_data,
                            txn_id,
                            ..
                        } => {
                            let col_types = db
                                .table_registry
                                .get_table(table_name)
                                .map(|sc| sc.col_types().to_vec())
                                .unwrap_or_default();
                            match crate::storage::row_format::decode(raw_data, &col_types) {
                                Ok(r) => {
                                    let table_id =
                                        db.table_registry.get_table_id(table_name).unwrap_or(0);
                                    (
                                        table_name.clone(),
                                        ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF),
                                        *txn_id,
                                        ReplayOp::Row(r),
                                    )
                                }
                                Err(_) => continue,
                            }
                        }
                        WALRecord::Update {
                            table_name,
                            row_id,
                            new_data,
                            txn_id,
                            ..
                        } => {
                            let table_id = db.table_registry.get_table_id(table_name).unwrap_or(0);
                            let key = ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF);
                            let row = new_data.clone();
                            let op = match moved_to(table_name, key, &row) {
                                Some(to) => ReplayOp::Moved { to, row },
                                None => ReplayOp::Row(row),
                            };
                            (table_name.clone(), key, *txn_id, op)
                        }
                        WALRecord::UpdateRaw {
                            table_name,
                            row_id,
                            raw_new,
                            txn_id,
                            ..
                        } => {
                            let col_types = db
                                .table_registry
                                .get_table(table_name)
                                .map(|sc| sc.col_types().to_vec())
                                .unwrap_or_default();
                            match crate::storage::row_format::decode(raw_new, &col_types) {
                                Ok(r) => {
                                    let table_id =
                                        db.table_registry.get_table_id(table_name).unwrap_or(0);
                                    let key = ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF);
                                    let op = match moved_to(table_name, key, &r) {
                                        Some(to) => ReplayOp::Moved { to, row: r },
                                        None => ReplayOp::Row(r),
                                    };
                                    (table_name.clone(), key, *txn_id, op)
                                }
                                Err(_) => continue,
                            }
                        }
                        WALRecord::Delete {
                            table_name,
                            row_id,
                            txn_id,
                            ..
                        }
                        | WALRecord::DeleteRaw {
                            table_name,
                            row_id,
                            txn_id,
                            ..
                        } => {
                            let table_id = db.table_registry.get_table_id(table_name).unwrap_or(0);
                            (
                                table_name.clone(),
                                ((table_id as u64) << 32) | (*row_id & 0xFFFFFFFF),
                                *txn_id,
                                ReplayOp::Tombstone,
                            )
                        }
                        _ => continue,
                    };
                    if txn_id != 0 && !committed_txns.contains(&txn_id) {
                        continue;
                    }
                    by_table.entry(table_name).or_default().push((key, op));
                }
            }
            let mut replayed = 0u64;
            for (tbl, ops) in by_table {
                let Ok(schema) = db.table_registry.get_table(&tbl) else {
                    continue;
                };
                let Ok(store) = db.get_or_create_col_segment_store(&tbl, schema.col_types()) else {
                    warn_log!(
                        "[Recovery] ⚠️ no ColSegmentStore for '{}': {} WAL ops stay LSM-only",
                        tbl,
                        ops.len()
                    );
                    continue;
                };
                // 🔴 round-17: replayed keys MAY already exist in segments
                // recovered from disk (rows flushed pre-crash while their WAL
                // records persisted). The plain append_row_ref does NOT set
                // the overlap flag, and the conservative recover-time flag
                // needs ≥2 pre-existing segments — with exactly one recovered
                // segment the store ended up with 2 segments and
                // overlap_possible=false, so scans skipped newest-wins dedup
                // and emitted every replayed row a SECOND time (kill-recovery
                // double-visibility: 8 seed rows reopened as 16).
                store.note_overlapping_write();
                // 🔴 0.18.7: a table with a damaged segment file takes no new
                // rows — but these were committed before the damage was
                // found, and dropping them would be the loss the refusal
                // exists to prevent.
                store.refuse_writes_for_damaged_segments(false);
                for (key, op) in ops {
                    let ts = db
                        .write_lsn
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let r = match op {
                        ReplayOp::Row(mut row) => {
                            // A WAL written before an ALTER ADD COLUMN (or by
                            // 0.16.0's narrow-row UPDATE path) carries the old
                            // width — pad with the column DEFAULTs exactly as
                            // the ALTER backfill did for already-stored rows.
                            Self::coerce_row_to_schema(&schema, &mut row);
                            store.append_row_ref(key, ts, &row)
                        }
                        ReplayOp::Moved { to, mut row } => {
                            Self::coerce_row_to_schema(&schema, &mut row);
                            // The old key first, the new one after it: both are
                            // in one buffer, and newest-wins is by position.
                            store.append_tombstone(key, ts).and_then(|()| {
                                let ts = db
                                    .write_lsn
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                store.append_row_ref(to, ts, &row)
                            })
                        }
                        ReplayOp::Tombstone => store.append_tombstone(key, ts),
                    };
                    if let Err(e) = r {
                        warn_log!(
                            "[Recovery] ⚠️ col-segment replay failed for '{}' key {}: {:?}",
                            tbl,
                            key,
                            e
                        );
                    } else {
                        replayed += 1;
                    }
                }
                // Replayed ops sit in the write_buf — one flush per table so
                // a second crash (before any later checkpoint) can't lose
                // them, and newest-wins dedup applies per key.
                let _ = store.flush_buffer();
                store.refuse_writes_for_damaged_segments(true);
            }
            if replayed > 0 {
                debug_log!(
                    "[Recovery] Replayed {} WAL ops into ColSegmentStores",
                    replayed
                );
            }
        }

        // 🔑 Rebuild secondary indexes from source data. The async index
        // pipeline deliberately skips ALL index flushes at close (indexes are
        // derived data, "rebuilt on restart") — this is that rebuild.
        // Without it, every reopened column/text index was empty or stale:
        // incremental updates lived only in the skipped in-memory buffers,
        // and load-time needs_rebuild=false disabled the async safety net.
        {
            // 🔴 0.18.7: 上一次不是正常关闭（崩溃、kill -9）时, 列索引文件一律不可信。
            // 0.18.6 的 `flush` 是在原文件上重写 —— 写到一半被 kill, 留下"旧页表 + 新文件":
            // 页表读得出来, 页缺了、或者已是新旧的混合（页里不存页号, 后一种打开时认不出来）。
            // 此前只有"加载失败"和"加载出来是空的"两种情况会重建, 这样的文件被当成完好的
            // 索引（`test_stability_round5` 里 kill 恰好落在建索引的那几毫秒、表还是空的:
            // 重开之后走索引的查询一律报 "Page 1 not found in page table"）。索引是从表派生
            // 的: 这种时候全部按表重建, 与时间 / 空间索引的"suspect"、全文索引的按行数核对
            // 是同一条规矩。
            if !clean_close {
                let mut stale: Vec<String> = db
                    .index_registry
                    .list_by_type(crate::database::index_metadata::IndexType::Column)
                    .iter()
                    .filter_map(|n| db.index_registry.resolve_index_name(n))
                    .map(|(t, c)| format!("{t}.{c}"))
                    .collect();
                for entry in db.column_indexes.iter() {
                    stale.push(entry.key().clone());
                }
                for name in stale {
                    db.column_indexes.remove(&name);
                }
            }
            // 🔴 0.18.7: 列索引 —— 用文件还是按表重建, 逐个定（见
            // `reconcile_column_indexes_at_open`）。此前每次打开都把每一个列索引按表重写一
            // 遍: 判断"加载出来是空的"用的那个数永远是 0, 干净关闭落盘过的文件也从不用。
            db.reconcile_column_indexes_at_open(clean_close, &replayed_tables, &adopted_indexes);

            // Text indexes: backfill from the table's text column — ONLY
            // for tables with replayed rows (others were loaded current).
            let txt_idx: Vec<String> = db.text_indexes.iter().map(|e| e.key().clone()).collect();
            let corrupt_loaded: Vec<String> = REBUILD_TEXT_EXTRA
                .lock()
                .unwrap()
                .iter()
                .map(|(n, _)| n.clone())
                .collect();
            for name in txt_idx {
                if let Some((table, column)) = db.index_registry.resolve_index_name(&name) {
                    let corrupt = corrupt_loaded.iter().any(|n| n == &name);
                    // 🔒 Stale-index detection (kill -9 recovery audit,
                    // v0.12.8/v0.12.9): a crash between table-data durability
                    // and text-index flush leaves the index VALID but WRONG in
                    // EITHER direction — pending posting lists are memory-only
                    // (index BEHIND: MATCH silently missed rows, measured
                    // 198/300 after kill) and in-memory tombstones are equally
                    // volatile (index AHEAD: postings still reference deleted
                    // rows, phantom MATCH hits / COUNT overcount). No WAL
                    // replay happens for already-checkpointed tables, so the
                    // v1 trigger (replayed/corrupt only) skipped both classes.
                    // Rebuild on ANY count mismatch. NULL texts are legitimately
                    // unindexed, so mismatched-but-clean tables (NULL-bearing)
                    // also rebuild here — that is crash-path-only work: a clean
                    // Drop stamps `.clean_close`, and open skips this
                    // check entirely when the marker was present (marker is
                    // consumed at open start, above). Replayed/corrupt triggers
                    // stay live regardless of the marker — they carry their own
                    // evidence.
                    let stale = !clean_close && {
                        // NOTE: this runs BEFORE table_row_count is
                        // initialized in open() — count live rows straight
                        // from the segment store (the authoritative source
                        // for ColSegmentStore tables).
                        let table_rows = db
                            .col_segment_stores
                            .get(&table)
                            .map(|s| s.count_live_rows() as u64)
                            .unwrap_or(0);
                        let indexed = db
                            .text_indexes
                            .get(&name)
                            .map(|i| i.read().stats().total_docs)
                            .unwrap_or(0);
                        indexed != table_rows
                    };
                    // 🔴 Tokenizer drift: a pre-0.16 index (whitespace
                    // tokenizer, whole CJK sentences as one token) reloads
                    // cleanly and passes the count check — queries then
                    // tokenize with AutoTokenizer and miss EVERY pre-upgrade
                    // doc. A stored stamp differing from this build's means
                    // the postings were tokenized differently: rebuild
                    // regardless of the clean-close marker.
                    // 🔴 0.18.8: the stamp an index should carry is the one its
                    // own tokenizer calls for. 0.18.7 wrote the default's stamp into
                    // every index and tokenized every index with the default — so after
                    // a 0.18.7 process has written a `USING TOKENIZER ngram(2)` index,
                    // the stamp says so, and the rebuild below cuts it one way again.
                    let tokenizer_drift = db
                        .text_indexes
                        .get(&name)
                        .map(|i| !i.read().tokenizer_stamp_is_current())
                        .unwrap_or(false);
                    // 🔴 这次打开才补上登记项的全文索引（0.18.6 及更早的 Rust API 建的）也
                    // 重建: `create_text_index` 此前不索引建索引时表里已有的行, 而上面
                    // "行数对不上"的检查只在没有干净关闭标记时才看。它的文件也可能是
                    // DROP TABLE 留下的（同名的表重建之后, 旧表的文本还在索引里）。
                    let adopted = adopted_indexes.iter().any(|(n, k)| {
                        n == &name && *k == crate::database::index_metadata::IndexType::Text
                    });
                    if !replayed_tables.contains(&table)
                        && !corrupt
                        && !stale
                        && !tokenizer_drift
                        && !adopted
                    {
                        continue;
                    }
                    // 🔒 v0.12.9: HARD RESET before rebuilding. The rebuild
                    // used to APPEND into the loaded (possibly stale) index:
                    // batch_insert is not idempotent — total_docs += n
                    // unconditionally and PostingList::add bumps TF for
                    // already-present docs — so a rebuild over surviving state
                    // inflated total_docs (~2×) and doubled term frequencies
                    // (silent BM25 drift, permanent until a full reset).
                    // Mirror the load path's reset (drop both on-disk dirs,
                    // start a fresh index) so rebuilt == exactly the live
                    // rows. Re-resetting an already-fresh index (replayed /
                    // corrupt paths reset during load) is harmless.
                    //
                    // 🔒 ORDER MATTERS (Windows): the reset opens whatever files
                    // still exist. `reset_text_index` removes the map entry
                    // FIRST so the last Arc (and its open handles into
                    // text_*.fts.d) drops BEFORE remove_dir_all: with the
                    // loaded index still alive, Windows sharing violations
                    // make the removal fail and the new index would re-load
                    // the stale state, silently reviving the append bug. (The
                    // builder pipeline starts only after this loop, so the map
                    // is the sole holder.)
                    //
                    // 🔴 0.18.8: it starts the index over with the tokenizer it
                    // was built with. Until now this reset — and the one in
                    // `load_text_indexes` — made the default tokenizer of every
                    // `USING TOKENIZER ngram(2)` / `whitespace` index.
                    match db.reset_text_index(&name) {
                        Ok(()) => {}
                        Err(e) => warn_log!(
                            "[Recovery] ⚠️ text index '{}' reset failed ({:?}) — \
                             index left absent; queries on it error until re-created",
                            name,
                            e
                        ),
                    }
                    if let Ok(schema) = db.table_registry.get_table(&table) {
                        if let Some(col_def) = schema.columns.iter().find(|c| c.name == column) {
                            let pos = col_def.position;
                            match db.build_text_index_from_columnar(&name, &table, pos) {
                                Ok(n) => {
                                    if std::env::var_os("MOTEDB_CZDBG").is_some() {
                                        eprintln!("[czdbg] rebuild {name} → {n} docs");
                                    }
                                }
                                Err(e) => warn_log!(
                                    "[Recovery] ⚠️ text index '{}' rebuild failed: {:?}",
                                    name,
                                    e
                                ),
                            }
                        }
                    }
                }
            }
        }

        // 🔴 0.18.8: a primary key the table is not stored under is checked
        // through a column index on the key column. Tables from an earlier
        // release have none — built now, from the rows the table has (the
        // replay above is done). Read-only opens take no index files.
        if !config.read_only {
            db.ensure_primary_key_indexes()?;
        }

        // 🔴 B17: 向量索引 / i-Octree 按表数据重建。这两类索引在运行中只随批量写入
        // 路径落盘（多值 INSERT、checkpoint 刷缓冲时的批量路径），完整落盘只在
        // close() / Drop; 重开时又是从磁盘原样加载，WAL 回放只把行写回列段存储。
        // 所以不干净关闭之后，磁盘上的索引可以落后于表: 之后提交的行（已经随
        // checkpoint 落盘的、靠 WAL 回放找回来的都一样）不在索引里，被删 / 被改的行
        // 还在 —— `ORDER BY emb <->` 只有"未入图的行超过 5% 才改走精确扫"一道护栏，
        // `KNN_SEARCH` / `ST_KNN_3D` 没有。
        // 与列索引 / 全文索引同一规矩: 派生数据按源数据重建。只在有过不干净关闭、
        // 或表回放过 WAL 记录时做; 干净重开不付这份代价。
        if !config.read_only {
            let suspect = |table: &str| !clean_close || replayed_tables.contains(table);
            // 🔴 这次打开才补上登记项的向量 / 空间索引（0.18.6 及更早的 Rust API 建的）
            // 也按表重建: 它的文件可能是 DROP TABLE 留下的 —— 同名的表重建之后, 旧表的
            // 点还在索引里, `KNN_SEARCH` / `ST_KNN_3D` 按旧位置排序取新表的行。一次性的:
            // 补完登记项就落盘了, 下一次打开不再是"认领来的"。
            let adopted = |name: &str| adopted_indexes.iter().any(|(n, _)| n == name);
            let vector: Vec<(String, String, String)> = db
                .vector_indexes
                .iter()
                .filter_map(|entry| {
                    let (table, column) = db.index_registry.resolve_index_name(entry.key())?;
                    (suspect(&table) || adopted(entry.key()))
                        .then(|| (entry.key().clone(), table, column))
                })
                .collect();
            for (name, table, column) in vector {
                let start = std::time::Instant::now();
                match db.rebuild_vector_index_from_table(&name, &table, &column) {
                    Ok(()) => debug_log!(
                        "[Recovery] vector index '{}' rebuilt from table '{}' in {:?}",
                        name,
                        table,
                        start.elapsed()
                    ),
                    Err(e) => {
                        // 索引已不在表里（见 rebuild_vector_index_from_table）: 查询
                        // 走精确扫描，下一次打开再试
                        warn_log!(
                            "[Recovery] ⚠️ vector index '{}' rebuild failed ({:?}) — \
                             exact scans until it is rebuilt",
                            name,
                            e
                        );
                    }
                }
            }
            let octree: Vec<(String, String, String)> = db
                .ioctree_indexes
                .iter()
                .filter_map(|entry| {
                    let (table, column) = db.index_registry.resolve_index_name(entry.key())?;
                    (suspect(&table) || adopted(entry.key()))
                        .then(|| (entry.key().clone(), table, column))
                })
                .collect();
            for (name, table, column) in octree {
                let start = std::time::Instant::now();
                match db.rebuild_ioctree_index_from_table(&name, &table, &column) {
                    Ok(n) => debug_log!(
                        "[Recovery] i-Octree '{}' rebuilt from table '{}' ({} points) in {:?}",
                        name,
                        table,
                        n,
                        start.elapsed()
                    ),
                    Err(e) => {
                        db.ioctree_indexes.remove(&name);
                        warn_log!(
                            "[Recovery] ⚠️ i-Octree '{}' rebuild failed ({:?}) — \
                             spatial queries run without it until it is rebuilt",
                            name,
                            e
                        );
                    }
                }
            }
        }

        // 🔑 TTL enforcement: parsed-but-never-enforced retention — purge
        // expired rows on open.
        db.enforce_ttls();

        // 🔖 Dataset snapshots: reload the GC reference set from the
        // manifest table (no-op when no dataset was ever committed).
        db.load_dataset_refs();

        // 🚀 P1: Async Index Build Pipeline (same as create_with_config)
        let (index_build_tx, index_builder_thread) =
            Self::start_index_builder_pipeline(db.clone_for_callback())?;
        db.index_build_tx = Some(index_build_tx);
        db.index_builder_thread = Some(index_builder_thread);
        db.is_pipeline_active
            .store(true, std::sync::atomic::Ordering::Relaxed);

        {
            let tx = db.index_build_tx.clone().unwrap();
            let registry = db.table_registry.clone();
            let pending = db.pending_index_batches.clone();
            let lsm = db.lsm_engine.clone();
            db.lsm_engine.set_flush_callback(move |memtable| {
                let result = Self::extract_and_send_index_batch(memtable, &tx, &registry, &lsm);
                if result.is_ok() && !memtable.is_empty() {
                    pending.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                result
            })?;
        }

        // 🚀 Start auto-checkpoint thread (only if config provided, matching create behavior)
        // 🔑 容器模式: no writer threads — nothing can become dirty.
        let auto_checkpoint_thread = if config.read_only {
            None
        } else {
            config
                .effective_auto_checkpoint()
                .map(|cfg| Self::start_auto_checkpoint_thread(db.clone_for_callback(), cfg))
        };

        db.auto_checkpoint_thread = auto_checkpoint_thread;

        // Start auto-flush background thread
        let auto_flush = if config.read_only {
            None
        } else {
            Some(Self::start_auto_flush_thread(db.clone_for_callback())?)
        };
        db.auto_flush_thread = auto_flush;

        // 🚀 Phase 5: Recover AUTO_INCREMENT counters (B3: Crash Recovery)
        // For each table with AUTO_INCREMENT, find max ID from LSM and initialize counter
        for table_name in db.table_registry.list_tables()? {
            let schema = db.table_registry.get_table(&table_name)?;
            if schema.is_primary_key_auto_increment() {
                let mut max_id = db.recover_auto_increment_counter(&table_name, &schema)?;
                // 🔴 0.18.8: the counter must be above every key a row holds.
                // The persisted value is what the single-row inserts told the
                // registry at the last checkpoint — rows the WAL brought back
                // since (a crash without a close) and rows of a multi-row
                // INSERT or a bulk load, which never told it, were above it,
                // and the next insert took the key of one of them. The replay
                // above has put those rows back, so the table answers.
                if let Some(highest) = db.highest_live_integer_key(&table_name, &schema)? {
                    max_id = max_id.max(highest);
                }
                debug_log!(
                    "[database] 🔄 Recovered AUTO_INCREMENT counter for '{}': next_id = {}",
                    table_name,
                    max_id + 1
                );

                db.table_auto_increment
                    .insert(table_name.clone(), Arc::new(AtomicI64::new(max_id + 1)));

                // Initialize row count counter (will count via streaming scan)
                let row_counter = Arc::new(AtomicU64::new(0));
                let table_prefix = db.compute_table_prefix(&table_name);
                let start_key = table_prefix << 32;
                let end_key = (table_prefix + 1) << 32;
                if let Ok(stream) = db.lsm_engine.scan_range_streaming(start_key, end_key) {
                    let mut cnt = 0u64;
                    for (_, value) in stream.flatten() {
                        if !value.deleted {
                            cnt += 1;
                        }
                    }
                    row_counter.store(cnt, std::sync::atomic::Ordering::Relaxed);
                }
                // 🔑 ColSegmentStore tables: data lives in segment files, not LSM.
                // Recover row count from ColSegmentStore if LSM count is 0.
                // 🔴 0.18.8: or wherever it is the larger. The WAL redo above put
                // the log's records — and only those — into the LSM: a table whose
                // checkpointed rows sat in segments and whose last rows came back
                // from the log counted just the replayed ones (`COUNT(*)` with the
                // vectorized executor off said 3 of 5). A legacy table whose rows
                // are in the LSM and not in a store keeps the LSM's count.
                if let Some(store) = db.col_segment_stores.get(&table_name) {
                    let cnt = store.count_live_rows() as u64;
                    if cnt > row_counter.load(std::sync::atomic::Ordering::Relaxed) {
                        row_counter.store(cnt, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                if let Some(store) = db.col_segment_stores.get(&table_name) {
                    store.attach_row_counter(row_counter.clone());
                }
                db.table_row_count.insert(table_name.clone(), row_counter);
            } else if let Some(pk_col) = schema.primary_key() {
                // 🚀 P0-1: ColSegmentStore 表（现代默认）的数据不在 LSM，PK cache
                // 预热扫 LSM 是无效的全表扫描。跳过——PK 查询走 segment fence-index
                // （O(log N)，segment.rs:221），row_count 从 segment 恢复（下面）。
                // 仅 legacy LSM-backed 表预热（数据确实在 LSM）。
                let is_col_segment = db.col_segment_stores.contains_key(&table_name);
                if !is_col_segment {
                    db.warm_pk_cache(&table_name, &schema, pk_col);
                } else {
                    // ColSegmentStore: 初始化 PK cache（空）+ 从 segment 恢复 row_count
                    let pk_cache = Arc::new(crate::database::pk_cache::PkLookupCache::new(
                        db.pk_lookup_capacity,
                    ));
                    db.pk_lookup.insert(table_name.clone(), pk_cache);
                    let row_counter = Arc::new(AtomicU64::new(0));
                    if let Some(store) = db.col_segment_stores.get(&table_name) {
                        let cnt = store.count_live_rows() as u64;
                        row_counter.store(cnt, std::sync::atomic::Ordering::Relaxed);
                        store.attach_row_counter(row_counter.clone());
                    }
                    db.table_row_count.insert(table_name.clone(), row_counter);
                }
            }
        }

        Ok(db)
    }

    /// Pre-warm PK lookup cache by scanning SSTable data for a table.
    /// This avoids cold-start misses where every PK SELECT requires a full SSTable scan.
    fn warm_pk_cache(&self, table_name: &str, schema: &crate::types::TableSchema, pk_col: &str) {
        let pk_position = match schema.columns.iter().find(|c| c.name == pk_col) {
            Some(col) => col.position,
            None => return,
        };

        // Create the PK lookup cache for this table
        let pk_cache = Arc::new(crate::database::pk_cache::PkLookupCache::new(
            self.pk_lookup_capacity,
        ));
        self.pk_lookup
            .insert(table_name.to_string(), pk_cache.clone());

        // Initialize row count counter
        let row_counter = Arc::new(AtomicU64::new(0));
        if let Some(store) = self.col_segment_stores.get(table_name) {
            store.attach_row_counter(row_counter.clone());
        }
        self.table_row_count
            .insert(table_name.to_string(), row_counter);

        // Scan LSM for this table's data
        let table_prefix = self.compute_table_prefix(table_name);
        let start_key = table_prefix << 32;
        let end_key = (table_prefix + 1) << 32;

        let col_types = schema.col_types();
        let mut count = 0;

        if let Ok(stream) = self.lsm_engine.scan_range_streaming(start_key, end_key) {
            for result in stream {
                let (composite_key, value) = match result {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                if value.deleted {
                    continue;
                }
                let row_id = (composite_key & 0xFFFFFFFF) as RowId;

                let data_bytes: Vec<u8> = match &value.data {
                    crate::storage::lsm::ValueData::Inline(bytes) => bytes.to_vec(),
                    crate::storage::lsm::ValueData::Blob(blob_ref) => {
                        match self.lsm_engine.resolve_blob(blob_ref) {
                            Ok(data) => data,
                            Err(_) => continue,
                        }
                    }
                };

                if let Ok(pk_value) =
                    crate::storage::row_format::get_column(&data_bytes, col_types, pk_position)
                {
                    pk_cache.insert(
                        crate::database::pk_cache::PkKey::from_value(&pk_value),
                        row_id,
                    );
                    count += 1;
                }
            }
        }

        if count > 0 {
            debug_log!(
                "[warm_pk_cache] ✅ Pre-warmed PK cache for '{}': {} entries",
                table_name,
                count
            );
            // Set row count from recovered data
            if let Some(counter) = self.table_row_count.get(table_name) {
                counter.store(count as u64, std::sync::atomic::Ordering::Relaxed);
            }
        }

        // 🔑 ColSegmentStore tables: recover row count from segments (LSM is empty).
        if count == 0 {
            if let Some(store) = self.col_segment_stores.get(table_name) {
                let cnt = store.count_live_rows() as u64;
                if let Some(counter) = self.table_row_count.get(table_name) {
                    counter.store(cnt, std::sync::atomic::Ordering::Relaxed);
                }
            }
        }
    }

    /// 🚀 Helper: Convert HashMap to DashMap
    fn hashmap_to_dashmap<K: std::hash::Hash + Eq, V>(map: HashMap<K, V>) -> DashMap<K, V> {
        let dashmap = DashMap::new();
        for (k, v) in map {
            dashmap.insert(k, v);
        }
        dashmap
    }

    /// 🆕 Set AUTO_INCREMENT value for a table
    ///
    /// # Arguments
    /// * `table_name` - Table name
    /// * `new_value` - New AUTO_INCREMENT starting value
    ///
    /// # Errors
    /// Returns error if table doesn't exist, doesn't have AUTO_INCREMENT, or the
    /// value is out of range
    pub fn set_auto_increment_value(&self, table_name: &str, new_value: i64) -> Result<()> {
        self.auto_increment_effective_value(table_name, new_value)
            .map(|_| ())
    }

    /// 🔴 0.18.8: what [`Self::set_auto_increment_value`] ends up storing, as
    /// the next id the table hands out.
    ///
    /// A value at or below the highest key a row of the table holds is raised
    /// to the one above it — as InnoDB does. Until now the counter was set as
    /// asked: `ALTER TABLE g AUTO_INCREMENT = 5` on a table with ids up to 10
    /// made the next INSERT write its row over the one with id 5.
    ///
    /// The value is asked of the table's schema, not of a counter that exists
    /// from the first insert on — until now the statement failed with "does not
    /// have AUTO_INCREMENT" on a table that had seen no insert. It is persisted
    /// with the next checkpoint as the value the insert path persists (the last
    /// id handed out): until now it lived in memory only, and `open()` rebuilt
    /// the counter from the last persisted one.
    pub(crate) fn auto_increment_effective_value(
        &self,
        table_name: &str,
        new_value: i64,
    ) -> Result<i64> {
        let schema = self.table_registry.get_table(table_name)?;
        if !schema.is_primary_key_auto_increment() {
            return Err(MoteDBError::InvalidArgument(format!(
                "Table {} does not have AUTO_INCREMENT",
                table_name
            )));
        }
        if !(0..crate::database::pk_key::KEY_COUNT).contains(&new_value) {
            return Err(MoteDBError::InvalidData(format!(
                "table '{}': AUTO_INCREMENT = {new_value} is out of range: an integer primary key \
                 is stored under 32 bits — no key above 4294967295 can be stored",
                table_name
            )));
        }
        let effective = match self.highest_live_integer_key(table_name, &schema)? {
            Some(highest) if highest >= new_value => {
                let Some(above) = highest
                    .checked_add(1)
                    .filter(|k| (0..crate::database::pk_key::KEY_COUNT).contains(k))
                else {
                    return Err(MoteDBError::InvalidData(format!(
                        "table '{}': AUTO_INCREMENT = {new_value} cannot be set — every key up to \
                         4294967295 is in use (an integer primary key is stored under 32 bits)",
                        table_name
                    )));
                };
                above
            }
            _ => new_value,
        };
        self.table_auto_increment
            .entry(table_name.to_string())
            .or_insert_with(|| {
                Arc::new(std::sync::atomic::AtomicI64::new(
                    schema.get_auto_increment_start(),
                ))
            })
            .value()
            .store(effective, std::sync::atomic::Ordering::SeqCst);
        self.table_registry
            .update_auto_increment_counter(table_name, effective - 1)?;
        debug_log!(
            "[database] ✓ Set AUTO_INCREMENT for '{}' to {}",
            table_name,
            effective
        );
        Ok(effective)
    }

    /// Load existing vector indexes from disk
    fn load_vector_indexes(
        db_path: &Path,
        index_registry: &crate::database::index_metadata::IndexRegistry,
    ) -> Result<HashMap<String, Arc<RwLock<DiskANNIndex>>>> {
        let mut indexes = HashMap::new();

        // 🎯 从统一目录加载：{db}.mote/indexes/vector_*/
        let indexes_dir = db_path.join("indexes");
        if indexes_dir.exists() {
            if let Ok(entries) = std::fs::read_dir(&indexes_dir) {
                for entry in entries.flatten() {
                    if let Ok(name) = entry.file_name().into_string() {
                        if name.starts_with("vector_") {
                            let index_name = match name.strip_prefix("vector_") {
                                Some(n) => n,
                                None => continue,
                            };
                            let index_path = entry.path();

                            // Resolve metric from metadata registry
                            let distance_kind = index_registry
                                .get(index_name)
                                .and_then(|meta| meta.metric.clone())
                                .map(|m| match m.as_str() {
                                    "cosine" => crate::distance::DistanceKind::Cosine,
                                    _ => crate::distance::DistanceKind::Euclidean,
                                })
                                .unwrap_or(crate::distance::DistanceKind::Euclidean);

                            // 🔴 B18: 建索引时给的 WITH (…) 旋钮随索引落盘，重开时
                            // 照原样加载（此前一律按默认配置）。
                            let config = Self::vector_config(
                                index_registry
                                    .get(index_name)
                                    .and_then(|meta| meta.metric.clone())
                                    .as_deref(),
                                &Self::load_vector_opts(&index_path),
                            )
                            .unwrap_or_else(|_| VamanaConfig::default().with_metric(distance_kind));
                            if let Ok(index) = DiskANNIndex::load(&index_path, config) {
                                indexes
                                    .insert(index_name.to_string(), Arc::new(RwLock::new(index)));
                                debug_log!(
                                    "[MoteDB] Loaded vector index: {} (metric={:?})",
                                    index_name,
                                    distance_kind
                                );
                            }
                        }
                    }
                }
            }
        }

        Ok(indexes)
    }

    /// Load existing text indexes from disk
    fn load_text_indexes(
        db_path: &Path,
        index_registry: &crate::database::index_metadata::IndexRegistry,
        replayed_tables: &std::collections::HashSet<String>,
        readonly: bool,
    ) -> Result<HashMap<String, Arc<RwLock<TextFTSIndex>>>> {
        let mut indexes = HashMap::new();

        // 🧹 Clean up legacy text_indexes_metadata.bin (no longer used)
        // 🔒 B1 共享只读: 不删文件（只读者不得变更目录）。
        let legacy_metadata_path = db_path.join("text_indexes_metadata.bin");
        if !readonly && legacy_metadata_path.exists() {
            if let Err(e) = std::fs::remove_file(&legacy_metadata_path) {
                debug_log!(
                    "⚠️ Failed to remove legacy text_indexes_metadata.bin: {}",
                    e
                );
            } else {
                debug_log!("[MoteDB] 🧹 Removed legacy text_indexes_metadata.bin (replaced by index_metadata.bin)");
            }
        }

        // 🎯 从统一目录加载：{db}.mote/indexes/text_*/
        // Corrupt-load victims collected here for rebuild-after-load.
        let rebuild_text_extra: std::cell::RefCell<Vec<(String, String)>> =
            std::cell::RefCell::new(Vec::new());
        let indexes_dir = db_path.join("indexes");
        if indexes_dir.exists() {
            if let Ok(entries) = std::fs::read_dir(&indexes_dir) {
                for entry in entries.flatten() {
                    if let Ok(name) = entry.file_name().into_string() {
                        if name.starts_with("text_") && !name.ends_with(".dict.d") {
                            // (.dict.d is the companion dictionary dir, not an
                            // index — loading it spawned a junk
                            // "index.dict.d" entry in the map.)
                            let index_name = match name.strip_prefix("text_") {
                                Some(n) => n,
                                None => continue,
                            };
                            // 🔑 TextFTSIndex appends ".fts.d" to its storage
                            // path (with_extension). Two consequences:
                            //  1. The canonical index name is the dir name
                            //     minus "text_" AND minus ".fts.d" (else every
                            //     lookup by the registry name fails).
                            //  2. TextFTSIndex::open must receive the BASE
                            //     path ("text_{name}"), not the ".fts.d" dir —
                            //     passing the dir made with_extension produce
                            //     "text_x.fts.fts.d", a fresh empty index at a
                            //     wrong path (text search returned 0 after
                            //     every reopen).
                            let index_name =
                                index_name.strip_suffix(".fts.d").unwrap_or(index_name);
                            let base_path = entry.path().parent().map(|p| p.to_path_buf());
                            let base_path = match base_path {
                                Some(p) => p.join(format!("text_{}", index_name)),
                                None => continue,
                            };

                            // 🔑 Staleness decision: WAL replay recovered rows
                            // for this table (crash) → persisted postings are
                            // stale, reset and let the open path rebuild.
                            // Otherwise (clean close flushed the index) →
                            // LOAD the persisted postings as-is. Was:
                            // unconditional reset — every clean reopen paid a
                            // full-table re-index.
                            let table_stale = index_registry
                                .resolve_index_name(index_name)
                                .map(|(t, _)| replayed_tables.contains(&t))
                                .unwrap_or(true); // unknown table → rebuild
                            if table_stale {
                                // 🔴 0.18.8: over from empty, with the tokenizer the
                                // index was built with (`reset` removes both
                                // directories — after reading what they say).
                                if let Ok(index) = TextFTSIndex::reset(base_path) {
                                    indexes.insert(
                                        index_name.to_string(),
                                        Arc::new(RwLock::new(index)),
                                    );
                                    debug_log!(
                                        "[MoteDB] Text index '{}' reset for rebuild",
                                        index_name
                                    );
                                }
                            } else {
                                // 🔑 Both a hard load FAILURE and an
                                // implausible postings file (smaller than a
                                // superblock frame — the btree then loads as
                                // EMPTY with no error and silently swallows
                                // inserts into a garbage handle) take the same
                                // path: hard reset + rebuild from source data.
                                let postings = entry.path().join("postings.gbtree");
                                let plausible = postings
                                    .metadata()
                                    .map(|m| m.len() >= 16) // [len:u32][bincode superblock…]
                                    .unwrap_or(false);
                                if plausible {
                                    // 🔴 0.18.8: loaded with the tokenizer it was built
                                    // with — `new` made it the default one, and an
                                    // index created with `USING TOKENIZER ngram(2)`
                                    // missed rows from the second open on. One that
                                    // names a tokenizer this build does not have is
                                    // left as it is: read with another tokenizer it
                                    // would answer wrongly, not late.
                                    match TextFTSIndex::open(base_path.clone()) {
                                        Ok(index) => {
                                            indexes.insert(
                                                index_name.to_string(),
                                                Arc::new(RwLock::new(index)),
                                            );
                                            debug_log!(
                                                "[MoteDB] Loaded text index: {}",
                                                index_name
                                            );
                                        }
                                        Err(e) => warn_log!(
                                            "[MoteDB] Text index '{}' is not loaded ({}); \
                                             MATCH on it errors until it can be opened",
                                            index_name,
                                            e
                                        ),
                                    }
                                    continue;
                                }
                                // 🔑 Persisted postings failed to LOAD (corrupt
                                // / missing file). Reset + rebuild from data —
                                // corruption degrades to a rebuild, not a
                                // silently missing index.
                                // 🔴 0.18.8: over from empty, with the tokenizer it
                                // was built with (`reset` removes both directories).
                                match TextFTSIndex::reset(base_path) {
                                    Ok(index) => {
                                        indexes.insert(
                                            index_name.to_string(),
                                            Arc::new(RwLock::new(index)),
                                        );
                                        if let Some((t, _)) =
                                            index_registry.resolve_index_name(index_name)
                                        {
                                            rebuild_text_extra
                                                .borrow_mut()
                                                .push((index_name.to_string(), t));
                                        }
                                    }
                                    Err(e) => warn_log!(
                                        "[MoteDB] Text index '{}' is not loaded ({}); \
                                         MATCH on it errors until it can be opened",
                                        index_name,
                                        e
                                    ),
                                }
                            }
                        }
                    }
                }
            }
        }

        *REBUILD_TEXT_EXTRA.lock().unwrap() = rebuild_text_extra.into_inner();
        Ok(indexes)
    }

    /// Load existing i-Octree indexes from disk
    fn load_ioctree_indexes(db_path: &Path) -> Result<HashMap<String, Arc<RwLock<IOctreeIndex>>>> {
        let mut indexes = HashMap::new();

        // Load from {db}.mote/indexes/ioctree_*/
        let indexes_dir = db_path.join("indexes");
        if indexes_dir.exists() {
            if let Ok(entries) = std::fs::read_dir(&indexes_dir) {
                for entry in entries.flatten() {
                    if let Ok(name) = entry.file_name().into_string() {
                        if name.starts_with("ioctree_") {
                            let index_name = match name.strip_prefix("ioctree_") {
                                Some(n) => n,
                                None => continue,
                            };
                            let index_file = entry.path().join("ioctree.bin");

                            if index_file.exists() {
                                if let Ok(index) = IOctreeIndex::load_from_path(&index_file) {
                                    indexes.insert(
                                        index_name.to_string(),
                                        Arc::new(RwLock::new(index)),
                                    );
                                    debug_log!("[MoteDB] Loaded ioctree index: {}", index_name);
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(indexes)
    }

    /// Load existing column value indexes from disk.
    /// Scans {db}.mote/indexes/ for column_*.idx files and reopens the BTree.
    fn load_column_indexes(
        db_path: &Path,
        index_registry: &crate::database::index_metadata::IndexRegistry,
    ) -> Result<HashMap<String, Arc<ColumnValueIndex>>> {
        let mut indexes = HashMap::new();
        let indexes_dir = db_path.join("indexes");
        if !indexes_dir.exists() {
            return Ok(indexes);
        }
        let entries = match std::fs::read_dir(&indexes_dir) {
            Ok(e) => e,
            Err(_) => return Ok(indexes),
        };
        for entry in entries.flatten() {
            let name = match entry.file_name().into_string() {
                Ok(n) => n,
                Err(_) => continue,
            };
            // Expected pattern: column_{index_name}.idx
            if !name.starts_with("column_") || !name.ends_with(".idx") {
                continue;
            }
            let stem = &name["column_".len()..name.len() - ".idx".len()];
            let index_name = stem.to_string();

            // Resolve table/column name from registry
            let (table_name, column_name) = match index_registry.resolve_index_name(&index_name) {
                Some((t, c)) => (t, c),
                None => {
                    // Fallback: parse "table.column" format
                    let parts: Vec<&str> = stem.splitn(2, '.').collect();
                    if parts.len() == 2 {
                        (parts[0].to_string(), parts[1].to_string())
                    } else {
                        debug_log!(
                            "[load_column_indexes] Skipping {}: cannot resolve table/column",
                            name
                        );
                        continue;
                    }
                }
            };

            let config = crate::index::column_value::ColumnValueIndexConfig::default();
            match ColumnValueIndex::open(
                entry.path(),
                table_name.clone(),
                column_name.clone(),
                config,
            ) {
                Ok(index) => {
                    debug_log!("[MoteDB] Loaded column index: {}", index_name);
                    let arc = Arc::new(index);
                    indexes.insert(index_name, arc.clone());
                    // 🔑 Restore the standard "{table}.{column}" alias that
                    // execute_create_index also registers live (query_by_column
                    // and the WHERE fast paths look indexes up by it). Without
                    // the alias, every custom-named column index was
                    // unreachable via the query APIs after reopen.
                    let standard_name = format!("{}.{}", table_name, column_name);
                    indexes.entry(standard_name).or_insert(arc);
                }
                Err(e) => {
                    debug_log!(
                        "[MoteDB] Failed to load column index {}: {:?}",
                        index_name,
                        e
                    );
                }
            }
        }
        Ok(indexes)
    }

    // ==================== P1: Async Index Build Pipeline ====================

    /// Start the async index builder pipeline.
    ///
    /// Returns (sender, thread handle). The sender is given to the LSM flush callback.
    /// The builder thread receives batches and builds indexes in the background.
    fn start_index_builder_pipeline(
        db: Self,
    ) -> crate::Result<(std::sync::mpsc::Sender<IndexBuildBatch>, IndexBuilderThread)> {
        let (tx, rx) = std::sync::mpsc::channel::<IndexBuildBatch>();
        let should_stop = Arc::new(AtomicBool::new(false));
        let should_stop_clone = should_stop.clone();

        let handle = std::thread::Builder::new()
            .name("index-builder".into())
            .spawn(move || {
                debug_log!("[IndexBuilder] Background thread started");

                // 🔑 处理一个 index batch。BatchGuard 确保 pending_index_batches
                // 始终递减（即使 batch_build_table_indexes_raw panic），避免 orphan
                // batch 导致 close() 死锁（等 pending 归零）。定义在 thread 内，
                // 主循环和 shutdown drain 复用。
                let process_index_batch = |batch: &IndexBuildBatch| {
                    struct BatchGuard {
                        pending: std::sync::Arc<std::sync::atomic::AtomicUsize>,
                    }
                    impl Drop for BatchGuard {
                        fn drop(&mut self) {
                            self.pending
                                .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                    let _guard = BatchGuard {
                        pending: db.pending_index_batches.clone(),
                    };
                    for (table_name, raw_rows) in &batch.tables_data {
                        if let Err(e) = db.batch_build_table_indexes_raw(table_name, raw_rows) {
                            warn_log!(
                                "[IndexBuilder] Index build failed for '{}': {:?}",
                                table_name,
                                e
                            );
                            db.index_build_errors
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                    debug_log!(
                        "[IndexBuilder] Processed batch ({} tables)",
                        batch.tables_data.len()
                    );
                };

                while !should_stop_clone.load(std::sync::atomic::Ordering::Acquire) {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        match rx.recv_timeout(std::time::Duration::from_millis(100)) {
                            Ok(batch) => {
                                process_index_batch(&batch);
                            }
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                                debug_log!("[IndexBuilder] Channel disconnected, exiting");
                                return false; // signal to exit loop
                            }
                        }
                        true // continue
                    }));
                    match result {
                        Ok(true) => {}
                        Ok(false) | Err(_) => {
                            // Panic or disconnected: continue (don't let thread die)
                            if result.is_err() {
                                error_log!("[MoteDB] Index builder thread panicked, restarting...");
                                std::thread::sleep(std::time::Duration::from_millis(100));
                            } else {
                                break;
                            }
                        }
                    }
                }
                // 🔑 Shutdown drain: should_stop 被设置后，channel 里可能还有
                // 未处理的 batch（close() → signal_stop → 但 flush/checkpoint 刚
                // send 了新 batch）。如果直接退出，这些 orphan batch 的
                // pending_index_batches 永不归零，且数据丢失（索引没建）。
                // 用 try_recv 非阻塞 drain 剩余 batch。BatchGuard 在 process 里
                // 保证 pending 正确递减。
                debug_log!("[IndexBuilder] Draining remaining batches on shutdown...");
                while let Ok(batch) = rx.try_recv() {
                    process_index_batch(&batch);
                }
                debug_log!("[IndexBuilder] Background thread stopped");
            })
            .map_err(|e| {
                StorageError::InvalidData(format!(
                    "failed to spawn index-builder thread (resource exhaustion?): {e}"
                ))
            })?;

        Ok((
            tx.clone(),
            IndexBuilderThread {
                handle: Some(handle),
                should_stop,
                wake_tx: tx,
            },
        ))
    }

    /// Extract rows from a flushed memtable and send through the channel.
    ///
    /// This is the LSM flush callback. It only extracts and sends —
    /// the flush thread never blocks on index locks.
    fn extract_and_send_index_batch(
        memtable: &crate::storage::lsm::UnifiedMemTable,
        tx: &std::sync::mpsc::Sender<IndexBuildBatch>,
        registry: &crate::catalog::TableRegistry,
        lsm_engine: &crate::storage::lsm::LSMEngine,
    ) -> crate::Result<()> {
        let memtable_len = memtable.len();
        if memtable_len == 0 {
            return Ok(());
        }

        let mut tables_data: std::collections::HashMap<String, Vec<(RowId, Vec<u8>)>> =
            std::collections::HashMap::new();

        // Cache table_id → table_name to avoid repeated lookups
        let mut name_cache: std::collections::HashMap<u32, String> =
            std::collections::HashMap::new();

        for (composite_key, entry) in memtable.iter() {
            if entry.deleted {
                continue;
            }
            let row_id = (composite_key & 0xFFFFFFFF) as RowId;
            let table_id = (composite_key >> 32) as u32;

            let row_bytes: Vec<u8> = match &entry.data {
                crate::storage::lsm::ValueData::Inline(bytes) => bytes.to_vec(),
                crate::storage::lsm::ValueData::Blob(blob_ref) => {
                    match lsm_engine.resolve_blob(blob_ref) {
                        Ok(data) => data,
                        Err(_) => continue,
                    }
                }
            };

            // Resolve table_id → table_name (cached, no decode needed)
            if let std::collections::hash_map::Entry::Vacant(e) = name_cache.entry(table_id) {
                let name = if table_id == 0 {
                    "_default".to_string()
                } else {
                    match registry.get_table_name_by_id(table_id) {
                        Ok(n) => n,
                        Err(_) => continue,
                    }
                };
                e.insert(name);
            }

            let table_name = match name_cache.get(&table_id) {
                Some(name) => name,
                None => continue, // Unknown table — skip
            };
            tables_data
                .entry(table_name.to_string())
                .or_default()
                .push((row_id, row_bytes));
        }

        if !tables_data.is_empty() {
            if let Err(e) = tx.send(IndexBuildBatch { tables_data }) {
                debug_log!("[FlushCallback] ⚠️ Failed to send index batch: {:?}", e);
            }
        }

        Ok(())
    }

    /// Start auto-checkpoint background thread
    ///
    /// 🚀 Optimized for embedded environments:
    /// 1. Lazy-checking: Only checks WAL size when interval reached (no unnecessary fs calls)
    /// 2. Start a single background thread for auto-flush requests.
    ///    Replaces the old pattern of spawning a new thread per 2000 writes.
    fn start_auto_flush_thread(db: Self) -> crate::Result<AutoFlushThread> {
        let (flush_tx, flush_rx) = std::sync::mpsc::channel::<()>();
        let should_stop = Arc::new(AtomicBool::new(false));
        let should_stop_clone = should_stop.clone();

        let handle = std::thread::Builder::new()
            .name("motedb-auto-flush".into())
            .spawn(move || {
                while !should_stop_clone.load(std::sync::atomic::Ordering::Acquire) {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        match flush_rx.recv_timeout(std::time::Duration::from_millis(200)) {
                            Ok(()) => {
                                if should_stop_clone.load(std::sync::atomic::Ordering::Acquire) {
                                    return false;
                                }
                                while flush_rx.try_recv().is_ok() {}
                                if let Err(e) = db.flush() {
                                    warn_log!("[AutoFlush] Flush failed: {}", e);
                                    db.flush_errors
                                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                }
                                true
                            }
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => true,
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => false,
                        }
                    }));
                    match result {
                        Ok(true) => {}
                        Ok(false) | Err(_) => {
                            if result.is_ok() {
                                break;
                            } // disconnected
                            error_log!("[MoteDB] Auto-flush thread panicked, restarting...");
                            std::thread::sleep(std::time::Duration::from_millis(100));
                        }
                    }
                }
                debug_log!("[AutoFlush] Background thread stopped");
            })
            .map_err(|e| {
                StorageError::InvalidData(format!(
                    "failed to spawn auto-flush thread (resource exhaustion?): {e}"
                ))
            })?;

        Ok(AutoFlushThread {
            flush_tx,
            handle: Some(handle),
            should_stop,
        })
    }

    /// Request an auto-flush via the background thread (non-blocking).
    /// Returns false if the channel is disconnected (thread died).
    pub(crate) fn request_auto_flush(&self) -> bool {
        if let Some(ref t) = self.auto_flush_thread {
            t.flush_tx.send(()).is_ok()
        } else {
            false
        }
    }

    /// 2. Adaptive sleep: Longer intervals in low-activity periods
    /// 3. Zero allocation in hot path
    /// 4. Minimal CPU usage: < 0.1% CPU overhead
    fn start_auto_checkpoint_thread(
        db: Self,
        config: crate::config::AutoCheckpointConfig,
    ) -> AutoCheckpointThread {
        use std::time::{Duration, Instant};

        let should_stop = Arc::new(AtomicBool::new(false));
        let should_stop_clone = should_stop.clone();
        let sleep = Arc::new(StopSignal::default());
        let sleep_clone = sleep.clone();

        // 🚨 Graceful degradation (disk-corruption fuzzing found thread
        // exhaustion panicking the process here): if the OS refuses another
        // thread, run WITHOUT background checkpointing — inline flush paths
        // (8MB write-buffer threshold, query-time visibility) still bound
        // memory; durability points are flush()/checkpoint()/close().
        let handle = std::thread::Builder::new()
            .name("motedb-auto-checkpoint".into())
            .spawn(move || {
                let mut last_checkpoint = Instant::now();

                // 🚀 Adaptive check interval:
                // - Start with min_interval (avoid too-frequent checks)
                // - Only check WAL size when interval reached
                let check_interval = Duration::from_secs(config.min_interval_secs.max(10));

                debug_log!("[AutoCheckpoint] 🚀 Background thread started (embedded-optimized)");
                debug_log!(
                    "[AutoCheckpoint] Config: max_wal={}MB, interval={}s, check_every={}s",
                    config.max_wal_size_bytes / 1024 / 1024,
                    config.min_interval_secs,
                    check_interval.as_secs()
                );

                while !should_stop_clone.load(std::sync::atomic::Ordering::Acquire) {
                    // Interruptible sleep: `close()` ends it the moment it
                    // sets the flag, not at the end of a fixed chunk.
                    sleep_clone.sleep_for(check_interval);

                    // Check if stop signal was set during sleep
                    if should_stop_clone.load(std::sync::atomic::Ordering::Acquire) {
                        debug_log!("[AutoCheckpoint] 🛑 Shutdown signal received during sleep");
                        break;
                    }

                    // 🚀 Only check WAL size when enough time has passed
                    // (avoids unnecessary filesystem calls)
                    let elapsed = last_checkpoint.elapsed();
                    if elapsed.as_secs() < config.min_interval_secs {
                        continue;
                    }

                    // 🚀 Lazy WAL size check - only when needed
                    let wal_dir = db.path.join("wal");
                    let mut triggered = false;
                    match super::helpers::dir_size(&wal_dir) {
                        Ok(wal_size) if wal_size >= config.max_wal_size_bytes => {
                            debug_log!(
                                "[AutoCheckpoint] 🔔 Trigger: WAL {}MB >= {}MB",
                                wal_size / 1024 / 1024,
                                config.max_wal_size_bytes / 1024 / 1024
                            );
                            triggered = true;
                        }
                        Ok(_) => {
                            // WAL size below threshold, skip checkpoint
                        }
                        Err(_e) => {
                            debug_log!("[AutoCheckpoint] ⚠️  Failed to check WAL size: {:?}", _e);
                        }
                    }
                    // 🔑 WAL-less 段阵触发: fast path / insert_arrays 加载
                    // 不写 WAL (WAL 大小触发对它们盲), 段阵直接度量被泄漏的
                    // 资源 — 总段数过阈值即 checkpoint 合并。
                    if !triggered {
                        let total_segs: usize = db
                            .col_segment_stores
                            .iter()
                            .map(|e| e.value().segment_count())
                            .sum();
                        if total_segs >= config.max_segment_count {
                            debug_log!(
                                "[AutoCheckpoint] 🔔 Trigger: segments {} >= {}",
                                total_segs,
                                config.max_segment_count
                            );
                            triggered = true;
                        }
                    }
                    if triggered {
                        // Trigger checkpoint
                        if let Err(e) = db.checkpoint() {
                            debug_log!("[AutoCheckpoint] ⚠️  Checkpoint failed: {:?}", e);
                        } else {
                            debug_log!("[AutoCheckpoint] ✅ Checkpoint complete");
                            last_checkpoint = Instant::now();
                        }
                    }
                }

                debug_log!("[AutoCheckpoint] 👋 Background thread stopped");
            });

        let handle = match handle {
            Ok(h) => Some(h),
            Err(e) => {
                warn_log!(
                    "[AutoCheckpoint] Cannot spawn background thread ({e});                      running without periodic checkpointing"
                );
                None
            }
        };

        AutoCheckpointThread {
            handle,
            should_stop,
            sleep,
        }
    }

    /// 🚀 Phase 5: Recover AUTO_INCREMENT counter (B3: Crash Recovery)
    ///
    /// Fast path: Read persisted counter from catalog.bin (O(1)).
    /// Slow path: Full table scan (fallback if counter not persisted).
    fn recover_auto_increment_counter(
        &self,
        table_name: &str,
        schema: &crate::types::TableSchema,
    ) -> Result<i64> {
        // Fast path: use persisted counter from catalog.bin
        if let Some(persisted_max) = self.table_registry.get_auto_increment_counter(table_name) {
            debug_log!(
                "[database] ⚡ Recovered AUTO_INCREMENT for '{}' from catalog: {}",
                table_name,
                persisted_max
            );
            return Ok(persisted_max);
        }

        // Slow path: scan all rows to find max ID
        use crate::types::Value;

        let pk_col_name = schema.primary_key().ok_or_else(|| {
            StorageError::InvalidData(format!("Table '{}' has no primary key", table_name))
        })?;
        let pk_col = schema
            .get_column(pk_col_name)
            .ok_or_else(|| StorageError::ColumnNotFound(pk_col_name.to_string()))?;

        let mut max_id = schema.get_auto_increment_start() - 1;

        match self.scan_table_rows_streaming(table_name) {
            Ok(iter) => {
                for result in iter {
                    match result {
                        Ok((_row_id, row)) => {
                            if let Some(Value::Integer(id)) = row.get(pk_col.position) {
                                max_id = max_id.max(*id);
                            }
                        }
                        Err(_e) => {
                            debug_log!(
                                "[database] Warning: Error during AUTO_INCREMENT scan: {:?}",
                                _e
                            );
                            break;
                        }
                    }
                }
            }
            Err(_e) => {
                debug_log!("[database] Warning: Failed to scan table '{}' for AUTO_INCREMENT recovery: {:?}",
                    table_name, _e);
            }
        }

        Ok(max_id)
    }

    /// Explicitly release the exclusive flock. Called by close() so a
    /// subsequent open() on the same directory succeeds (otherwise the lock
    /// is only freed when the MoteDB is dropped, which may be much later if
    /// the caller keeps the handle alive).
    pub fn release_lock(&self) {
        if let Ok(mut guard) = self._lock_file.lock() {
            // Dropping the Option's File releases the OS flock.
            guard.take();
        }
    }

    /// 🔒 B3 新鲜度护栏（0.18）: 检测到增量未入图占比超阈值的查询会降级
    /// 暴力精确扫，并触发本后台全量重建（Weak 引用，db 关闭则放弃;
    /// 单例防抖——重建进行中的新触发直接跳过）。重建复用 DDL 路径的
    /// create_vector_index_with（同一次全量扫 + 建图 + 原子替换）。
    /// `state` 是调用方看到的状态（索引里的向量数, 喂索引失败的次数）; 与上一次后台
    /// 重建时相同就不再建（见 [`VectorIndexHealth`]）。
    /// B3: 后台重建进行中
    #[cfg(test)]
    pub(crate) fn vector_rebuild_in_progress(&self) -> bool {
        self.vector_rebuild_active
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn maybe_spawn_vector_rebuild(
        self: &Arc<Self>,
        index_name: &str,
        dimension: usize,
        metric: Option<String>,
        state: (usize, u64),
    ) {
        // 🔴 上一次后台重建就是为了同一个状态（索引里的向量数, 喂索引失败的次数）发起
        // 的: 重建改变不了的事（剩下的行入不了图）, 再建一次结果一样, 不建。状态一变
        // （写入、删除、又一次喂索引失败）就可以再建。没有这一条, 一个修不好的"不新鲜"
        // 会让每条查询都触发一次全量重建 —— 重建期间拿着索引的写锁, 其间到达的查询和
        // 单行写入都在等它。
        if self
            .vector_index_health
            .rebuilt_for(index_name)
            .is_some_and(|previous| previous == state)
        {
            return;
        }
        if self
            .vector_rebuild_active
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_err()
        {
            return; // 已有重建在进行
        }
        let weak = Arc::downgrade(self);
        let index_name = index_name.to_string();
        std::thread::spawn(move || {
            let start = std::time::Instant::now();
            if let Some(db) = weak.upgrade() {
                let opts = db.persisted_vector_opts(&index_name);
                if db
                    .create_vector_index_with(&index_name, dimension, metric.as_deref(), &opts)
                    .is_ok()
                {
                    eprintln!(
                        "[B3] vector index '{index_name}' rebuilt in {:.1}s (freshness guard)",
                        start.elapsed().as_secs_f64()
                    );
                }
                // 成功、失败都记: 失败的重建同样不值得每条查询再来一次
                db.vector_index_health.note_rebuilt_for(&index_name, state);
                db.vector_rebuild_active
                    .store(false, std::sync::atomic::Ordering::Release);
            }
        });
    }

    /// 🔒 B1 共享只读（0.18）: 以 flock **SH** 打开——多个只读者可并存;
    /// 任一写者持 EX 时打开失败（提示而非误读）。锁随 File drop 释放。
    fn acquire_lock_shared(db_path: &Path) -> Result<std::fs::File> {
        let lock_path = db_path.join(".lock");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            let fd = file.as_raw_fd();
            let result = unsafe { libc::flock(fd, libc::LOCK_SH | libc::LOCK_NB) };
            if result != 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.raw_os_error() == Some(libc::EWOULDBLOCK)
                {
                    return Err(StorageError::InvalidData(
                        "Database is open by a writer process (exclusive lock held) \
                         — shared read-only open is blocked until it closes"
                            .into(),
                    ));
                }
                return Err(StorageError::Io(err));
            }
        }
        #[cfg(not(unix))]
        {
            // 非 unix 平台无 flock —— 与独占锁路径同款语义（不阻塞）。
        }
        Ok(file)
    }

    /// Acquire an exclusive file lock on the database directory.
    ///
    /// Creates a `.lock` file and acquires an exclusive `flock`.
    /// Prevents two processes from opening the same database simultaneously.
    /// The lock is automatically released when the File is dropped (on Drop).
    fn acquire_lock(db_path: &Path) -> Result<std::fs::File> {
        let lock_path = db_path.join(".lock");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;

        // Try exclusive, non-blocking lock
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            let fd = file.as_raw_fd();
            let result = unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) };
            if result != 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.raw_os_error() == Some(libc::EWOULDBLOCK)
                {
                    return Err(StorageError::InvalidData(
                        "Database is already open by another process".into(),
                    ));
                }
                return Err(StorageError::Io(err));
            }
        }

        // Non-unix: just proceed without file locking
        #[cfg(not(unix))]
        {
            // File locking not supported on this platform
        }

        Ok(file)
    }

    /// Join a background thread with a timeout. If the thread doesn't exit
    /// within `timeout`, it is detached (the Weak references it holds will
    /// naturally become invalid, causing it to exit on its next iteration).
    fn join_with_timeout(
        name: &'static str,
        handle: std::thread::JoinHandle<()>,
        timeout: std::time::Duration,
    ) {
        // 🔑 Signal should_stop is already set by caller. Try a non-blocking
        // check: if the thread has already exited, join immediately. Otherwise
        // detach — the thread holds Weak<MoteDB> so it exits naturally when
        // the Arc is dropped. We avoid spawning a helper thread (which itself
        // becomes an orphan that prevents process exit on CI).
        if handle.is_finished() {
            match handle.join() {
                Ok(()) => debug_log!("[MoteDB::Drop] ✅ Thread '{}' joined", name),
                Err(_) => warn_log!("[MoteDB::Drop] Thread '{}' panicked", name),
            }
        } else {
            // Thread still running — detach it. It will exit when should_stop
            // is checked (within recv_timeout interval or sleep chunk).
            warn_log!(
                "[MoteDB::Drop] ⚠️ Thread '{}' still running, detaching (will exit naturally)",
                name
            );
            std::mem::drop(handle);
        }
        let _ = timeout;
    }
}

/// Automatic cleanup when database is dropped
///
/// This ensures proper shutdown:
/// 1. Flush all in-memory data (MemTable → SSTable)
/// 2. Persist all indexes
/// 3. Checkpoint WAL (truncate log files)
///
/// This prevents WAL files from accumulating indefinitely and ensures
/// clean shutdown even if user forgets to call checkpoint().
impl Drop for MoteDB {
    fn drop(&mut self) {
        // Clones (used by callback threads) must NOT checkpoint on drop.
        // Only the original MoteDB owns threads and is responsible for final cleanup.
        if self._is_clone {
            return;
        }

        // 🔒 Break the engine self-reference cycle FIRST (engine → flush
        // callback → Arc<engine>). Otherwise LSMEngine::Drop never runs and
        // its `lsm-flush` thread leaks on every open/close cycle.
        self.lsm_engine.clear_flush_callback();

        // 🛑 Step 1: Stop index builder thread (drop sender to signal end, then join)
        if let Some(mut thread) = self.index_builder_thread.take() {
            debug_log!("[MoteDB::Drop] 🛑 Stopping index builder thread...");
            self.index_build_tx = None;
            self.is_pipeline_active
                .store(false, std::sync::atomic::Ordering::Relaxed);
            thread
                .should_stop
                .store(true, std::sync::atomic::Ordering::Release);
            if let Some(handle) = thread.handle.take() {
                Self::join_with_timeout("index-builder", handle, std::time::Duration::from_secs(5));
            }
        }
        self.index_build_tx = None;
        self.is_pipeline_active
            .store(false, std::sync::atomic::Ordering::Release);

        // 🛑 Step 2: Stop auto-checkpoint thread
        if let Some(mut thread) = self.auto_checkpoint_thread.take() {
            debug_log!("[MoteDB::Drop] 🛑 Stopping auto-checkpoint thread...");
            thread
                .should_stop
                .store(true, std::sync::atomic::Ordering::Release);
            if let Some(handle) = thread.handle.take() {
                Self::join_with_timeout(
                    "auto-checkpoint",
                    handle,
                    std::time::Duration::from_secs(5),
                );
            }
            debug_log!("[MoteDB::Drop] ✅ Auto-checkpoint thread stopped");
        }

        // 🛑 Step 2.5: Stop auto-flush thread
        if let Some(mut thread) = self.auto_flush_thread.take() {
            debug_log!("[MoteDB::Drop] 🛑 Stopping auto-flush thread...");
            thread
                .should_stop
                .store(true, std::sync::atomic::Ordering::Release);
            // Drop sender to unblock recv
            drop(thread.flush_tx);
            if let Some(handle) = thread.handle.take() {
                Self::join_with_timeout("auto-flush", handle, std::time::Duration::from_secs(5));
            }
            debug_log!("[MoteDB::Drop] ✅ Auto-flush thread stopped");
        }

        // Skip columnar store flush on Drop — it can trigger LSM operations
        // that enter backpressure (dead flush thread). Data is already in WAL.
        // if let Err(e) = self.columnar_store.flush_all() {
        //     warn_log!("[Drop] Columnar store flush failed: {:?}", e);
        // }

        if let Err(e) = self.checkpoint_on_drop() {
            warn_log!("[Drop] Final checkpoint failed: {:?}", e);
            warn_log!("[Drop] WAL files may not be cleaned up");
        } else {
            // 🔒 v0.12.9 clean-close marker (Drop path — covers handles that
            // were never explicitly closed). Gated on the exclusive flock:
            // close() releases the lock but the object may stay alive until
            // GC — a zombie Drop stamping AFTER a new instance opened would
            // fake freshness for that new session's mid-flight state.
            // close() itself stamps under the lock before releasing it.
            if self.holds_exclusive_lock() {
                // 🔴 B17: 这个章同时替向量图 / i-Octree 作保 —— 重开时见到它就不重建
                // 这两类索引。close() 经 checkpoint 落盘过它们; 直接 Drop 的句柄没有
                // （checkpoint_on_drop 只刷列段缓冲），所以先落盘再盖章，拿不到写锁
                // 就不盖（下一次打开按崩溃处理、重建）。
                // 🔴 0.18.7: 列索引同理。它从来不在这条路上刷盘, 章却照盖: 直接 Drop 的
                // 句柄之后重开, 文件停在上一次 checkpoint 时的样子, 增量只在内存里。
                let derived_flushed = self.read_only
                    || self.try_flush_column_indexes_bounded(std::time::Duration::from_secs(2))
                        && self.try_flush_vector_indexes_bounded(std::time::Duration::from_secs(2))
                        && self
                            .try_flush_ioctree_indexes_bounded(std::time::Duration::from_secs(2));
                if derived_flushed {
                    self.stamp_fts_freshness_marker("[MoteDB::Drop]");
                } else {
                    warn_log!(
                        "[MoteDB::Drop] ⚠️ a derived index was not written whole — \
                         skipping .clean_close stamp (next open rebuilds it)"
                    );
                }
            }
            debug_log!("[MoteDB::Drop] ✅ Final checkpoint complete, WAL cleaned");
        }

        debug_log!("[MoteDB::Drop] 👋 Database closed cleanly");
    }
}

impl MoteDB {
    /// True while this instance still owns the exclusive directory lock,
    /// i.e. `close()` has not run (`release_lock` takes the File).
    fn holds_exclusive_lock(&self) -> bool {
        !self.lock_is_shared
            && self
                ._lock_file
                .lock()
                .map(|guard| guard.is_some())
                .unwrap_or(false)
    }

    /// 🔒 v0.12.9 clean-close marker: flush the FTS indexes (bounded — never
    /// hang the caller on a wedged index write lock; skipping the marker
    /// just means the next open pays the crash-verify path) and durably
    /// stamp `.clean_close` (v0.16 rename of `fts_indexes.fresh`).
    /// CALLER MUST HOLD THE EXCLUSIVE LOCK — see `holds_exclusive_lock`.
    pub(crate) fn stamp_fts_freshness_marker(&self, who: &str) {
        if !self.try_flush_text_indexes_bounded(std::time::Duration::from_secs(2)) {
            warn_log!(
                "{who} ⚠️ FTS flush not confirmed — skipping .clean_close stamp \
                 (next open pays crash-verify)"
            );
            return;
        }
        // 🔑 P3: the flag lives in meta.bin's header. update_section rewrites
        // the whole container atomically (temp + fsync + rename + dir fsync),
        // ordering the flag STRICTLY AFTER the flushed index data so a power
        // loss can never leave it claiming freshness for postings that
        // didn't survive.
        let stamped = self.meta_store.set_clean_close(true);
        match stamped {
            Ok(()) => debug_log!("{who} ✅ FTS flushed, freshness marker stamped"),
            Err(e) => {
                warn_log!("{who} ⚠️ clean-close stamp failed ({e:?}) — next open pays crash-verify")
            }
        }
    }
}

#[cfg(test)]
mod stop_signal_tests {
    use super::*;

    /// A thread asleep on the signal wakes the moment `stop` is called — not
    /// when the time it asked for has passed.
    #[test]
    fn a_stopped_signal_ends_its_sleep_at_once() {
        let signal = Arc::new(StopSignal::default());
        let waker = Arc::clone(&signal);
        let sleeper = std::thread::spawn(move || {
            let started = std::time::Instant::now();
            signal.sleep_for(std::time::Duration::from_secs(600));
            started.elapsed()
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        waker.stop();
        let slept = sleeper.join().unwrap();
        assert!(
            slept < std::time::Duration::from_secs(5),
            "slept {slept:?} after being stopped"
        );
        assert!(*waker.stopped.lock());

        // Sleeping on a stopped signal returns at once.
        let started = std::time::Instant::now();
        waker.sleep_for(std::time::Duration::from_secs(600));
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }
}
