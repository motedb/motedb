//! Persistence Operations (Flush & Checkpoint)
//!
//! Extracted from database_legacy.rs
//! Handles data persistence and durability

use crate::database::core::MoteDB;
use crate::{Result, StorageError};
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// Return freed heap memory to the OS after flush/checkpoint.
pub(crate) fn trim_allocator() {
    // jemalloc (default allocator when the feature is enabled): purge arenas.
    // This works on all platforms (macOS + Linux).
    crate::purge_memory_to_os();

    #[cfg(target_os = "linux")]
    {
        extern "C" {
            fn malloc_trim(__pad: usize) -> i32;
        }
        unsafe {
            malloc_trim(0);
        }
    }
    #[cfg(target_os = "macos")]
    {
        extern "C" {
            fn malloc_zone_pressure_relief(zone: *mut std::ffi::c_void, goal: usize) -> usize;
        }
        unsafe {
            malloc_zone_pressure_relief(std::ptr::null_mut(), 0);
        }
    }
}

impl MoteDB {
    /// Flush database to disk
    pub fn flush(&self) -> Result<()> {
        ensure_open!(self);
        if self
            .is_flushing
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Ok(());
        }

        // Serialize with checkpoint_impl: the auto-checkpoint background thread
        // runs checkpoint_full concurrently, which calls sync_col_segment_to_
        // sstables → force_compact_all. If flush_impl's ColSegmentStore
        // flush_buffer runs concurrently with that compaction, segments can be
        // lost (the v0.5.0 large_batch data-loss bug — 10000 rows → 5000).
        let _ckpt_guard = self
            .checkpoint_mutex
            .lock()
            .map_err(|_| StorageError::Lock("Checkpoint mutex poisoned".into()));

        let result = self.flush_impl();
        drop(_ckpt_guard);
        self.is_flushing.store(false, Ordering::Release);
        result
    }

    /// Online backup: copy a consistent point-in-time snapshot of the whole
    /// database directory to `dest` while the database stays open.
    ///
    /// Durability contract: every transaction COMMITted (durable) before the
    /// call is present in the snapshot. Concurrent autocommit writes are
    /// blocked for the duration of the copy (they queue on the write lock);
    /// in-flight explicit transactions are captured at their last durable
    /// state, exactly as a crash would see them.
    ///
    /// The snapshot is a plain directory copy — restore is simply
    /// `Database::open(dest)`. `dest` must not already exist.
    pub fn backup_to(&self, dest: &std::path::Path) -> Result<()> {
        ensure_open!(self);
        if self.read_only {
            return Err(StorageError::InvalidData(
                "database is opened read-only — backup (which flushes) is disabled; \
                 re-export from the source or copy the container"
                    .into(),
            ));
        }

        // Normalize exactly like open_with_config does so
        // `Database::open(dest)` restores the snapshot from the same path
        // the user passed in.
        let dest = Self::resolve_open_path(dest);

        if dest.exists() {
            return Err(StorageError::InvalidData(format!(
                "backup destination already exists: {}",
                dest.display()
            )));
        }

        // 🔒 A destination INSIDE the database directory would make the
        // recursive copy ingest its own growing output (path length blows up
        // with ENAMETOOLONG / infinite growth). Refuse up front.
        let src_canon = std::fs::canonicalize(&self.path).unwrap_or_else(|_| self.path.clone());
        let dest_canon = {
            // dest doesn't exist yet — canonicalize its parent + file name
            match dest.parent() {
                Some(p) => std::fs::canonicalize(p)
                    .map(|cp| cp.join(dest.file_name().unwrap_or_default()))
                    .unwrap_or_else(|_| dest.clone()),
                None => dest.clone(),
            }
        };
        if dest_canon.starts_with(&src_canon) {
            return Err(StorageError::InvalidData(format!(
                "backup destination must be outside the database directory: {} is inside {}",
                dest.display(),
                self.path.display()
            )));
        }

        // Same discipline as flush(): CAS the reentrancy flag, then hold
        // checkpoint_mutex so auto-checkpoint/compaction can't rewrite
        // segment files mid-copy.
        // 🔒 v0.12.9: auto-checkpoint holds this flag for its whole run
        // (index flush + WAL truncation + segment compaction — seconds under
        // load). Erroring on first collision made concurrent backup+checkpoint
        // flaky at full-suite parallelism; retry the CAS briefly before
        // surfacing the "retry backup" contract error.
        let mut acquired = false;
        for attempt in 0..6 {
            if self
                .is_flushing
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                acquired = true;
                break;
            }
            if attempt < 5 {
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
        }
        if !acquired {
            return Err(StorageError::InvalidData(
                "a flush/checkpoint is in progress — retry backup".into(),
            ));
        }
        let _ckpt_guard = self
            .checkpoint_mutex
            .lock()
            .map_err(|_| StorageError::Lock("Checkpoint mutex poisoned".into()))?;

        // 🔑 Block autocommit writes FIRST (all stripes + global): records
        // acked in the window between flush_impl and checkpoint_all's
        // per-partition truncation lived only in volatile ColSegmentStore
        // write buffers (flush_impl had already passed them by) — their WAL
        // bytes got truncated with nothing durable left, and the snapshot
        // silently dropped them (BUG #35). With the barrier up front no
        // autocommit write can race the flush/truncate sequence. Writers
        // hold ONE stripe (per table) or the global write_lock (unparsed
        // fallback), so take ALL stripes in ascending order plus the global
        // lock — big-lock equivalence. Lock order checkpoint_mutex →
        // stripes → write_lock; writers take a single stripe and nothing
        // else, so no cycle.
        let mut _stripe_guards: Vec<parking_lot::MutexGuard<'_, ()>> =
            self.autocommit_locks.iter().map(|s| s.lock()).collect();
        let _write_guard = self.write_lock.lock();

        // Drain all in-memory write buffers to disk BEFORE copying, flush the
        // derived indexes into the snapshot (see flush_all_indexes_for_backup
        // — text/vector pending state used to be silently dropped from the
        // copy), then truncate the WAL: everything it still holds is now
        // flushed into segments and would otherwise be REPLAYED ON TOP of the
        // flushed data when the snapshot is opened (doubled TimeSeries rows).
        let flush_result = self.flush_impl().and_then(|()| {
            self.flush_all_indexes_for_backup()?;
            self.wal.checkpoint_all()
        });

        // 🔒 A writer thread whose flush_buffer was ALREADY in flight when
        // backup acquired the write stripes can finish DURING the copy —
        // atomically adding its new segment and deleting the retired one
        // (read_dir lists the old file, metadata/open misses it). That
        // in-flight window can't be closed by locks, so retry the whole copy:
        // by the retry the in-flight writer has settled (new writes queue on
        // the stripes we still hold). NotFound is retried; any other error
        // fails immediately.
        let result = match flush_result {
            Ok(()) => {
                let mut out = Ok(());
                // 🔒 The copy can race a writer whose flush_buffer (or a
                // background lsm-flush) was ALREADY in flight when the write
                // stripes were taken: it finishes during the copy, atomically
                // swapping segment files. NotFound is transient by
                // construction — retry with enough patience to ride out a
                // loaded runner (3×50ms escaped under full-suite parallelism;
                // 10×100ms measured sufficient with margin).
                for attempt in 0..10 {
                    if attempt > 0 {
                        std::thread::sleep(std::time::Duration::from_millis(100));
                        let _ = std::fs::remove_dir_all(&dest);
                    }
                    match Self::copy_dir_durable(&self.path, &dest) {
                        Ok(()) => {
                            out = Ok(());
                            break;
                        }
                        Err(e) => {
                            let retryable = matches!(
                                &e,
                                StorageError::Io(io_e)
                                    if io_e.kind() == std::io::ErrorKind::NotFound
                            );
                            out = Err(e);
                            if !retryable {
                                break;
                            }
                        }
                    }
                }
                out
            }
            Err(e) => Err(e),
        };

        drop(_write_guard);
        drop(_ckpt_guard);
        self.is_flushing.store(false, Ordering::Release);
        result
    }

    /// 🔑 P4 transport form: pack the whole database into ONE snapshot file
    /// (`MOTESNAP` container — see `database::snapshot`).
    ///
    /// Quiesce discipline is identical to [`Self::backup_to`] (CAS the
    /// reentrancy flag, checkpoint_mutex, ALL autocommit stripes + global
    /// write_lock, flush buffers + indexes, truncate WAL), then pack instead
    /// of copying. Retry-on-NotFound rides out a flush that was already
    /// in flight when the stripes were taken.
    pub fn export_snapshot_to(
        &self,
        dest: &std::path::Path,
        compressed: bool,
    ) -> Result<crate::database::snapshot::SnapshotStats> {
        ensure_open!(self);
        if self.read_only {
            return Err(StorageError::InvalidData(
                "database is opened read-only — re-export is disabled; copy the \
                 source container instead"
                    .into(),
            ));
        }

        if dest.exists() {
            return Err(StorageError::InvalidData(format!(
                "snapshot destination already exists: {}",
                dest.display()
            )));
        }
        // Destination inside the database directory would be packed by a
        // later export (and pollutes the dir we are packing right now).
        let src_canon = std::fs::canonicalize(&self.path).unwrap_or_else(|_| self.path.clone());
        let dest_canon = {
            match dest.parent() {
                Some(p) => std::fs::canonicalize(p)
                    .map(|cp| cp.join(dest.file_name().unwrap_or_default()))
                    .unwrap_or_else(|_| dest.to_path_buf()),
                None => dest.to_path_buf(),
            }
        };
        if dest_canon.starts_with(&src_canon) {
            return Err(StorageError::InvalidData(format!(
                "snapshot destination must be outside the database directory: {} is inside {}",
                dest.display(),
                self.path.display()
            )));
        }

        // 🔁 CAS the reentrancy flag (same retry window as backup_to).
        let mut acquired = false;
        for attempt in 0..6 {
            if self
                .is_flushing
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                acquired = true;
                break;
            }
            if attempt < 5 {
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
        }
        if !acquired {
            return Err(StorageError::InvalidData(
                "a flush/checkpoint is in progress — retry export".into(),
            ));
        }
        let _ckpt_guard = self
            .checkpoint_mutex
            .lock()
            .map_err(|_| StorageError::Lock("Checkpoint mutex poisoned".into()))?;

        // Big-lock equivalence over every writer (see backup_to's BUG #35 note).
        let mut _stripe_guards: Vec<parking_lot::MutexGuard<'_, ()>> =
            self.autocommit_locks.iter().map(|s| s.lock()).collect();
        let _write_guard = self.write_lock.lock();

        let flush_result = self.flush_impl().and_then(|()| {
            self.flush_all_indexes_for_backup()?;
            self.wal.checkpoint_all()
        });

        let result = match flush_result {
            Ok(()) => {
                let mut out = Ok(crate::database::snapshot::SnapshotStats {
                    entries: 0,
                    logical_bytes: 0,
                    stored_bytes: 0,
                });
                for attempt in 0..10 {
                    if attempt > 0 {
                        std::thread::sleep(std::time::Duration::from_millis(100));
                        let _ = std::fs::remove_file(dest);
                    }
                    match crate::database::snapshot::pack_directory(&self.path, dest, compressed) {
                        Ok(stats) => {
                            out = Ok(stats);
                            break;
                        }
                        Err(e) => {
                            let retryable = matches!(
                                &e,
                                StorageError::Io(io_e)
                                    if io_e.kind() == std::io::ErrorKind::NotFound
                            );
                            out = Err(e);
                            if !retryable {
                                break;
                            }
                        }
                    }
                }
                out
            }
            Err(e) => Err(e),
        };

        drop(_write_guard);
        drop(_ckpt_guard);
        self.is_flushing.store(false, Ordering::Release);
        result
    }

    /// 🔑 P4: unpack a snapshot into a fresh directory. The caller opens it
    /// with the regular `Database::open` (which runs the crash-verify path —
    /// the archive's meta.bin carries clean_close=0, i.e. exactly the right
    /// paranoia for a copy).
    pub fn import_snapshot(
        src: &std::path::Path,
        dest_dir: &std::path::Path,
    ) -> Result<crate::database::snapshot::SnapshotStats> {
        crate::database::snapshot::unpack_snapshot(src, dest_dir)
    }

    /// Recursive directory copy with per-file fsync and a final directory
    /// fsync, so the completed copy survives power loss immediately (no
    /// reliance on dirty page cache). Skips the process lock file.
    fn copy_dir_durable(src: &std::path::Path, dest: &std::path::Path) -> Result<()> {
        std::fs::create_dir_all(dest).map_err(StorageError::Io)?;
        let entries = std::fs::read_dir(src).map_err(StorageError::Io)?;
        for entry in entries.flatten() {
            let name = entry.file_name();
            // The flock file is process-local state, not database data.
            if name == ".lock" {
                continue;
            }
            // 🔒 Atomic-write staging files (`.sst.tmp`, `.writebuf.tmp`, …):
            // short-lived by design — a writer thread whose flush_buffer was
            // already in flight when backup acquired the write stripes can
            // still be renaming its `.tmp` to the final name DURING the copy
            // (read_dir lists the tmp, metadata misses it → NotFound, found
            // by the concurrency stress test). The durable form of that data
            // is the FINAL file, which backup's own locked flush_impl wrote
            // out before the copy started — skipping staging files loses
            // nothing.
            if name.to_string_lossy().ends_with(".tmp") {
                continue;
            }
            let from = entry.path();
            let to = dest.join(&name);
            let meta = entry.metadata().map_err(StorageError::Io)?;
            if meta.is_dir() {
                Self::copy_dir_durable(&from, &to)?;
            } else {
                let mut in_file = std::fs::File::open(&from).map_err(StorageError::Io)?;
                let mut out_file = std::fs::File::create(&to).map_err(StorageError::Io)?;
                std::io::copy(&mut in_file, &mut out_file).map_err(StorageError::Io)?;
                out_file.sync_data().map_err(StorageError::Io)?;
            }
        }
        // Directory fsync makes the created entries themselves durable.
        // 🔧 Windows: std::fs::File::open on a DIRECTORY fails with
        // Access Denied (needs FILE_FLAG_BACKUP_SEMANTICS, not exposed by
        // std) — the Windows smoke's backup_to tripped exactly here
        // (os error 5, v0.12.4/v0.12.5). Skip the dir-fsync there; NTFS
        // metadata journaling provides a weaker-but-reasonable guarantee.
        #[cfg(unix)]
        {
            let dir = std::fs::File::open(dest).map_err(StorageError::Io)?;
            dir.sync_all().map_err(StorageError::Io)?;
        }
        #[cfg(not(unix))]
        let _ = dest;
        Ok(())
    }

    fn flush_impl(&self) -> Result<()> {
        if !self.path.exists() {
            return Ok(());
        }

        self.lsm_engine.force_rotate()?;
        self.lsm_engine.flush()?;

        // Only flush i-Octree here. Vector and text indexes are NOT flushed
        // because the async index-builder thread holds their write locks during
        // batch_insert. They are flushed during checkpoint_full() (Drop) after
        // the pipeline is stopped.
        self.flush_ioctree_indexes()?;

        if let Err(e) = self.columnar_store.flush_all() {
            debug_log!("[Flush] Columnar flush failed: {:?}", e);
        }

        // 🔥 Flush ColSegmentStore write buffers — without this, all buffered
        // INSERT/UPDATE/DELETE data is lost on restart. This was the root cause
        // of the "data disappears after reopen" bug found by durability tests.
        for entry in self.col_segment_stores.iter() {
            if let Err(e) = entry.flush_buffer() {
                debug_log!(
                    "[Flush] ColSegmentStore flush failed for {}: {:?}",
                    entry.key(),
                    e
                );
            }
            // fsync manifest + physically delete retired segment files.
            // (manifest appends are deferred-fsync for query latency; this is
            // the durability point.)
            let _ = entry.sync_manifest();
            // Release mmap pages from flushed segments so RSS stays bounded.
            // Without this, each open segment's row_map + column data pages
            // remain resident, causing RSS to grow with segment count.
            entry.release_query_memory();
        }

        self.pending_updates.store(0, Ordering::Relaxed);
        trim_allocator();

        Ok(())
    }

    /// Checkpoint (flush WAL and indexes)
    /// Diagnostic: resident heap bytes of the major internal structures
    /// (col-segment stores, column indexes). #[doc(hidden)] — for memory
    /// benchmarks and debugging only.
    pub fn debug_memory_report(&self) -> String {
        let mut out = String::from("[memory]");
        for e in self.col_segment_stores.iter() {
            out.push_str(&format!("\n table {}", e.key()));
            out.push_str(&e.value().debug_memory_stats());
        }
        for e in self.column_indexes.iter() {
            out.push_str(&format!("\n {}", e.value().debug_memory_stats()));
        }
        out
    }

    pub fn checkpoint(&self) -> Result<()> {
        ensure_open!(self);
        if self.read_only {
            return Err(StorageError::InvalidData(
                "database is opened read-only — checkpoint is disabled".into(),
            ));
        }
        let _guard = self
            .checkpoint_mutex
            .lock()
            .map_err(|_| StorageError::Lock("Checkpoint mutex poisoned".into()))?;
        // 🔑 TTL retention enforcement rides along with checkpoints.
        self.enforce_ttls();
        self.checkpoint_impl(false)
    }

    /// Full checkpoint with index rebuild (used on shutdown/drop)
    pub fn checkpoint_full(&self) -> Result<()> {
        ensure_open!(self);
        if self.read_only {
            return Ok(()); // nothing can be dirty
        }
        let _guard = self
            .checkpoint_mutex
            .lock()
            .map_err(|_| StorageError::Lock("Checkpoint mutex poisoned".into()))?;
        self.checkpoint_impl(true)
    }

    /// VACUUM: force compaction and reclaim disk space.
    ///
    /// Flushes memtables, runs compaction on all LSM levels (dropping tombstones),
    /// then flushes and waits for all column indexes.
    pub fn vacuum(&self) -> Result<()> {
        ensure_open!(self);
        if self.read_only {
            return Err(StorageError::InvalidData(
                "database is opened read-only — VACUUM is disabled".into(),
            ));
        }
        let _guard = self
            .checkpoint_mutex
            .lock()
            .map_err(|_| StorageError::Lock("Checkpoint mutex poisoned".into()))?;

        // The first segment merge that was stopped (a value could not be
        // read); reported once everything else has run.
        let mut unmerged: Option<StorageError> = None;

        // Pause background compaction during vacuum.
        self.lsm_engine.pause_background_compaction();

        // 1. Flush all memtables to SSTables (background flush thread handles this)
        self.lsm_engine.flush()?;

        // Now pause flush thread too — all memtables are drained,
        // prevent new SSTables from appearing during compact_full.
        self.lsm_engine.pause_background_flush();

        // 2. Full compaction: merge ALL SSTables into a single file.
        //    Reduced from 3x to 1x: flush thread is paused above, one pass
        //    suffices. Saves ~3s on 500K-row workloads.
        if let Err(e) = self.lsm_engine.compact_full() {
            warn_log!("[VACUUM] Full compaction failed (non-fatal): {:?}", e);
        }

        // Resume background threads
        self.lsm_engine.resume_background_flush();
        self.lsm_engine.resume_background_compaction();

        // 3a. Finalize columnar write buffers → columnar SSTables.
        //     Accumulated INSERT data (zero-encode) is written to disk now.
        for entry in self.columnar_write_bufs.iter() {
            let table_name = entry.key().clone();
            let mut builder_guard = entry.value().lock();
            if builder_guard.num_rows > 0 {
                // Take the builder out, finish it, put a new empty one back
                let col_types = builder_guard.column_types.clone();
                let path = builder_guard.path.clone();
                let num_rows = builder_guard.num_rows;
                // Create a new empty builder to swap in
                let old_builder = std::mem::replace(
                    &mut *builder_guard,
                    crate::storage::lsm::columnar::ColumnarSSTableBuilder::new(&path, col_types),
                );
                drop(builder_guard);
                // Finish the old builder (writes to disk)
                if let Err(e) = old_builder.finish() {
                    warn_log!(
                        "[VACUUM] Failed to finalize columnar buffer for '{}': {:?}",
                        table_name,
                        e
                    );
                } else {
                    let indexes_dir = self.path.join("indexes");
                    let col_sst_path = indexes_dir.join(format!("{}_col.sst", &table_name));
                    if let Ok(col_sst) =
                        crate::storage::lsm::columnar::ColumnarSSTable::open(&col_sst_path)
                    {
                        self.columnar_sstables
                            .insert(table_name.clone(), Arc::new(col_sst));
                        debug_log!(
                            "[VACUUM] Columnar buffer finalized for '{}' ({} rows)",
                            table_name,
                            num_rows
                        );
                    }
                }
            }
        }

        // 3b. Columnar compaction: convert row-based SSTable → columnar for all tables.
        //    Non-fatal — if it fails, row-based scan still works.
        //    🆕 S9: skip ColSegmentStore tables (data is already in segment files,
        //    not the LSM — compact_to_columnar would be a no-op wasting time).
        for table_name in self.table_registry.list_tables()? {
            if let Some(store) = self.col_segment_stores.get(&table_name) {
                // 🔴 VACUUM 是显式的回收点: 整张表并成一段, 清掉墓碑和旧版本。
                // sync_col_segment_to_sstables 自 0.18.7 起不再替调用方合并（查询
                // 路径上重写整张表）, 所以合并在这里明做。
                if let Err(e) = store.force_compact_all() {
                    warn_log!(
                        "[VACUUM] Segments of '{}' were not merged: {}",
                        table_name,
                        e
                    );
                    if unmerged.is_none() {
                        unmerged = Some(e);
                    }
                }
                drop(store);
                self.sync_col_segment_to_sstables(&table_name);
                // VACUUM is an explicit reclamation point: fsync the manifest
                // and physically delete retired segment files (deferred since
                // the last checkpoint — see store.pending_gc).
                if let Some(store) = self.col_segment_stores.get(&table_name) {
                    store.sync_manifest()?;
                }
                continue;
            }
            if let Ok(schema) = self.table_registry.get_table(&table_name) {
                let col_types = schema.col_types();
                match self.lsm_engine.compact_to_columnar(col_types) {
                    Ok((col_sst, _source_paths)) => {
                        self.columnar_sstables
                            .insert(table_name.clone(), Arc::new(col_sst));
                        debug_log!(
                            "[VACUUM] Columnar SSTable created for table '{}'",
                            table_name
                        );
                    }
                    Err(e) => {
                        debug_log!(
                            "[VACUUM] Columnar compaction skipped for '{}': {:?}",
                            table_name,
                            e
                        );
                    }
                }
            }
        }

        // 4. Flush all column/text/vector indexes (non-fatal — core flush+compact is done)
        if let Err(e) = self.flush_all_indexes() {
            warn_log!("[VACUUM] Index flush failed (non-fatal): {}", e);
        }

        // 🔑 4.5 Flush the remaining stores and TRUNCATE the WAL. Everything
        // the WAL still holds is now flushed into segments/columnar storage;
        // leaving it in place means a crash-recovery reopen REPLAYS it on top
        // of the flushed data — TimeSeries rows doubled (10 → 20) after
        // VACUUM + crash. Same root cause as the backup-snapshot doubling.
        {
            let _ = self.columnar_store.flush_all();
            for entry in self.col_segment_stores.iter() {
                let _ = entry.flush_buffer();
            }
            // 🔒 v0.12.9: same FTS-before-truncation discipline as
            // checkpoint_impl — UPDATE-class text staleness is invisible to
            // count-based recovery checks, so it must never outlive the WAL
            // records that could replay it.
            if !self.try_flush_text_indexes_bounded(std::time::Duration::from_secs(2)) {
                warn_log!(
                    "[VACUUM] FTS flush skipped (index lock contention) — \
                     text index may lag until close"
                );
            }
            if let Err(e) = self.wal.checkpoint_all() {
                warn_log!("[VACUUM] WAL truncation failed (non-fatal): {}", e);
            }
        }

        // 5. Clean up version store
        let min_active_ts = self.txn_coordinator.get_min_active_timestamp();
        if let Err(e) = self.version_store.vacuum(min_active_ts) {
            warn_log!("[VACUUM] Version store vacuum failed: {}", e);
        }

        // 6. Return freed memory to the OS (cross-platform)
        trim_allocator();

        // 🔴 0.18.7: 合并被中止的表在这里报出来。此前合并的错误被丢掉, VACUUM 对一张
        // 读不出来值的表返回成功, 用户无从知道空间并没有回收。
        if let Some(e) = unmerged {
            return Err(e);
        }
        Ok(())
    }

    /// Checkpoint during Drop — skips the is_closed check since we're shutting down.
    pub(crate) fn checkpoint_on_drop(&self) -> Result<()> {
        // 🔑 Flush ColSegmentStore write buffers so buffered data is durable.
        // WAL files remain on disk for crash recovery regardless, but flushing
        // buffers avoids replaying the entire WAL on next open.
        for entry in self.col_segment_stores.iter() {
            let _ = entry.flush_buffer();
            let _ = entry.sync_manifest();
        }
        Ok(())
    }

    fn checkpoint_impl(&self, rebuild_indexes: bool) -> Result<()> {
        // 🚀 Crash recovery: finalize columnar write buffers before checkpoint.
        //    Converts in-memory INSERT data to durable columnar SSTable files.
        //    On crash, at most one checkpoint interval of data is lost.
        for entry in self.columnar_write_bufs.iter() {
            let table_name = entry.key().clone();
            self.finalize_columnar_buffer(&table_name);
        }

        // 🔑 Flush indexes BEFORE the no-op early return below: an open that
        // only REBUILT indexes (crash recovery / corruption self-heal) has
        // pending posting lists but zero pending_updates and an empty WAL —
        // the early return would silently discard the rebuilt state.
        self.flush_all_indexes()?;

        // 🔴 0.18.7: 更新失败、被摘出查询的列索引在这里按表重建（拿写锁、挡住写入, 重建好
        // 的那一刻索引和表是一致的）。放在下面"没有待处理的写入就整体早退"之前。
        self.rebuild_stale_column_indexes();

        // 🔴 0.18.7: 时间索引文件丢了（或者从没建过）而库里有带 TIMESTAMP 列的表时, 重建要
        // 放在下面的"没有待处理的写入就整体早退"之前, 也不能因为后台建索引的流水线在跑
        // 就跳过。重开之后什么都还没写的时候 checkpoint_full（关库走的也是它）在那里
        // 早退, 丢掉的时间索引永远补不回来, `query_timestamp_range` 此后查不到任何一行。
        // 索引文件在的时候照旧走后面的增量重建（只有那时候才需要扫时间列）。
        if rebuild_indexes && self.timestamp_index.get_if_init().is_none() {
            // 时间索引的锁不在后台建索引线程的手里; 它手上剩下的批次先等它做完, 与下面
            // 增量重建之前的等待是同一个理由。
            if self.has_pending_index_batches() {
                self.wait_for_indexes_ready_timeout(std::time::Duration::from_secs(10));
            }
            self.rebuild_timestamp_index()?;
            self.flush_all_indexes()?;
        }

        let pending_before = self.pending_updates.load(Ordering::Acquire);
        if pending_before == 0 {
            let wal_dir = self.path.join("wal");
            if let Ok(wal_size) = super::helpers::dir_size(&wal_dir) {
                if wal_size == 0 {
                    // 🔴 0.18.8: nothing in the WAL — nothing of a dropped table in it.
                    if let Ok(mut dropped) = self.dropped_in_wal.lock() {
                        dropped.clear();
                    }
                    return Ok(());
                }
            }
        }

        // 🚀 lsm.flush() 可能因后台线程卡住超时（累积效应）。ColSegmentStore 是
        // source of truth，LSM flush 失败不致命——数据已 WAL + ColSegmentStore。
        if let Err(e) = self.lsm_engine.flush() {
            warn_log!("[checkpoint] LSM flush failed (non-fatal): {}", e);
        }

        // 🔑 等 index-builder 处理完所有 pending batch 再碰索引。
        // LSM flush 上面触发了 flush callback，往 index-builder channel send 了
        // 新 batch。index-builder 处理 batch 时会 spawn 子线程（insert_batch 持
        // 索引写锁）。如果下面的 rebuild_timestamp_index / flush_all_indexes 在
        // 子线程持锁时获取索引锁，会死锁（CI 卡死根因）。
        // wait_for_indexes_ready 内部轮询 pending_index_batches，pending==0 时秒回。
        if self.has_pending_index_batches() {
            self.wait_for_indexes_ready_timeout(std::time::Duration::from_secs(10));
        }

        // 🔑 async pipeline 激活时跳过 rebuild_timestamp_index —— 它获取
        // timestamp_index 写锁，会和 index-builder 子线程竞争（同 flush_all_indexes）。
        if rebuild_indexes && !self.is_async_index_pipeline_active() {
            self.rebuild_timestamp_index()?;
        }

        // (indexes were flushed at the top of checkpoint_impl)

        // Re-check: if the LSM has pending immutable memtables, skip WAL
        // truncation (that data is only in the active memtable, not yet in an
        // SSTable). For ColSegmentStore tables (flushed above), the WAL data
        // is redundant and safe to truncate regardless.
        let immutable_queue_len = self.lsm_engine.immutable_queue_len();

        // 🔴 Writer barrier — BUG #35 for checkpoints. `backup_to`/`export_snapshot_to`
        // hold ALL autocommit stripes + the global write_lock across their
        // flush→WAL-truncate sequence for exactly this reason; the checkpoint
        // path never did: a commit landing between the store-buffer flush pass
        // and `wal.checkpoint_all()` had its WAL records fsynced, its rows in
        // the volatile write buffer, returned Ok — and then the WAL files were
        // deleted. kill -9 in that window lost the acked transaction (reopen:
        // empty WAL, no segment). The barrier spans [store-buffer flush →
        // WAL truncation + LSN persist]; writers hold one stripe or the
        // global lock, so taking all stripes then the global lock cannot
        // cycle. Lock order checkpoint_mutex → stripes → write_lock, same as
        // backup_to. Writers block for the barrier's duration — the price of
        // not losing acked commits.
        let _stripe_barriers: Vec<parking_lot::MutexGuard<'_, ()>> =
            self.autocommit_locks.iter().map(|s| s.lock()).collect();
        let _write_barrier = self.write_lock.lock();

        // 🔥 Flush ColSegmentStore write buffers BEFORE the WAL truncation
        // decision. This is critical for two reasons:
        // 1. ColSegmentStore is the source of truth (v0.3.0+). Once flush_buffer
        //    succeeds, the WAL data is redundant and can be safely truncated.
        // 2. Without this, the write_buf grows unboundedly (up to 100K rows =
        //    ~22MB heap per table) because the auto-checkpoint never flushes it.
        for entry in self.col_segment_stores.iter() {
            if let Err(e) = entry.flush_buffer() {
                debug_log!(
                    "[Flush] ColSegmentStore flush failed for {}: {:?}",
                    entry.key(),
                    e
                );
            }
            entry.release_query_memory();
        }

        if let Err(e) = self.columnar_store.flush_all() {
            warn_log!("[Flush] Columnar store flush failed: {}", e);
        }

        // 🔒 v0.12.9: persist FTS in-memory state (tombstones + pending
        // postings) BEFORE the WAL truncation below. The truncation removes
        // the replay that would otherwise re-apply text mutations on reopen,
        // and an UPDATE changes total_docs by ZERO — the open-time count
        // predicate cannot see the lost tombstone/re-post. Bounded try-write
        // past the drain wait above: if the builder still holds a lock, skip
        // — same exposure as before this fix, never worse.
        if !self.try_flush_text_indexes_bounded(std::time::Duration::from_secs(2)) {
            warn_log!(
                "[checkpoint] FTS flush skipped (index lock contention) — \
                 text index may lag until close"
            );
        }

        let checkpoint_done = if immutable_queue_len == 0 || !self.col_segment_stores.is_empty() {
            // All data has been flushed:
            // - LSM memtables are empty (immutable_queue is 0), OR
            // - ColSegmentStore tables are the source of truth and have been
            //   flushed above. For these tables, WAL records are redundant once
            //   the segment files are written. The WAL exists only for crash
            //   recovery of unflushed write_buf data.
            self.wal.checkpoint_all()?;
            // 🔴 0.18.8: the WAL is cut — no record of a dropped table is left in it.
            if let Ok(mut dropped) = self.dropped_in_wal.lock() {
                dropped.clear();
            }
            // Persist write_lsn so restarts survive clock regression.
            // 🔑 F2: fold the DIRTY catalog payload into the same rewrite —
            // two separate whole-file rewrites cost 2×2 fsyncs.
            let current_lsn = self.write_lsn.load(std::sync::atomic::Ordering::SeqCst);
            let mut sections = vec![(
                crate::database::meta_store::MetaSection::Lsn,
                current_lsn.to_le_bytes().to_vec(),
            )];
            match self.table_registry.catalog_payload_if_dirty() {
                Some(Ok(payload)) => {
                    sections.push((crate::database::meta_store::MetaSection::Catalog, payload))
                }
                Some(Err(e)) => warn_log!(
                    "[checkpoint] catalog payload snapshot failed: {} — counters persist deferred",
                    e
                ),
                None => {}
            }
            self.meta_store.update_sections(sections)?;
            // 🔑 Clear only AFTER the durable write succeeded — a failed
            // write leaves the flag set so the next checkpoint retries.
            self.table_registry.clear_counters_dirty();
            true
        } else {
            false
        };

        let min_active_ts = self.txn_coordinator.get_min_active_timestamp();
        if let Err(e) = self.version_store.vacuum(min_active_ts) {
            warn_log!("[Flush] Version store vacuum failed: {}", e);
        }
        // Only reset pending_updates if WAL checkpoint was actually performed.
        // If skipped (new writes arrived during flush), keep the counter so
        // the next checkpoint knows there's outstanding data to flush.
        if checkpoint_done {
            self.pending_updates.store(0, Ordering::Relaxed);
        }

        // 🔥 Compact ColSegmentStore segments to reclaim disk and reduce segment
        // count. Without this, bulk INSERT creates many small segments (one per
        // flush) that stay on disk forever, growing linearly with data volume.
        // force_compact_all merges all segments into one, dropping tombstones
        // and old versions. This is the single most effective disk-reduction
        // operation for ColSegmentStore tables.
        // 🔒 Snapshot Arcs BEFORE looping — iter() holds shard read locks
        // while the loop body runs; force_compact_all can take seconds on
        // large tables, stalling every concurrent INSERT (entry() write on
        // this map) for the whole compaction. Snapshot-then-work keeps the
        // shard locks held only for the Arc clones.
        let stores: Vec<(String, Arc<crate::storage::col_segment::ColSegmentStore>)> = self
            .col_segment_stores
            .iter()
            .map(|e| (e.key().clone(), Arc::clone(e.value())))
            .collect();
        for (table_name, store) in stores {
            // 🔴 小尾巴只合并尾巴, 不为它重写整张表（见 `compact_for_checkpoint`）
            if let Err(e) = store.compact_for_checkpoint() {
                warn_log!(
                    "[Flush] ColSegmentStore compaction failed for {}: {:?}",
                    table_name,
                    e
                );
            }
            // 🔑 Durability + disk-reclamation point: force_compact_all retires
            // the superseded segment ids into pending_gc but DEFERS the physical
            // file deletion to sync_manifest. Without this call, a checkpoint
            // that compacts 20 segments leaves all 20 old files on disk alongside
            // the merged one — the table occupies 2× its data size until the next
            // reopen happens to sweep them (measured: 322MB vs 161MB after
            // checkpoint on a 100K×384 table).
            if let Err(e) = store.sync_manifest() {
                debug_log!(
                    "[Flush] ColSegmentStore manifest sync failed for {}: {:?}",
                    table_name,
                    e
                );
            }
            // Release pages after compaction (old segments are dropped, their
            // mmap pages should be returned to the OS).
            store.release_query_memory();
        }

        // 🔑 F2: persist the catalog ONLY when counters changed since the
        // last durable write (covers checkpoint_done=false and bumps that
        // arrived while the checkpoint ran). Clean → zero fsyncs.
        match self.table_registry.catalog_payload_if_dirty() {
            Some(Ok(payload)) => {
                if let Err(e) = self
                    .meta_store
                    .update_section(crate::database::meta_store::MetaSection::Catalog, payload)
                {
                    warn_log!("[Flush] Auto-increment persistence failed: {}", e);
                } else {
                    // 🔑 Clear after success only — failure retries next ckpt.
                    self.table_registry.clear_counters_dirty();
                }
            }
            Some(Err(e)) => warn_log!("[Flush] catalog payload snapshot failed: {}", e),
            None => {}
        }

        Ok(())
    }

    /// Flush all indexes (timestamp, vector, spatial, text, column)
    ///
    /// When the async index-builder pipeline is active, vector and text indexes
    /// are skipped because the builder thread holds their write locks.
    pub fn flush_all_indexes(&self) -> Result<()> {
        let async_pipeline = self.is_async_index_pipeline_active();

        // 🔑 async pipeline 激活时，所有索引由后台 index-builder 线程增量构建
        //（batch_build spawn 子线程，insert_batch 持索引内部写锁）。如果这里同时
        // flush 任何索引，都会和子线程竞争锁 → 死锁（close/checkpoint 卡死根因）。
        // async 模式下索引是可重建的派生数据，flush 多余（重启从数据重建），
        // 全部跳过。这一致地覆盖 timestamp/vector/text/ioctree/column 全部索引。
        if async_pipeline {
            return Ok(());
        }

        // P1 lazy: flush only an already-materialized timestamp index —
        // flushing an uninitialized one would create the file on
        // TIMESTAMP-free databases at close/checkpoint.
        if let Some(ts_idx) = self.timestamp_index.get_if_init() {
            ts_idx.write().flush()?;
        }
        self.flush_vector_indexes()?;
        self.flush_text_indexes()?;
        self.flush_ioctree_indexes()?;

        // 🔴 0.18.7: 写不出整份的列索引摘出查询 —— 它的文件缺着表里已有的变更
        // （见 `column_index_unusable`）。
        let indexes_to_flush = self.distinct_column_indexes();
        for index in indexes_to_flush {
            if let Err(e) = index.flush() {
                self.column_index_unusable(&index);
                return Err(e);
            }
        }

        Ok(())
    }

    /// 🔁 backup 专用索引 flush: 与 checkpoint/Drop 不同, backup_to 不能停掉
    /// async 管线(备份完库还要继续服务), 而快照文件必须反映当前索引状态——
    /// 否则 FTS 的内存 pending posting lists(以及 builder 未落盘的批次)不进
    /// 快照, 备份里的全文检索静默缺数据(实测 500 行快照只含 396)。
    ///
    /// 锁安全: 调用方(backup_to)已持有全部 autocommit 写条带 + 全局写锁 +
    /// checkpoint_mutex —— 没有新写能入队 index batch。pending_index_batches
    /// 的记账在 BatchGuard::Drop(批次完全处理完、索引写锁已释放)时递减,
    /// 因此先排空队列 ⇒ flush 时 builder 不持任何索引写锁, 无锁竞争。
    fn flush_all_indexes_for_backup(&self) -> Result<()> {
        if self.has_pending_index_batches() {
            let drained = self.wait_for_indexes_ready_timeout(std::time::Duration::from_secs(10));
            if !drained {
                // 🔒 Proceeding while a builder sub-thread may still hold an
                // index write lock is the historical close/checkpoint deadlock
                // shape — fail the backup instead (indexes are derived data;
                // the caller can retry once the builder catches up).
                return Err(StorageError::InvalidData(
                    "index builder still busy after 10s — retry backup".into(),
                ));
            }
        }
        // P1 lazy: flush only an already-materialized timestamp index —
        // flushing an uninitialized one would create the file on
        // TIMESTAMP-free databases at close/checkpoint.
        if let Some(ts_idx) = self.timestamp_index.get_if_init() {
            ts_idx.write().flush()?;
        }
        self.flush_vector_indexes()?;
        self.flush_text_indexes()?;
        self.flush_ioctree_indexes()?;
        let indexes_to_flush = self.distinct_column_indexes();
        for index in indexes_to_flush {
            if let Err(e) = index.flush() {
                self.column_index_unusable(&index);
                return Err(e);
            }
        }
        Ok(())
    }
}
