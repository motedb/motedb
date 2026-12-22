//! Database Table Management
//!
//! Extracted from database_legacy.rs
//! Contains table schema management and helper methods

use crate::types::{RowId, TableSchema};
use crate::Result;
use std::sync::Arc;

use super::core::MoteDB;
use super::index_metadata::resolve_index_name_convention;

/// 删掉一个索引在磁盘上的文件或目录; 已经不在了就当删过。删不掉只记日志, 不让
/// DROP 因为清理失败而报错（Windows 上文件还开着的时候删不掉）。
pub(crate) fn remove_index_files(path: &std::path::Path) {
    let result = if path.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    };
    match result {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            warn_log!("[drop_index] could not remove '{}': {}", path.display(), e);
        }
    }
}

impl MoteDB {
    /// Create a new table with schema
    ///
    /// Automatically creates a primary key index if defined
    ///
    /// # Example
    /// ```ignore
    /// use motedb::types::{ColumnDef, ColumnType, TableSchema};
    ///
    /// let schema = TableSchema::new(
    ///     "users".to_string(),
    ///     vec![
    ///         ColumnDef::new("id".to_string(), ColumnType::Integer, 0),
    ///         ColumnDef::new("name".to_string(), ColumnType::Text, 1),
    ///     ],
    /// )
    /// .with_primary_key("id".to_string());
    ///
    /// db.create_table(schema)?;
    /// ```
    pub fn create_table(&self, schema: TableSchema) -> Result<()> {
        ensure_open!(self);
        // 🔴 Reject vector dims beyond the storage layout before anything is
        // written: `dim as u16` truncation corrupts the whole column at flush
        // (70000-dim inserts read back as 55575-dim garbage). SQL CREATE/ALTER
        // are gated in the executor; the raw TableSchema path is gated here.
        for ct in schema.col_types() {
            if let crate::types::ColumnType::Tensor(dim) = ct {
                if *dim > 65535 {
                    return Err(crate::StorageError::InvalidData(format!(
                        "VECTOR dimension {} exceeds the 65535 storage limit (u16 dim header)",
                        dim
                    )));
                }
            }
        }
        // 🔴 0.18.8: a table dropped since the WAL was last cut — or one whose records
        // the WAL still holds — is not made again under its name before the WAL is cut.
        self.cut_wal_before_recreating(&schema.name)?;

        // Register table in catalog (acquires metadata.write() lock)
        self.table_registry.create_table(schema.clone())?;
        // 🔓 Lock released here

        // Initialize row count counter for COUNT(*) fast path
        self.table_row_count.insert(
            schema.name.clone(),
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
        );

        // 🚀 Auto-create column index for PRIMARY KEY (if not AUTO_INCREMENT)
        // AUTO_INCREMENT PKs don't need a column index because PK value == row_id.
        // Non-AUTO_INCREMENT PKs need an index for point queries to be O(log N) instead of O(N).
        //
        // 🔥 ColSegmentStore tables use the segment's RowMap (sorted keys) for
        // O(log N) binary-search PK lookups — a disk-based column index is
        // redundant and wastes disk + memory (4GB for 2M rows). We still create
        // the in-memory PK lookup cache for O(1) hot-key resolution.
        if let Some(_pk_col) = schema.primary_key() {
            if !schema.is_primary_key_auto_increment() {
                // Always create in-memory PK lookup (bounded LRU, O(1) hot keys).
                let pk_cache = Arc::new(crate::database::pk_cache::PkLookupCache::new(
                    self.pk_lookup_capacity,
                ));
                self.pk_lookup.insert(schema.name.clone(), pk_cache);

                // The row map finds a row by its key only when the key is the
                // row id — an Integer primary key. Any other primary key is
                // checked through a column index on the key column
                // (`pk_key::indexed_pk_position`): the table starts with it.
                if let Some(pos) = crate::database::pk_key::indexed_pk_position(&schema) {
                    let column = schema.columns[pos].name.clone();
                    self.create_column_index(&schema.name, &column)?;
                }
            }
        }

        // Register TimeSeries tables with the columnar store
        if schema.table_type == crate::types::TableType::TimeSeries {
            if let Ok(table_id) = self.table_registry.get_table_id(&schema.name) {
                if let Err(e) = self.columnar_store.register_table(table_id, &schema) {
                    eprintln!(
                        "[WARN] Failed to register columnar table '{}': {}",
                        schema.name, e
                    );
                }
            }
        }

        Ok(())
    }

    /// 🔴 0.18.8: cuts the WAL when `name` was dropped since it was last cut, or
    /// when the WAL still holds records of a table of that name that is gone
    /// (see [`Self::dropped_in_wal`]): the records name the table, and the next
    /// replay would put the dropped table's rows into the new one. Every table
    /// goes through [`Self::create_table`], but one — the continuous views'
    /// system table is registered in the catalog directly, and calls this.
    pub(crate) fn cut_wal_before_recreating(&self, name: &str) -> Result<()> {
        if self
            .dropped_in_wal
            .lock()
            .map(|dropped| dropped.contains(name))
            .unwrap_or(false)
        {
            self.checkpoint()?;
        }
        Ok(())
    }

    /// 🔴 0.18.8: every table whose primary key is checked through a column
    /// index on the key column has that index (`pk_key::indexed_pk_position`).
    /// Tables created by an earlier release have none: their key was not
    /// checked after a reopen, and a duplicate went in. Called at `open()`;
    /// an index that cannot be built now is tried again at the next one.
    pub(crate) fn ensure_primary_key_indexes(&self) -> Result<()> {
        use crate::database::index_metadata::IndexType;
        for table in self.table_registry.list_tables()? {
            let schema = self.table_registry.get_table(&table)?;
            let Some(pos) = crate::database::pk_key::indexed_pk_position(&schema) else {
                continue;
            };
            let column = schema.columns[pos].name.clone();
            if self
                .index_registry
                .find_by_column(&table, &column, IndexType::Column)
                .is_some()
            {
                continue;
            }
            match self.create_column_index(&table, &column) {
                Ok(()) => debug_log!(
                    "[open] column index '{table}.{column}' built: the primary key is checked \
                     through it"
                ),
                Err(e) => warn_log!(
                    "[open] column index '{table}.{column}' not built ({e}); the primary key \
                     of '{table}' is checked against this session's rows until it is"
                ),
            }
        }
        Ok(())
    }

    /// Whether `column` of `table` is a primary key checked through a column
    /// index (see [`crate::database::pk_key::indexed_pk_position`]) — the
    /// index on it cannot simply go.
    pub(crate) fn is_indexed_primary_key(&self, table: &str, column: &str) -> bool {
        let Ok(schema) = self.table_registry.get_table(table) else {
            return false;
        };
        crate::database::pk_key::indexed_pk_position(&schema)
            .is_some_and(|pos| schema.columns[pos].name == column)
    }

    /// Drop a table
    ///
    /// Deletes row data (LSM tombstones), drops all indexes — the in-memory
    /// handles, their registry entries and their files under `indexes/` —
    /// cleans up caches, and removes table metadata.
    pub fn drop_table(&self, table_name: &str) -> Result<()> {
        ensure_open!(self);

        // 🔴 0.18.8: the table's entries in the timestamp index, while its rows
        // are still there to read. The index is the database's — DROP TABLE
        // left them in, and the row ids were handed out again after a reopen:
        // `query_timestamp_range` answered for the new rows.
        let timestamp_entries = match self.table_registry.get_table(table_name) {
            Ok(_) => self.live_timestamp_entries(table_name).unwrap_or_default(),
            Err(_) => Vec::new(),
        };

        // 1. Remove from catalog FIRST — prevents concurrent INSERT/UPDATE/DELETE
        //    from writing new data while we're cleaning up. Operations on this
        //    table will get "table not found" from this point forward.
        self.table_registry.drop_table(table_name)?;
        // 🔴 0.18.8: its records are in the WAL until it is cut; a table made again
        // under the name before that would take them (`dropped_in_wal`).
        if let Ok(mut dropped) = self.dropped_in_wal.lock() {
            dropped.insert(table_name.to_string());
        }

        // 2. Delete row data from LSM (tombstones for compaction to reclaim)
        let table_prefix = self.compute_table_prefix(table_name);
        let start_key = table_prefix << 32;
        let end_key = (table_prefix << 32) | 0xFFFF_FFFF;
        // Use write_lsn for tombstone timestamp, same as every other write path.
        // SystemTime can jump backward (NTP, VM migration), which would cause the
        // tombstone to be ignored and table rows to reappear after DROP.
        let timestamp = self
            .write_lsn
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Err(e) = self.lsm_engine.delete_range(start_key, end_key, timestamp) {
            warn_log!(
                "[drop_table] delete_range failed for '{}': {:?}",
                table_name,
                e
            );
        }

        // 3. Flush so tombstones reach SSTables (enables compaction cleanup)
        if let Err(e) = self.lsm_engine.flush() {
            warn_log!("[drop_table] flush failed for '{}': {:?}", table_name, e);
        }

        // 4. Drop columnar store for TimeSeries tables
        if let Err(e) = self.columnar_store.drop_table(table_name) {
            warn_log!(
                "[drop_table] columnar drop failed for '{}': {:?}",
                table_name,
                e
            );
        }

        // 5. 这张表的索引: 按登记项逐个摘掉, 登记项和磁盘上的文件一并删掉。
        //    🔴 0.18.7 之前按名字猜（这里: "t." 开头或与表同名; SQL 的 DROP TABLE
        //    另有一条: 名字里含 `_t`）: 自定义名字的索引留在内存里, 别的表名字里带
        //    `_t` 的索引反而被摘掉; 文件从来不删 —— 向量索引的图留在盘上, 重开时又按
        //    目录加载回来。
        //    先从内存里摘掉再删文件: 索引对象的文件句柄 / 映射要先关掉。
        let indexes_dir = self.path.join("indexes");
        let indexes = self.index_registry.list_table_indexes(table_name);
        let names: Vec<String> = indexes.iter().map(|meta| meta.name.clone()).collect();
        for meta in indexes {
            match meta.index_type {
                crate::database::index_metadata::IndexType::Vector => {
                    self.vector_indexes.remove(&meta.name);
                }
                crate::database::index_metadata::IndexType::Text => {
                    self.text_indexes.remove(&meta.name);
                }
                crate::database::index_metadata::IndexType::Column => {
                    self.column_indexes.remove(&meta.name);
                    // 列索引在内存里还以 "表.列" 为名登记了一份
                    let alias = format!("{}.{}", meta.table_name, meta.column_name);
                    if alias != meta.name {
                        self.column_indexes.remove(&alias);
                    }
                }
                crate::database::index_metadata::IndexType::Octree => {
                    self.ioctree_indexes.remove(&meta.name);
                }
            }
            let paths = meta.paths_on_disk(&indexes_dir);
            // 名字里带点的全文索引（"a.b"）与另一张表上的 "a" 落在同一个目录上:
            // 那一个还登记着时文件不能删
            if !self
                .index_registry
                .paths_shared_with_other_indexes(&indexes_dir, &paths, &names)
            {
                for path in &paths {
                    remove_index_files(path);
                }
            }
        }
        self.index_registry.remove_by_table(table_name);

        // 没有登记项、却以 "{表}.{列}" 为名留在内存里的列索引也一并摘掉（0.18.6 及更早
        // 的 Rust create_column_index 建的; 打开数据库时补登记的那一步只在写模式下跑,
        // 只读打开之后不会补）。留着的话同名表重建之后 query_by_column 还按旧索引回答。
        let dot_prefix = format!("{table_name}.");
        let orphans: Vec<String> = self
            .column_indexes
            .iter()
            .filter(|entry| {
                entry.key().starts_with(&dot_prefix)
                    && self.index_registry.get(entry.key()).is_none()
            })
            .map(|entry| entry.key().clone())
            .collect();
        for key in orphans {
            self.column_indexes.remove(&key);
            remove_index_files(&indexes_dir.join(format!("column_{key}.idx")));
        }

        // 6. Invalidate row cache for this table
        self.row_cache.invalidate_table(table_name);

        // 7. Remove remaining runtime state
        self.pk_lookup.remove(table_name);
        self.table_auto_increment.remove(table_name);
        self.table_row_count.remove(table_name);

        // 8. Drop the ColSegmentStore (columnar source of truth) and its
        //    on-disk segment files, plus the write-buffer / synced-sstable
        //    aliases. This used to live only in the SQL DROP TABLE executor;
        //    the raw API left the store registered, so re-creating a table of
        //    the same name resurrected the dropped rows (and recovery
        //    re-adopted the old segment directory for the new table).
        if let Some(entry) = self.col_segment_stores.get(table_name) {
            if let Err(e) = entry.value().drop_all() {
                warn_log!(
                    "[drop_table] segment store drop failed for '{}': {:?}",
                    table_name,
                    e
                );
            }
        }
        self.col_segment_stores.remove(table_name);
        self.columnar_write_bufs.remove(table_name);
        self.columnar_sstables.remove(table_name);

        // 9. 🔴 0.18.8: out of the timestamp index — the table is gone from the
        //    catalog, so what is left with a TIMESTAMP column is "another table".
        if !timestamp_entries.is_empty() {
            let others = self.timestamp_tables();
            if let Err(e) = self.drop_timestamp_entries(timestamp_entries, &others) {
                warn_log!(
                    "[drop_table] timestamp index entries of '{}' stay in the index: {:?}",
                    table_name,
                    e
                );
            }
        }
        Ok(())
    }

    /// 🔴 0.18.8: Give up the segments of `table_name` whose files are gone —
    /// what `ALTER TABLE t FORGET MISSING SEGMENTS` does.
    ///
    /// A segment the manifest lists whose file is missing is not settled:
    /// its rows are not read, and while it is like that the table takes no
    /// new rows (a primary key that lives in that file would be accepted
    /// again, and once the file was back the new row would have taken the
    /// old one's place). It is settled by putting the file back — close the
    /// database, put it back, open — or by this.
    ///
    /// This writes the manifest and nothing else on disk: no file is removed
    /// or changed. From here on those rows are not the table's, for good: a
    /// file that turns up under such a segment's id is never taken back. The
    /// table's indexes are built again from the rows that remain, so no
    /// index answers for a row that is gone. A segment whose file is there
    /// but cannot be opened is not touched by it — that one is settled by
    /// restoring the file, or by removing it and calling this.
    ///
    /// Returns the ids given up, lowest first; empty when there was nothing
    /// to give up (safe to repeat). A file that comes back while the database
    /// is open is not loaded, and its segment is not given up either: the
    /// call has nothing to give up, the table goes on taking no new rows, and
    /// a warning says which file it is — close and open the database to load
    /// it.
    ///
    /// # Example
    /// ```ignore
    /// for id in db.forget_missing_segments("events")? {
    ///     println!("gave up segment {id}");
    /// }
    /// ```
    pub fn forget_missing_segments(&self, table_name: &str) -> Result<Vec<u64>> {
        Ok(self.settle_missing_segments(table_name)?.0)
    }

    /// [`Self::forget_missing_segments`] and, besides the ids given up, the
    /// segments found missing whose file is back after all.
    pub(crate) fn settle_missing_segments(&self, table_name: &str) -> Result<(Vec<u64>, Vec<u64>)> {
        ensure_open!(self);
        if self.read_only {
            return Err(crate::StorageError::InvalidData(
                "database is opened read-only — giving up segments writes the manifest; \
                 open it read-write"
                    .into(),
            ));
        }
        let schema = self.table_registry.get_table(table_name)?;
        let store = self.get_or_create_col_segment_store(table_name, schema.col_types())?;
        // The checkpoint's lock order — every autocommit stripe, then the
        // write lock — so that no row lands between the manifest record and
        // the indexes built after it.
        let _stripes: Vec<parking_lot::MutexGuard<'_, ()>> =
            self.autocommit_locks.iter().map(|s| s.lock()).collect();
        let _writers = self.write_lock.lock();
        let (given_up, back) = store.forget_missing_segments()?;
        if !back.is_empty() {
            let files: Vec<String> = back.iter().map(|id| format!("{id:010}.sst")).collect();
            warn_log!(
                "[forget] table '{}': the file(s) {} of segment(s) found missing are back; \
                 they are not loaded — close and open the database to load them",
                table_name,
                files.join(", ")
            );
        }
        if !given_up.is_empty() {
            let files: Vec<String> = given_up.iter().map(|id| format!("{id:010}.sst")).collect();
            warn_log!(
                "[forget] table '{}': segment(s) {} given up — their rows are no longer the \
                 table's; its indexes are built again from the rows that remain",
                table_name,
                files.join(", ")
            );
            self.rebuild_indexes_of_table(table_name);
            // 🔴 0.18.8: the timestamp index is the database's, not the table's —
            // it is not built again above. Take out the entries of the rows that
            // are no table's now; while another table has a segment that is not
            // settled, a row that cannot be read is not known to be gone, and
            // the entries stay until the database is whole.
            if crate::storage::col_segment::ColSegmentStore::any_unsettled_store() {
                warn_log!(
                    "[forget] table '{}': a table still has a segment that is not settled; the \
                     timestamp index keeps the entries of the rows given up until it is whole",
                    table_name
                );
            } else {
                match self.purge_dead_timestamp_entries() {
                    Ok(0) => {}
                    Ok(n) => {
                        debug_log!("[forget] timestamp index: {n} entries of gone rows taken out")
                    }
                    Err(e) => warn_log!(
                        "[forget] table '{}': the timestamp index keeps the entries of the rows \
                         given up ({e})",
                        table_name
                    ),
                }
            }
        }
        Ok((given_up, back))
    }

    /// 🔴 0.18.8: the indexes of `table_name`, each built again from the rows
    /// the table has now. Called after segments were given up: every kind of
    /// index may still hold entries for rows that are no longer the table's,
    /// and a row written under a row id one of them had would be answered for
    /// it. One that cannot be built is taken out of service — queries scan
    /// the table, or error on it — until a rebuild succeeds.
    fn rebuild_indexes_of_table(&self, table_name: &str) {
        use crate::database::index_metadata::IndexType;
        let schema = match self.table_registry.get_table(table_name) {
            Ok(schema) => schema,
            Err(_) => return,
        };
        let of_table = |kind: IndexType| -> Vec<(String, String)> {
            self.index_registry
                .list_by_type(kind)
                .into_iter()
                .filter_map(|name| {
                    let (table, column) = self.index_registry.resolve_index_name(&name)?;
                    (table == table_name).then_some((name, column))
                })
                .collect()
        };

        for (name, column) in of_table(IndexType::Column) {
            match self.rebuild_column_index(table_name, &column, &name) {
                Ok(index) => {
                    self.publish_column_index(table_name, &column, &name, index);
                    self.index_registry.clear_stale(&name);
                }
                Err(e) => {
                    // Out of service until it has been built again — the next
                    // checkpoint tries.
                    let standard = format!("{table_name}.{column}");
                    let existing = self
                        .column_indexes
                        .get(&name)
                        .map(|r| Arc::clone(r.value()))
                        .or_else(|| {
                            self.column_indexes
                                .get(&standard)
                                .map(|r| Arc::clone(r.value()))
                        });
                    match existing {
                        Some(index) => self.column_index_unusable(&index),
                        None => self.index_registry.mark_stale(&name),
                    }
                    warn_log!(
                        "[forget] column index '{name}': could not be built again ({e}); \
                         it stays out of service",
                        e = e
                    );
                }
            }
        }

        for (name, column) in of_table(IndexType::Text) {
            let rebuilt = self.reset_text_index(&name).and_then(|()| {
                let position = schema
                    .get_column_position(&column)
                    .ok_or_else(|| crate::StorageError::ColumnNotFound(column.clone()))?;
                self.backfill_text_index(&name, table_name, position)
                    .map(|_| ())
            });
            if let Err(e) = rebuilt {
                // Absent, so that `MATCH` on it errors instead of missing rows.
                self.text_indexes.remove(&name);
                warn_log!(
                    "[forget] text index '{name}': could not be built again ({e}); \
                     it is left absent until the database is reopened",
                    e = e
                );
            }
        }

        for (name, column) in of_table(IndexType::Vector) {
            if let Err(e) = self.rebuild_vector_index_from_table(&name, table_name, &column) {
                warn_log!(
                    "[forget] vector index '{name}': could not be built again ({e}); \
                     it is out of the index map, queries scan the table",
                    e = e
                );
            }
        }
        for (name, column) in of_table(IndexType::Octree) {
            if let Err(e) = self.rebuild_ioctree_index_from_table(&name, table_name, &column) {
                warn_log!(
                    "[forget] i-Octree index '{name}': could not be built again ({e}); \
                     it is out of the index map, queries scan the table",
                    e = e
                );
            }
        }
    }

    /// Get table schema
    ///
    /// # Example
    /// ```ignore
    /// let schema = db.get_table_schema("users")?;
    /// println!("Table has {} columns", schema.column_count());
    /// ```
    pub fn get_table_schema(&self, table_name: &str) -> Result<Arc<TableSchema>> {
        self.table_registry.get_table(table_name)
    }

    /// List all tables
    ///
    /// # Example
    /// ```ignore
    /// let tables = db.list_tables()?;
    /// for table in tables {
    ///     println!("Table: {}", table);
    /// }
    /// ```
    pub fn list_tables(&self) -> Result<Vec<String>> {
        self.table_registry.list_tables()
    }

    /// Check if table exists
    ///
    /// # Example
    /// ```ignore
    /// if db.table_exists("users") {
    ///     println!("Table exists");
    /// }
    /// ```
    pub fn table_exists(&self, table_name: &str) -> bool {
        self.table_registry.table_exists(table_name)
    }

    /// 索引名按写法对现有的表和列认一遍（[`resolve_index_name_convention`]）, 带上列在
    /// 表里的位置。
    pub(crate) fn resolve_index_target(
        &self,
        index_name: &str,
        want: Option<fn(&crate::types::ColumnType) -> bool>,
    ) -> Option<(String, String, usize)> {
        let (table, column) =
            resolve_index_name_convention(index_name, &self.table_registry, want)?;
        let schema = self.table_registry.get_table(&table).ok()?;
        let position = schema.columns.iter().find(|c| c.name == column)?.position;
        Some((table, column, position))
    }

    // ==================== Internal Helper Methods ====================

    /// Make composite key from table name and row ID
    ///
    /// Format: [table_id:32bits][row_id:32bits]
    ///
    /// Uses stable sequential table_id from registry (collision-free),
    /// replacing the old hash-based scheme that had birthday-attack collision risk.
    pub(crate) fn make_composite_key(&self, table_name: &str, row_id: RowId) -> u64 {
        let table_id = match self.table_registry.get_table_id(table_name) {
            Ok(id) => id,
            Err(_) => {
                // Table not found — use a fallback that won't collide with valid
                // sequential table_ids (which start at 1). This is defensive;
                // callers should validate table_name before reaching this point.
                debug_log!(
                    "[make_composite_key] table '{}' not registered, using reserved id",
                    table_name
                );
                u32::MAX
            }
        };
        ((table_id as u64) << 32) | (row_id & 0xFFFFFFFF)
    }

    /// Compute table prefix (upper 32 bits of composite key)
    ///
    /// Uses stable sequential table_id from registry (collision-free).
    pub(crate) fn compute_table_prefix(&self, table_name: &str) -> u64 {
        let table_id = self.table_registry.get_table_id(table_name).unwrap_or(0);
        table_id as u64
    }

    // Note: create_column_index() has been moved to indexes/column.rs
    // Removed duplicate definition to avoid E0592
}

#[cfg(test)]
mod tests {
    use crate::Database;
    use tempfile::TempDir;

    fn setup_db() -> (Database, TempDir) {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        (db, dir)
    }

    #[test]
    fn test_create_table_basic() {
        let (db, _dir) = setup_db();
        db.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT, score FLOAT)")
            .unwrap();
        // Should not panic
    }

    #[test]
    fn test_create_table_duplicate_name() {
        let (db, _dir) = setup_db();
        db.execute("CREATE TABLE t1 (a INT)").unwrap();
        let result = db.execute("CREATE TABLE t1 (b INT)");
        assert!(result.is_err(), "duplicate table name should fail");
    }

    #[test]
    fn test_create_table_with_pk_insert_select() {
        let (db, _dir) = setup_db();
        db.execute("CREATE TABLE pk_test (id INT PRIMARY KEY, val INT)")
            .unwrap();
        db.execute("INSERT INTO pk_test VALUES (1, 100)").unwrap();
        db.execute("INSERT INTO pk_test VALUES (2, 200)").unwrap();

        let result = db
            .execute("SELECT id, val FROM pk_test ORDER BY id")
            .unwrap();
        use crate::sql::QueryResult;
        if let QueryResult::Select { rows, .. } = result.materialize().unwrap() {
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0][0], crate::types::Value::Integer(1));
        }
    }

    #[test]
    fn test_drop_table() {
        let (db, _dir) = setup_db();
        db.execute("CREATE TABLE t (x INT)").unwrap();
        db.execute("DROP TABLE t").unwrap();
        let result = db.execute("INSERT INTO t VALUES (1)");
        assert!(result.is_err(), "insert into dropped table should fail");
    }

    #[test]
    fn test_show_tables() {
        let (db, _dir) = setup_db();
        db.execute("CREATE TABLE a (x INT)").unwrap();
        db.execute("CREATE TABLE b (y INT)").unwrap();
        let result = db.execute("SHOW TABLES").unwrap();
        // Should return table names
        assert!(result.materialize().is_ok());
    }

    #[test]
    fn test_describe_table() {
        let (db, _dir) = setup_db();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, val FLOAT)")
            .unwrap();
        let result = db.execute("DESCRIBE t").unwrap();
        assert!(result.materialize().is_ok());
    }
}
