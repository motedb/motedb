//! Column Index Operations
//!
//! Provides column value indexing for WHERE clause optimization

use crate::database::core::MoteDB;
use crate::database::index_metadata::{IndexMetadata, IndexType};
use crate::index::column_value::{
    normalize_for_column, sortable_f64_bits, sortable_i64_bits, value_key_bytes, ColumnValueIndex,
    ColumnValueIndexConfig,
};
use crate::types::{ColumnType, RowId, Value};
use crate::{Result, StorageError};
use std::sync::Arc;

/// The column types a column index can be built on.
pub(crate) fn column_is_indexable(col_type: &ColumnType) -> bool {
    matches!(
        col_type,
        ColumnType::Integer
            | ColumnType::Float
            | ColumnType::Boolean
            | ColumnType::Timestamp
            | ColumnType::Date
            | ColumnType::Text
    )
}

/// The key a stored `value` of a `col_type` column has in a column index —
/// the same bytes `ColumnValueIndex` derives for it.
fn stored_key_of_value(col_type: &ColumnType, value: &Value) -> Result<[u8; 64]> {
    normalize_for_column(col_type, value).and_then(|v| value_key_bytes(&v))
}

/// One column of one stored table image, opened for an index fill.
enum ColumnRead {
    Fixed(crate::storage::lsm::columnar::FixedSegment),
    Text(crate::storage::lsm::columnar::TextSegment),
}

impl ColumnRead {
    /// Column `col_position` of a `col_type` column in a stored table
    /// image. An error rather than a missing column: an index built by
    /// skipping what it could not read answers queries with rows missing and
    /// no sign of it. `where_` names the image in the message.
    fn open(
        sst: &crate::storage::lsm::columnar::ColumnarSSTable,
        col_position: usize,
        col_type: &ColumnType,
        where_: &str,
    ) -> Result<Self> {
        let unreadable = |what: &str, e: StorageError| {
            StorageError::Corruption(format!(
                "column {col_position} ({what}) of {where_} cannot be read: {e}"
            ))
        };
        if matches!(col_type, ColumnType::Text) {
            sst.read_text_strict(col_position)
                .map(ColumnRead::Text)
                .map_err(|e| unreadable("text", e))
        } else {
            sst.read_fixed_i64(col_position)
                .map(ColumnRead::Fixed)
                .map_err(|e| unreadable("fixed", e))
        }
    }

    /// The key the value in row `i` has in an index on a `col_type` column;
    /// `None` when it is NULL. Byte for byte what `ColumnValueIndex` derives
    /// for the same stored value — Integer, Timestamp (micros) and Date (days)
    /// as an order-preserving i64, Float order-preserving, Boolean as 0/1,
    /// Text as its first 64 bytes.
    fn key_at(&self, col_type: &ColumnType, i: usize) -> Result<Option<[u8; 64]>> {
        let mut buf = [0u8; 64];
        let present = match (self, col_type) {
            (
                ColumnRead::Fixed(f),
                ColumnType::Integer | ColumnType::Timestamp | ColumnType::Date,
            ) => match f.get_i64(i) {
                Some(v) => {
                    buf[..8].copy_from_slice(&sortable_i64_bits(v).to_be_bytes());
                    true
                }
                None => false,
            },
            (ColumnRead::Fixed(f), ColumnType::Float) => match f.get_f64(i) {
                Some(v) => {
                    buf[..8].copy_from_slice(&sortable_f64_bits(v).to_be_bytes());
                    true
                }
                None => false,
            },
            (ColumnRead::Fixed(f), ColumnType::Boolean) => match f.get_bool(i) {
                Some(b) => {
                    buf[0] = u8::from(b);
                    true
                }
                None => false,
            },
            (ColumnRead::Text(t), ColumnType::Text) => match t.get_str(i) {
                Some(s) => {
                    let raw = s.as_bytes();
                    let len = raw.len().min(64);
                    buf[..len].copy_from_slice(&raw[..len]);
                    true
                }
                None => false,
            },
            _ => {
                return Err(StorageError::Index(format!(
                    "{col_type:?} columns cannot have a column index"
                )))
            }
        };
        Ok(present.then_some(buf))
    }
}

/// The entries a group of rows being deleted hold in one table's column
/// indexes, collected row by row and dropped once per index at the end.
///
/// 🔴 0.18.8: `remove_row_from_indexes` used to drop each row's entry right
/// there, and every drop rewrites the leaf page holding the key — a DELETE
/// of 10,000 rows on an indexed column appended ~4 KB to the index file
/// 10,000 times (11.6 s; the same rows without the index took 0.12 s). The
/// rows go first and their entries second: a failure on the way leaves
/// entries that point at deleted rows — a lookup loads the row and finds it
/// gone — never a live row missing from its index.
pub(crate) struct ColumnIndexRemoval {
    /// Index, column name, column position, the entries to drop.
    indexes: Vec<(Arc<ColumnValueIndex>, String, usize, Vec<(Value, RowId)>)>,
}

impl ColumnIndexRemoval {
    /// Take note of what `row` holds in the indexes.
    pub(crate) fn add(&mut self, row_id: RowId, row: &crate::types::Row) {
        for (_, _, position, entries) in &mut self.indexes {
            if let Some(value) = row.get(*position) {
                entries.push((value.clone(), row_id));
            }
        }
    }

    /// How much has been noted so far ([`Self::rewind_to`]).
    pub(crate) fn marks(&self) -> Vec<usize> {
        self.indexes.iter().map(|(_, _, _, e)| e.len()).collect()
    }

    /// Forget what was noted after `marks` — rows whose delete did not go
    /// through.
    pub(crate) fn rewind_to(&mut self, marks: &[usize]) {
        for ((_, _, _, entries), &n) in self.indexes.iter_mut().zip(marks) {
            entries.truncate(n);
        }
    }
}

impl MoteDB {
    /// Create a column value index for WHERE clause optimization
    ///
    /// 索引以 `"{表}.{列}"` 为名登记。这一列上已经有登记着的列索引时什么都不做（SQL
    /// 建的、自定义名字的也算）—— 此前照下面新建一遍, 把 SQL 那个索引在 "{表}.{列}" 下
    /// 的别名换成新的一份, 两个索引从此各自更新。
    pub fn create_column_index(&self, table_name: &str, column_name: &str) -> Result<()> {
        ensure_open!(self);
        if self
            .index_registry
            .find_by_column(table_name, column_name, IndexType::Column)
            .is_some()
        {
            return Ok(());
        }
        let index_name = format!("{}.{}", table_name, column_name);
        self.create_column_index_with_name(table_name, column_name, &index_name)
    }

    /// Create a column value index with custom name
    ///
    /// The index can hold Integer, Float, Boolean, Timestamp, Date and Text
    /// columns. It is filled from the table before this returns; a fill that
    /// fails leaves no index behind (the error says why).
    pub fn create_column_index_with_name(
        &self,
        table_name: &str,
        column_name: &str,
        index_name: &str,
    ) -> Result<()> {
        ensure_open!(self);
        let col_type = self.indexed_column_type(table_name, column_name)?;
        // 🔴 0.18.7: filled from the rows that are loaded; a segment file that
        // cannot be opened keeps its rows out of the index for good.
        if let Some(store) = self.col_segment_stores.get(table_name) {
            store.refuse_over_damaged_segment("an index built now")?;
        }
        let index_path = self.column_index_path(index_name);
        if let Some(dir) = index_path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        // Whatever file is there is not a starting point for a new index.
        let _ = std::fs::remove_file(&index_path);

        // During CREATE INDEX, use a larger buffer (32 MB) to reduce BTree flush
        // frequency. With default 1 MB, 300K entries require ~21 flushes.
        // With 32 MB, all entries fit in a single buffer → 1 flush.
        let config = ColumnValueIndexConfig {
            mem_buffer_size: self.column_index_buffer_size.max(32 * 1024 * 1024),
            ..Default::default()
        };
        let index = ColumnValueIndex::create(
            &index_path,
            table_name.to_string(),
            column_name.to_string(),
            config,
        )?;
        index.set_column_type(col_type.clone());
        let index_arc = Arc::new(index);

        // Visible from the first row of the fill on, under both names: a write
        // that lands meanwhile finds the index and maintains it itself.
        let standard = format!("{}.{}", table_name, column_name);
        self.column_indexes
            .insert(index_name.to_string(), index_arc.clone());
        self.column_indexes
            .entry(standard)
            .or_insert_with(|| index_arc.clone());

        let built = self
            .populate_column_index_counted(&index_arc, table_name, column_name, &col_type)
            .and_then(|_| index_arc.flush());
        // 🔑 Shrink the build buffer back to steady state. The ≥32MB buffer
        // above is only for the one-shot populate; kept at runtime it lets
        // incremental inserts pile up ~500K entries before a single giant
        // drain (multi-second stall inside one INSERT batch).
        index_arc.set_mem_buffer_size(self.column_index_buffer_size);
        if let Err(e) = built {
            self.forget_column_index(&index_arc);
            let _ = std::fs::remove_file(&index_path);
            return Err(e);
        }
        index_arc.mark_rebuilt();

        // 🔴 0.18.7: 登记项。SQL 的 CREATE INDEX 自己登记（那条路径调到这里, 名字已经
        // 在登记表里, 这里就不再写一遍）; Rust 的 create_column_index /
        // create_column_index_with_name 此前不登记 —— SHOW INDEXES 看不到这个索引,
        // DROP INDEX 报 "not found", DROP TABLE 不清理, 重开时 WAL 重放触发的重建也
        // 只认登记项: 表重放回了旧行, 索引停在落盘时的样子。表和列都在时才登记。
        if self.index_registry.get(index_name).is_none() {
            self.index_registry.register(IndexMetadata::new(
                index_name.to_string(),
                table_name.to_string(),
                column_name.to_string(),
                IndexType::Column,
            ))?;
        }

        Ok(())
    }

    /// The file of column index `index_name`.
    pub(crate) fn column_index_path(&self, index_name: &str) -> std::path::PathBuf {
        self.path
            .join("indexes")
            .join(format!("column_{index_name}.idx"))
    }

    /// The type of `table.column`, after checking a column index can hold it.
    pub(crate) fn indexed_column_type(
        &self,
        table_name: &str,
        column_name: &str,
    ) -> Result<ColumnType> {
        let schema = self.table_registry.get_table(table_name)?;
        let col_def = schema
            .columns
            .iter()
            .find(|c| c.name == column_name)
            .ok_or_else(|| StorageError::ColumnNotFound(column_name.to_string()))?;
        if !column_is_indexable(&col_def.col_type) {
            return Err(StorageError::Index(format!(
                "a column index cannot be built on {}.{}: {:?} columns are not supported \
                 (Integer, Float, Boolean, Timestamp, Date, Text)",
                table_name, column_name, col_def.col_type
            )));
        }
        Ok(col_def.col_type.clone())
    }

    /// Build the column index `index_name` on `table.column` from scratch and
    /// return it — not yet visible to queries or writes; that is the caller's
    /// step. A new file is written, whatever was there is not read.
    ///
    /// With writers locked out around the call, the index and the table agree
    /// the moment it becomes visible. The fill and the file are both checked:
    /// the file has to end up saying it holds exactly as many entries as the
    /// table has values.
    pub(crate) fn rebuild_column_index(
        &self,
        table_name: &str,
        column_name: &str,
        index_name: &str,
    ) -> Result<Arc<ColumnValueIndex>> {
        let col_type = self.indexed_column_type(table_name, column_name)?;
        // 🔴 0.18.7: see `create_column_index_with_name`. The caller takes the
        // same road as any other failed rebuild: the index stays out of
        // service and queries scan the table.
        if let Some(store) = self.col_segment_stores.get(table_name) {
            store.refuse_over_damaged_segment("an index built now")?;
        }
        let index_path = self.column_index_path(index_name);
        if let Some(dir) = index_path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        // Stale, damaged or half-written: none of it is a starting point.
        let _ = std::fs::remove_file(&index_path);

        let config = ColumnValueIndexConfig {
            mem_buffer_size: self.column_index_buffer_size.max(32 * 1024 * 1024),
            ..Default::default()
        };
        let index = ColumnValueIndex::create(
            &index_path,
            table_name.to_string(),
            column_name.to_string(),
            config,
        )?;
        index.set_column_type(col_type.clone());
        let index_arc = Arc::new(index);
        let built = self
            .populate_column_index_counted(&index_arc, table_name, column_name, &col_type)
            .and_then(|built| {
                index_arc.flush()?;
                match index_arc.stored_entry_count() {
                    Some(n) if n == built => Ok(()),
                    other => Err(StorageError::Corruption(format!(
                        "column index '{}' was built with {} entries, its file says {:?}",
                        index_name, built, other
                    ))),
                }
            });
        index_arc.set_mem_buffer_size(self.column_index_buffer_size);
        if let Err(e) = built {
            let _ = std::fs::remove_file(&index_path);
            return Err(e);
        }
        index_arc.mark_rebuilt();
        Ok(index_arc)
    }

    /// Make `index` the column index queries and writes see for
    /// `table.column`, under its own name and under `"{table}.{column}"`.
    pub(crate) fn publish_column_index(
        &self,
        table_name: &str,
        column_name: &str,
        index_name: &str,
        index: Arc<ColumnValueIndex>,
    ) {
        let standard = format!("{}.{}", table_name, column_name);
        self.column_indexes
            .insert(index_name.to_string(), index.clone());
        self.column_indexes.insert(standard, index);
    }

    /// Take an index out of the query-visible set under every name it has.
    pub(crate) fn forget_column_index(&self, index: &Arc<ColumnValueIndex>) {
        let names: Vec<String> = self
            .column_indexes
            .iter()
            .filter(|e| Arc::ptr_eq(e.value(), index))
            .map(|e| e.key().clone())
            .collect();
        for name in names {
            self.column_indexes.remove(&name);
        }
    }

    /// A write into the column index on `table.column` failed. The row itself
    /// is stored, so the index is wrong from here on — and a wrong index
    /// answers queries with rows missing, or rows that are gone. Take it out
    /// of the query-visible set until it has been rebuilt from the table, and
    /// say so in the registry, which outlives this process: the next
    /// checkpoint, close or open rebuilds it.
    pub(crate) fn column_index_write_failed(
        &self,
        table_name: &str,
        column_name: &str,
        error: &StorageError,
    ) {
        warn_log!(
            "[column index] {}.{}: a write failed ({}); the index is taken out of service \
             until it has been rebuilt from the table",
            table_name,
            column_name,
            error
        );
        let standard = format!("{}.{}", table_name, column_name);
        if let Some(index_ref) = self.column_indexes.get(&standard) {
            let index = Arc::clone(index_ref.value());
            drop(index_ref);
            index.mark_incomplete();
            self.forget_column_index(&index);
        }
        match self
            .index_registry
            .find_by_column(table_name, column_name, IndexType::Column)
        {
            Some(name) => self.index_registry.mark_stale(&name),
            None => self.index_registry.mark_stale(&standard),
        }
    }

    /// What a group of rows being deleted holds in one table's column
    /// indexes — collected as the rows go, dropped from each index in one
    /// pass at the end ([`Self::remove_from_column_indexes`]).
    pub(crate) fn column_index_removal(&self, table_name: &str) -> Result<ColumnIndexRemoval> {
        let schema = self.table_registry.get_table(table_name)?;
        let mut indexes = Vec::new();
        for col_def in &schema.columns {
            let standard = format!("{table_name}.{}", col_def.name);
            if let Some(index) = self.column_indexes.get(&standard) {
                indexes.push((
                    Arc::clone(index.value()),
                    col_def.name.clone(),
                    col_def.position,
                    Vec::new(),
                ));
            }
        }
        Ok(ColumnIndexRemoval { indexes })
    }

    /// Drop what `removal` collected from the table's column indexes, once
    /// per index: a page of the index file is written once however many of
    /// its keys go, not once per key.
    pub(crate) fn remove_from_column_indexes(&self, table_name: &str, removal: ColumnIndexRemoval) {
        for (index, column, _, entries) in removal.indexes {
            if let Err(e) = index.delete_many(entries) {
                self.column_index_write_failed(table_name, &column, &e);
            }
        }
    }

    /// Rebuild the column indexes a failed write took out of service.
    ///
    /// With every writer locked out (the checkpoint's lock order: all
    /// autocommit stripes, then the global write lock), so that no row can
    /// land between the fill and the moment the new index becomes visible.
    /// One that cannot be rebuilt stays out of service and is tried again
    /// next time; queries scan the table meanwhile.
    pub(crate) fn rebuild_stale_column_indexes(&self) {
        let stale: Vec<(String, String, String)> = self
            .index_registry
            .list_by_type(IndexType::Column)
            .into_iter()
            .filter_map(|name| {
                let meta = self.index_registry.get(&name)?;
                meta.stale
                    .then_some((name, meta.table_name, meta.column_name))
            })
            .collect();
        if stale.is_empty() {
            return;
        }
        let _stripes: Vec<parking_lot::MutexGuard<'_, ()>> =
            self.autocommit_locks.iter().map(|s| s.lock()).collect();
        let _writers = self.write_lock.lock();
        for (name, table, column) in stale {
            match self.rebuild_column_index(&table, &column, &name) {
                Ok(index) => {
                    self.publish_column_index(&table, &column, &name, index);
                    self.index_registry.clear_stale(&name);
                }
                Err(e) => warn_log!(
                    "[column index] '{}': rebuild failed ({}); it stays out of service",
                    name,
                    e
                ),
            }
        }
    }

    /// An index that could not be written whole is not trusted with queries
    /// either: out of service until it has been rebuilt from the table.
    pub(crate) fn column_index_unusable(&self, index: &Arc<ColumnValueIndex>) {
        index.mark_incomplete();
        self.forget_column_index(index);
        if let Some(name) = self.index_registry.find_by_column(
            index.table_name(),
            index.column_name(),
            IndexType::Column,
        ) {
            self.index_registry.mark_stale(&name);
        }
    }

    /// Flush every column index whose file is behind, each with a deadline —
    /// for Drop, which must not hang. `false` when one of them could not be
    /// written whole: the caller then withholds its clean-close stamp, and
    /// the next open rebuilds.
    pub(crate) fn try_flush_column_indexes_bounded(&self, timeout: std::time::Duration) -> bool {
        let mut all_written = true;
        for index in self.distinct_column_indexes() {
            if !index.try_flush(timeout) {
                warn_log!(
                    "[column index] '{}.{}': could not be written whole before close; \
                     it is taken out of service and rebuilt",
                    index.table_name(),
                    index.column_name()
                );
                self.column_index_unusable(&index);
                all_written = false;
            }
        }
        all_written
    }

    /// The loaded column indexes, one object each: a custom-named index is
    /// in the map twice, under its own name and under `"{table}.{column}"`.
    pub(crate) fn distinct_column_indexes(&self) -> Vec<Arc<ColumnValueIndex>> {
        let mut seen: Vec<*const ColumnValueIndex> = Vec::new();
        self.column_indexes
            .iter()
            .filter(|e| {
                let ptr = Arc::as_ptr(e.value());
                if seen.contains(&ptr) {
                    false
                } else {
                    seen.push(ptr);
                    true
                }
            })
            .map(|e| Arc::clone(e.value()))
            .collect()
    }

    /// Whether the column index on `table.column` cannot vouch for its own
    /// answers yet: `CREATE INDEX` makes an index visible to writes before it
    /// is filled, and until the fill is done "no such value" may only mean
    /// "not reached so far". A filled index is maintained by every write; its
    /// empty answer is the table's.
    pub(crate) fn column_index_is_filling(&self, table: &str, column: &str) -> bool {
        let key = format!("{table}.{column}");
        self.column_indexes
            .get(&key)
            .is_some_and(|index| index.value().needs_rebuild() || !index.value().is_complete())
    }

    /// Whether the file of `index` is the index of `table.column` as the
    /// table stands now: it says how many entries it holds, and the table has
    /// exactly that many live, non-NULL values in the column.
    fn column_index_file_is_current(
        &self,
        index: &ColumnValueIndex,
        table: &str,
        column: &str,
    ) -> Result<bool> {
        let col_type = self.indexed_column_type(table, column)?;
        let Some(stored) = index.stored_entry_count() else {
            return Ok(false);
        };
        Ok(stored == self.count_indexable_values(table, column, &col_type)?)
    }

    /// Decide, for every column index the database knows about, whether to
    /// use its file or rebuild it. Called once, at open.
    ///
    /// A file is used as it is only when all of this holds: the last close
    /// was clean, the table had no WAL replay, the index is not marked stale
    /// (a write into it failed), and — the check that makes the rest mere
    /// shortcuts — the file's own entry count equals the table's number of
    /// live non-NULL values in the column. Everything else is rebuilt from
    /// the table. One that cannot be rebuilt is left out: queries scan the
    /// table, and the next checkpoint tries again.
    pub(crate) fn reconcile_column_indexes_at_open(
        &self,
        clean_close: bool,
        replayed_tables: &std::collections::HashSet<String>,
        adopted_indexes: &[(String, IndexType)],
    ) {
        // (index name, table, column), from the registry and — for a file
        // whose index was never registered — from the file's name.
        let mut work: Vec<(String, String, String)> = Vec::new();
        for name in self.index_registry.list_by_type(IndexType::Column) {
            if let Some((table, column)) = self.index_registry.resolve_index_name(&name) {
                work.push((name, table, column));
            }
        }
        let unregistered: Vec<String> = self
            .column_indexes
            .iter()
            .map(|e| e.key().clone())
            .filter(|key| self.index_registry.get(key).is_none())
            .collect();
        for key in unregistered {
            if let Some((table, column)) = key.split_once('.') {
                if self
                    .index_registry
                    .find_by_column(table, column, IndexType::Column)
                    .is_none()
                    && !work.iter().any(|(_, t, c)| t == table && c == column)
                {
                    work.push((key.clone(), table.to_string(), column.to_string()));
                }
            }
        }

        for (index_name, table, column) in work {
            let standard = format!("{table}.{column}");
            let existing = self
                .column_indexes
                .get(&index_name)
                .map(|r| Arc::clone(r.value()))
                .or_else(|| {
                    self.column_indexes
                        .get(&standard)
                        .map(|r| Arc::clone(r.value()))
                });
            let registered = self.index_registry.get(&index_name).is_some();
            let stale = self.index_registry.is_stale(&index_name);
            let adopted = adopted_indexes
                .iter()
                .any(|(n, k)| n == &index_name && *k == IndexType::Column);

            if let Some(index) = &existing {
                let may_trust =
                    clean_close && !stale && !adopted && !replayed_tables.contains(&table);
                let current = if may_trust {
                    match self.column_index_file_is_current(index, &table, &column) {
                        Ok(current) => current,
                        Err(e) => {
                            // Nothing left to index.
                            if matches!(
                                e,
                                StorageError::TableNotFound(_) | StorageError::ColumnNotFound(_)
                            ) || matches!(&e, StorageError::Index(_))
                            {
                                debug_log!("[Recovery] column index '{index_name}' dropped: {e}");
                                self.forget_column_index(index);
                                continue;
                            }
                            warn_log!(
                                "[Recovery] column index '{index_name}' cannot be checked ({e}); \
                                 it is rebuilt"
                            );
                            false
                        }
                    }
                } else {
                    false
                };
                if current {
                    debug_log!("[Recovery] column index '{index_name}' is current, using its file");
                    if let Ok(col_type) = self.indexed_column_type(&table, &column) {
                        index.set_column_type(col_type);
                    }
                    if stale {
                        self.index_registry.clear_stale(&index_name);
                    }
                    continue;
                }
            }

            if self.read_only {
                if let Some(index) = &existing {
                    warn_log!(
                        "[Recovery] column index '{index_name}' cannot be rebuilt in a \
                         read-only database; queries scan the table"
                    );
                    self.forget_column_index(index);
                }
                continue;
            }
            let started = std::time::Instant::now();
            match self.rebuild_column_index(&table, &column, &index_name) {
                Ok(index) => {
                    debug_log!(
                        "[Recovery] column index '{index_name}' rebuilt in {:?}",
                        started.elapsed()
                    );
                    self.publish_column_index(&table, &column, &index_name, index);
                    if registered {
                        self.index_registry.clear_stale(&index_name);
                    }
                }
                Err(e) => {
                    if let Some(index) = &existing {
                        self.forget_column_index(index);
                    }
                    if registered {
                        self.index_registry.mark_stale(&index_name);
                    }
                    warn_log!(
                        "[Recovery] ⚠️ column index '{index_name}' rebuild failed: {:?}; \
                         queries scan the table and the next checkpoint tries again",
                        e
                    );
                }
            }
        }
    }

    /// How many entries a current column index on `table.column` has: one per
    /// live row whose value there is not NULL.
    pub(crate) fn count_indexable_values(
        &self,
        table_name: &str,
        column_name: &str,
        col_type: &ColumnType,
    ) -> Result<u64> {
        let schema = self.table_registry.get_table(table_name)?;
        let col_def = schema
            .columns
            .iter()
            .find(|c| c.name == column_name)
            .ok_or_else(|| StorageError::ColumnNotFound(column_name.to_string()))?;
        self.walk_column_index_keys(table_name, col_def.position, col_type, None)
    }

    /// (Re)populate a column index from the table's current data.
    pub fn populate_column_index(
        &self,
        index_arc: &Arc<ColumnValueIndex>,
        table_name: &str,
        column_name: &str,
    ) -> Result<()> {
        ensure_open!(self);
        let col_type = self.indexed_column_type(table_name, column_name)?;
        if index_arc.column_type().is_none() {
            index_arc.set_column_type(col_type.clone());
        }
        self.populate_column_index_counted(index_arc, table_name, column_name, &col_type)?;
        index_arc.mark_rebuilt();
        Ok(())
    }

    /// Fill an index from the table; returns how many entries it took.
    ///
    /// An error means the index did not take every live value. Nothing is
    /// skipped silently: an index missing rows it cannot see is wrong in the
    /// one way no query can detect.
    fn populate_column_index_counted(
        &self,
        index_arc: &Arc<ColumnValueIndex>,
        table_name: &str,
        column_name: &str,
        col_type: &ColumnType,
    ) -> Result<u64> {
        let schema = self.table_registry.get_table(table_name)?;
        let col_def = schema
            .columns
            .iter()
            .find(|c| c.name == column_name)
            .ok_or_else(|| StorageError::ColumnNotFound(column_name.to_string()))?;

        let start_time = std::time::Instant::now();
        let mut raw_entries: Vec<([u8; 64], RowId)> = Vec::new();
        let indexed_count = self.walk_column_index_keys(
            table_name,
            col_def.position,
            col_type,
            Some(&mut raw_entries),
        )?;
        debug_log!(
            "[create_column_index] Read {} values of {}.{} in {:?}",
            indexed_count,
            table_name,
            column_name,
            start_time.elapsed()
        );
        // One bulk_insert_raw call — triggers bulk_load (fastest). bulk_load
        // writes all pages + syncs superblock. No flush needed.
        index_arc.bulk_insert_raw(std::mem::take(&mut raw_entries))?;
        Ok(indexed_count)
    }

    /// Every live row's value in column `col_position` of `table_name`, once,
    /// its newest version — in a segment or still in the write buffer — the
    /// way an index on that column has to see them.
    ///
    /// With `into`, the index key of each non-NULL value is pushed: the same
    /// bytes `ColumnValueIndex` derives, so the fill, later writes and queries
    /// all mean the same thing by a key. Either way the number of non-NULL
    /// values is returned — what a current index has to hold.
    /// A value that cannot be read is an error, never a skipped row.
    fn walk_column_index_keys(
        &self,
        table_name: &str,
        col_position: usize,
        col_type: &ColumnType,
        mut into: Option<&mut Vec<([u8; 64], RowId)>>,
    ) -> Result<u64> {
        // S8: multi-segment ColSegmentStore path — read the target column of
        // each segment directly (O(1) per value), newest version per key.
        if self.has_col_segment_store(table_name) {
            let schema = self.table_registry.get_table(table_name)?;
            let store = self.get_or_create_col_segment_store(table_name, schema.col_types())?;
            // Segments and buffer as of one moment: no flush or merge in between.
            let _flush = store.flush_lock();
            let segs = store.segments_snapshot();
            let mut readers: Vec<Option<ColumnRead>> = (0..segs.len()).map(|_| None).collect();
            let mut seg_failure: Option<StorageError> = None;
            let mut buf_failure: Option<StorageError> = None;
            let mut seg_count = 0u64;
            let mut buf_count = 0u64;
            let mut buffered: Vec<([u8; 64], RowId)> = Vec::new();
            store.for_each_live_row_of_column(
                &segs,
                col_position,
                &mut |s, i| {
                    if seg_failure.is_some() {
                        return;
                    }
                    if readers[s].is_none() {
                        match ColumnRead::open(
                            &segs[s].sst,
                            col_position,
                            col_type,
                            &format!("segment {}", segs[s].id),
                        ) {
                            Ok(read) => readers[s] = Some(read),
                            Err(e) => seg_failure = Some(e),
                        }
                    }
                    let Some(read) = readers[s].as_ref() else {
                        return;
                    };
                    match read.key_at(col_type, i) {
                        Ok(Some(key)) => {
                            seg_count += 1;
                            if let Some(out) = into.as_deref_mut() {
                                // The stored key is table_id << 32 | row_id.
                                out.push((key, segs[s].sst.row_map.key(i) & 0xFFFF_FFFF));
                            }
                        }
                        Ok(None) => {}
                        Err(e) => seg_failure = Some(e),
                    }
                },
                &mut |row_key, value| {
                    if buf_failure.is_some() || matches!(value, Value::Null) {
                        return;
                    }
                    match stored_key_of_value(col_type, value) {
                        Ok(key) => {
                            buf_count += 1;
                            buffered.push((key, row_key & 0xFFFF_FFFF));
                        }
                        Err(e) => buf_failure = Some(e),
                    }
                },
            );
            if let Some(e) = seg_failure.or(buf_failure) {
                return Err(e);
            }
            if let Some(out) = into.as_deref_mut() {
                out.extend(buffered);
            }
            return Ok(seg_count + buf_count);
        }

        // Single legacy columnar SSTable.
        if let Some(builder) = self
            .columnar_sstables
            .get(table_name)
            .map(|r| Arc::clone(r.value()))
        {
            // 🔒 The Arc is cloned out of the map's guard — the read Ref is
            // dropped immediately. (Holding it across the backfill blocked
            // every writer on this shard.)
            let num_rows = builder.num_rows;
            builder.load_full_keys()?;
            let read = ColumnRead::open(&builder, col_position, col_type, "the columnar SSTable")?;
            let mut count = 0u64;
            for i in 0..num_rows {
                if builder.row_map.is_deleted(i) {
                    continue;
                }
                if let Some(key) = read.key_at(col_type, i)? {
                    count += 1;
                    if let Some(out) = into.as_deref_mut() {
                        out.push((key, builder.row_map.key(i) & 0xFFFF_FFFF));
                    }
                }
            }
            return Ok(count);
        }

        // Fallback: scan the LSM tree.
        let schema = self.table_registry.get_table(table_name)?;
        let col_types = schema.col_types();
        let table_id = self.table_registry.get_table_id(table_name).unwrap_or(0) as u64;
        let start_key = table_id << 32;
        let end_key = (table_id + 1) << 32;
        let mut count = 0u64;
        let lsm_iter = self.lsm_engine.scan_range_streaming(start_key, end_key)?;
        for item in lsm_iter {
            let (composite_key, value) = item?;
            if value.deleted {
                continue;
            }
            let row_id = (composite_key & 0xFFFF_FFFF) as RowId;
            let resolved;
            let data: &[u8] = match &value.data {
                crate::storage::lsm::ValueData::Inline(bytes) => bytes.as_slice(),
                crate::storage::lsm::ValueData::Blob(blob_ref) => {
                    resolved = self.lsm_engine.resolve_blob(blob_ref)?;
                    resolved.as_slice()
                }
            };
            // A row stored before ALTER TABLE ADD COLUMN has no such column.
            let col_value = crate::storage::row_format::get_column(data, col_types, col_position)
                .unwrap_or(Value::Null);
            if matches!(col_value, Value::Null) {
                continue;
            }
            let key = stored_key_of_value(col_type, &col_value)?;
            count += 1;
            if let Some(out) = into.as_deref_mut() {
                out.push((key, row_id));
            }
        }
        Ok(count)
    }

    /// Get all column indexes for a table
    pub fn get_table_column_indexes(&self, table_name: &str) -> Vec<String> {
        let prefix = format!("{}.", table_name);

        self.column_indexes
            .iter()
            .filter(|entry| entry.key().starts_with(&prefix))
            .map(|entry| entry.key().strip_prefix(&prefix).unwrap().to_string())
            .collect()
    }

    /// Flush column index to disk. A write that does not come out whole
    /// takes the index out of service: its file would be missing changes.
    pub fn flush_column_index(&self, table_name: &str, column_name: &str) -> Result<()> {
        let index_name = format!("{}.{}", table_name, column_name);
        let index = self
            .column_indexes
            .get(&index_name)
            .map(|r| Arc::clone(r.value()))
            .ok_or_else(|| {
                StorageError::Index(format!("Column index '{}' not found", index_name))
            })?;

        if let Err(e) = index.flush() {
            self.column_index_unusable(&index);
            return Err(e);
        }
        Ok(())
    }

    /// Query by column value (point query)
    pub fn query_by_column(
        &self,
        table_name: &str,
        column_name: &str,
        value: &Value,
    ) -> Result<Vec<RowId>> {
        ensure_open!(self);
        let index_name = format!("{}.{}", table_name, column_name);

        let index_ref = self.column_indexes.get(&index_name).ok_or_else(|| {
            StorageError::Index(format!("Column index '{}' not found", index_name))
        })?;

        index_ref.value().get(value)
    }

    /// Query column value index with range (WHERE col >= start AND col <= end)
    pub fn query_by_column_range(
        &self,
        table_name: &str,
        column_name: &str,
        start: &Value,
        end: &Value,
    ) -> Result<Vec<RowId>> {
        self.query_by_column_between(table_name, column_name, start, true, end, true)
    }

    /// Query column value index: WHERE col < value
    pub fn query_by_column_less_than(
        &self,
        table_name: &str,
        column_name: &str,
        value: &Value,
    ) -> Result<Vec<RowId>> {
        let index_name = format!("{}.{}", table_name, column_name);
        let index_ref = self.column_indexes.get(&index_name).ok_or_else(|| {
            StorageError::Index(format!("Column index '{}' not found", index_name))
        })?;

        index_ref.value().query_less_than(value)
    }

    /// Query column value index: WHERE col > value
    pub fn query_by_column_greater_than(
        &self,
        table_name: &str,
        column_name: &str,
        value: &Value,
    ) -> Result<Vec<RowId>> {
        let index_name = format!("{}.{}", table_name, column_name);
        let index_ref = self.column_indexes.get(&index_name).ok_or_else(|| {
            StorageError::Index(format!("Column index '{}' not found", index_name))
        })?;

        index_ref.value().query_greater_than(value)
    }

    /// Query column value index: WHERE col <= value
    pub fn query_by_column_less_than_or_equal(
        &self,
        table_name: &str,
        column_name: &str,
        value: &Value,
    ) -> Result<Vec<RowId>> {
        let index_name = format!("{}.{}", table_name, column_name);
        let index_ref = self.column_indexes.get(&index_name).ok_or_else(|| {
            StorageError::Index(format!("Column index '{}' not found", index_name))
        })?;

        index_ref.value().query_less_than_or_equal(value)
    }

    /// Query column value index: WHERE col >= value
    pub fn query_by_column_greater_than_or_equal(
        &self,
        table_name: &str,
        column_name: &str,
        value: &Value,
    ) -> Result<Vec<RowId>> {
        let index_name = format!("{}.{}", table_name, column_name);
        let index_ref = self.column_indexes.get(&index_name).ok_or_else(|| {
            StorageError::Index(format!("Column index '{}' not found", index_name))
        })?;

        index_ref.value().query_greater_than_or_equal(value)
    }

    /// Query column value index: dual-bound range query
    pub fn query_by_column_between(
        &self,
        table_name: &str,
        column_name: &str,
        lower_bound: &Value,
        lower_inclusive: bool,
        upper_bound: &Value,
        upper_inclusive: bool,
    ) -> Result<Vec<RowId>> {
        let index_name = format!("{}.{}", table_name, column_name);
        let index_ref = self.column_indexes.get(&index_name).ok_or_else(|| {
            StorageError::Index(format!("Column index '{}' not found", index_name))
        })?;

        index_ref
            .value()
            .query_between(lower_bound, lower_inclusive, upper_bound, upper_inclusive)
    }
}

#[cfg(test)]
mod tests {
    use crate::database::index_metadata::{IndexMetadata, IndexType};
    use crate::types::Value;
    use crate::Database;
    use tempfile::TempDir;

    #[test]
    fn test_create_column_index_and_query() {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT, val INT)")
            .unwrap();

        // Insert data first, then create index
        for i in 0..100i64 {
            db.execute(&format!(
                "INSERT INTO t VALUES ({}, 'tag_{}', {})",
                i,
                i % 5,
                i
            ))
            .unwrap();
        }

        db.execute("CREATE INDEX idx_tag ON t (tag) USING COLUMN")
            .unwrap();
        db.wait_for_indexes_ready();
        db.flush().unwrap();

        // Query should return results (either via index or full scan)
        let result = db.execute("SELECT id FROM t WHERE tag = 'tag_3'").unwrap();
        use crate::sql::QueryResult;
        if let QueryResult::Select { rows, .. } = result.materialize().unwrap() {
            assert_eq!(rows.len(), 20, "should find 20 rows with tag='tag_3'");
        }
    }

    #[test]
    fn test_create_index_then_insert() {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, category TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_cat ON t (category) USING COLUMN")
            .unwrap();
        db.wait_for_indexes_ready();

        // Insert after index exists
        db.execute("INSERT INTO t VALUES (1, 'alpha')").unwrap();
        db.execute("INSERT INTO t VALUES (2, 'beta')").unwrap();
        db.execute("INSERT INTO t VALUES (3, 'alpha')").unwrap();

        // Query should find newly inserted data (synchronous index update)
        let result = db
            .execute("SELECT id FROM t WHERE category = 'alpha' ORDER BY id")
            .unwrap();
        use crate::sql::QueryResult;
        if let QueryResult::Select { rows, .. } = result.materialize().unwrap() {
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0][0], crate::types::Value::Integer(1));
            assert_eq!(rows[1][0], crate::types::Value::Integer(3));
        }
    }

    #[test]
    fn test_drop_index() {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_tag ON t (tag) USING COLUMN")
            .unwrap();
        db.wait_for_indexes_ready();

        db.execute("DROP INDEX idx_tag").unwrap();

        // Query should still work (falls back to full scan)
        let result = db.execute("SELECT * FROM t WHERE tag = 'test'").unwrap();
        assert!(result.materialize().is_ok());
    }

    #[test]
    fn test_wait_for_indexes_ready_completes_quickly() {
        // Regression test: wait_for_indexes_ready must return quickly
        // even if pending_index_batches is stale (e.g., due to a leaked counter
        // from a panicked index builder thread).
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
            .unwrap();

        // With no flushes, pending should be 0 and return immediately
        let start = std::time::Instant::now();
        let ready = db.wait_for_indexes_ready();
        assert!(ready, "should be ready with no pending batches");
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "wait_for_indexes_ready took {:?}",
            start.elapsed()
        );

        // Insert a row — still shouldn't trigger flush with small data
        db.execute("INSERT INTO t VALUES (1, 'hello')").unwrap();

        let start = std::time::Instant::now();
        let ready = db.wait_for_indexes_ready();
        assert!(ready, "should be ready after small insert");
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "wait_for_indexes_ready took {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn test_create_index_and_concurrent_insert() {
        // Regression test: CREATE INDEX + INSERT shouldn't deadlock
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, category TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_cat ON t (category) USING COLUMN")
            .unwrap();

        // Insert multiple rows rapidly (exercises index + mem_buffer)
        for i in 0..20 {
            db.execute(&format!("INSERT INTO t VALUES ({}, 'cat_{}')", i, i % 3))
                .unwrap();
        }

        db.wait_for_indexes_ready();

        let result = db
            .execute("SELECT id FROM t WHERE category = 'cat_0' ORDER BY id")
            .unwrap();
        use crate::sql::QueryResult;
        if let QueryResult::Select { rows, .. } = result.materialize().unwrap() {
            assert_eq!(rows.len(), 7, "should find 7 rows with cat_0");
        }
    }
    fn a_of(db: &Database) -> Result<Vec<crate::types::RowId>, crate::StorageError> {
        db.query_by_column("t", "tag", &Value::Text("a".into()))
    }

    fn fill(db: &Database, range: std::ops::Range<i64>) {
        for i in range {
            db.execute(&format!("INSERT INTO t VALUES ({i}, 'a')"))
                .unwrap();
        }
    }

    /// 一次写入失败了（`insert_row` 在索引报错时做的事, 由 `column_index_write_failed`
    /// 代为模拟）: 索引立刻摘出查询, SQL 照常走扫描; 下一次 checkpoint 按表重建, 之后
    /// 重新回答查询 —— 这期间写进表的行也在里面。
    #[test]
    fn an_index_a_failed_write_left_behind_is_rebuilt_at_the_next_checkpoint() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("t.mote");
        let db = Database::create(&root).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        db.execute("CREATE INDEX t_tag ON t (tag) USING COLUMN")
            .unwrap();
        fill(&db, 0..20);
        assert_eq!(a_of(&db).unwrap().len(), 20);

        db.engine().column_index_write_failed(
            "t",
            "tag",
            &crate::StorageError::Index("injected write failure".into()),
        );
        assert!(a_of(&db).is_err(), "the index is out of service");
        assert!(!db.engine().column_indexes.contains_key("t.tag"));
        assert!(!db.engine().column_indexes.contains_key("t_tag"));
        assert!(db.engine().index_registry.is_stale("t_tag"));

        fill(&db, 20..30);
        let found = db.query("SELECT id FROM t WHERE tag = 'a'").unwrap().len();
        assert_eq!(found, 30, "SQL scans while the index is out of service");

        db.checkpoint().unwrap();
        assert!(
            !db.engine().index_registry.is_stale("t_tag"),
            "rebuilt: no longer stale"
        );
        assert_eq!(a_of(&db).unwrap().len(), 30, "rebuilt with every row");

        fill(&db, 30..40);
        assert_eq!(a_of(&db).unwrap().len(), 40, "and maintained again");
        db.close().unwrap();
        let db = Database::open(&root).unwrap();
        assert_eq!(a_of(&db).unwrap().len(), 40);
        let _ = db.close();
    }

    /// 没等到 checkpoint 就关了: 登记表里的 stale 标记落了盘, 重开时重建。
    #[test]
    fn a_stale_index_is_rebuilt_on_reopen() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("t.mote");
        {
            let db = Database::create(&root).unwrap();
            db.execute("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
                .unwrap();
            db.execute("CREATE INDEX t_tag ON t (tag) USING COLUMN")
                .unwrap();
            fill(&db, 0..20);
            db.checkpoint().unwrap();
            db.engine().column_index_write_failed(
                "t",
                "tag",
                &crate::StorageError::Index("injected write failure".into()),
            );
            fill(&db, 20..25);
        }
        let db = Database::open(&root).unwrap();
        assert!(!db.engine().index_registry.is_stale("t_tag"));
        assert_eq!(
            a_of(&db).unwrap().len(),
            25,
            "rebuilt from the table on open"
        );
        let _ = db.close();
    }

    /// 一个重建不了的索引留在查询之外, 登记项保持 stale, 下一次再试。
    #[test]
    fn an_index_that_cannot_be_rebuilt_stays_out_of_service() {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        db.execute("CREATE INDEX t_tag ON t (tag) USING COLUMN")
            .unwrap();
        fill(&db, 0..5);
        // The table is gone but its index is registered again and marked
        // stale: there is nothing to rebuild from.
        db.execute("DROP TABLE t").unwrap();
        db.engine()
            .index_registry
            .register(IndexMetadata::new(
                "t_tag".into(),
                "t".into(),
                "tag".into(),
                IndexType::Column,
            ))
            .unwrap();
        db.engine().index_registry.mark_stale("t_tag");
        db.engine().rebuild_stale_column_indexes();
        assert!(
            db.engine().index_registry.is_stale("t_tag"),
            "tried again next time"
        );
        assert!(db.engine().column_indexes.get("t_tag").is_none());
        assert!(db.engine().column_indexes.get("t.tag").is_none());
        assert!(db.query("SELECT 1").is_ok(), "the database is fine");
        let _ = db.close();
    }

    /// Rust API 建的自定义名字的列索引: 建好就以 `"{表}.{列}"` 可查、可维护。
    #[test]
    fn a_custom_named_index_is_reachable_and_maintained_right_away() {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        fill(&db, 0..5);
        db.engine()
            .create_column_index_with_name("t", "tag", "my_idx")
            .unwrap();
        assert_eq!(a_of(&db).unwrap().len(), 5);
        fill(&db, 5..8);
        assert_eq!(a_of(&db).unwrap().len(), 8);
        assert!(db.engine().index_registry.get("my_idx").is_some());
        let _ = db.close();
    }
}
