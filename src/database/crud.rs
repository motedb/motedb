//! CRUD Operations Module
//!
//! Provides complete Create, Read, Update, Delete operations for rows
//!
//! # Features
//! - Row-level operations (insert_row, get_row, update_row, delete_row)
//! - Table-aware operations (insert_row_to_table, get_table_row, etc.)
//! - Batch operations (batch_insert_rows, batch_get_rows)
//! - Scan operations (scan_all_rows, scan_table_rows)
//! - Prefetching and caching for sequential access

use super::core::MoteDB;
use crate::storage::row_format;
use crate::txn::wal::WALRecord;
use crate::types::{ColumnType, PartitionId, Row, RowId, Value};
use crate::{Result, StorageError};
use std::collections::HashSet;
use std::sync::Arc;

/// Extract column types from a table schema for RawRow encoding.
/// Deserialize a row, trying RawRow first (with schema) and falling back to bincode.
fn deserialize_row(data: &[u8], col_types: &[ColumnType]) -> crate::Result<Row> {
    row_format::decode(data, col_types)
}

/// 🔴 0.18.8: a primary key an insert reserved while it is in flight.
///
/// The reservation is what stops a concurrent insert of the same key (an
/// atomic check-and-insert in the PK cache). An insert that then fails — a
/// row that does not validate, a table that refuses the row because one of
/// its segments cannot be read from — used to leave it behind: the next
/// insert of that key was told "Duplicate primary key" for as long as the
/// process lived. Dropped while the insert has not succeeded, it takes the
/// reservation back.
///
/// It borrows the caches and the table's name rather than holding the cache:
/// an insert that succeeds pays a key copy and nothing else — a clone of the
/// cache's handle is two atomic operations per row.
struct PkReservation<'a> {
    caches: Option<(
        &'a dashmap::DashMap<String, Arc<crate::database::pk_cache::PkLookupCache>>,
        &'a str,
    )>,
    key: Option<crate::database::pk_cache::PkKey>,
}

impl<'a> PkReservation<'a> {
    fn none() -> Self {
        Self {
            caches: None,
            key: None,
        }
    }

    fn for_key(
        caches: &'a dashmap::DashMap<String, Arc<crate::database::pk_cache::PkLookupCache>>,
        table_name: &'a str,
        key: crate::database::pk_cache::PkKey,
    ) -> Self {
        Self {
            caches: Some((caches, table_name)),
            key: Some(key),
        }
    }

    /// The insert succeeded — the mapping is the row's from here on.
    fn kept(&mut self) {
        self.caches = None;
        self.key = None;
    }
}

impl Drop for PkReservation<'_> {
    fn drop(&mut self) {
        if let (Some((caches, table)), Some(key)) = (self.caches, self.key.as_ref()) {
            if let Some(lookup) = caches.get(table) {
                // Only while it still maps to the placeholder.
                if lookup.get_pk(key) == Some(0) {
                    lookup.remove_pk(key);
                }
            }
        }
    }
}

impl MoteDB {
    // ==================== Table-Aware CRUD Operations ====================

    /// Insert a row to a specific table (table-aware API)
    ///
    /// # Arguments
    /// * `table_name` - Name of the table
    /// * `row` - Row data to insert
    ///
    /// # Example
    /// ```ignore
    /// let row_id = db.insert_row_to_table("users", vec![
    ///     Value::Integer(1),
    ///     Value::Text("Alice".into()),
    /// ])?;
    /// ```ignore
    pub fn insert_row_to_table(&self, table_name: &str, mut row: Row) -> Result<RowId> {
        ensure_open!(self);
        // 1. Get table schema
        let schema = self.table_registry.get_table(table_name)?;
        Self::coerce_row_to_schema(&schema, &mut row);

        // 🔴 0.18.8: an integer primary key the table cannot store by key (see
        // `pk_key`) — said before anything is touched.
        crate::database::pk_key::check_rows(table_name, &schema, std::slice::from_ref(&row))?;
        // 🔴 0.18.8: before the WAL record and the primary-key reservation below.
        self.refuse_writes_to_table(table_name)?;
        let mut reservation = PkReservation::none();

        // 1.5 Check primary key uniqueness for non-AUTO_INCREMENT tables.
        // 🔑 AUTO_INCREMENT tables check too when the caller supplies an
        // explicit PK value — NULL (or omitted) means auto-assign and is
        // exempt. The old gate let `INSERT INTO t (id, …) VALUES (1, …)`
        // duplicate an existing id silently.
        if !schema.is_primary_key_auto_increment()
            || row
                .get(
                    schema
                        .primary_key()
                        .and_then(|n| schema.get_column(n))
                        .map(|c| c.position)
                        .unwrap_or(usize::MAX),
                )
                .map(|v| !matches!(v, Value::Null))
                .unwrap_or(false)
        {
            if let Some(pk_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    if let Some(pk_value) = row.get(pk_col.position) {
                        // NULL primary key is invalid per SQL standard —
                        // except AUTO_INCREMENT, where it means auto-assign.
                        if matches!(pk_value, Value::Null) {
                            if schema.is_primary_key_auto_increment() {
                                // fall through to the auto-assign path below
                            } else {
                                return Err(StorageError::InvalidData(format!(
                                    "NULL primary key is not allowed for table '{}'",
                                    table_name
                                )));
                            }
                        } else {
                            let pk_key = crate::database::pk_cache::PkKey::from_value(pk_value);

                            // Atomic check-and-insert: eliminates TOCTOU race between
                            // the uniqueness check and the actual row insert.
                            // On cache hit (duplicate), insert_if_absent returns Err immediately.
                            // On cache miss, falls through to slow path below.
                            if let Some(lookup) = self.pk_lookup.get(table_name) {
                                match lookup.insert_if_absent(
                                    pk_key.clone(),
                                    0, /* placeholder row_id */
                                ) {
                                    Ok(()) => {
                                        reservation = PkReservation::for_key(
                                            self.pk_lookup.as_ref(),
                                            table_name,
                                            pk_key.clone(),
                                        );
                                        // Reserved — but a cache MISS proves
                                        // nothing: the pk cache is created
                                        // EMPTY at open for ColSegmentStore
                                        // tables and LRU-bounded, so a fresh
                                        // session accepts an existing PK here
                                        // and the append shadows the old row.
                                        // Storage check before committing to
                                        // the reservation (mirrors the txn
                                        // insert path).
                                        let mut duplicate = false;
                                        // 🔴 0.18.8: which primary key the row under this
                                        // key has, when it is not this one (see
                                        // `primary_key_taken_error`).
                                        let mut taken_by: Option<i64> = None;
                                        if let Value::Integer(pk_int) = pk_value {
                                            let rid = crate::database::pk_key::pk_row_id(*pk_int);
                                            if let Some(row) =
                                                self.get_table_row(table_name, rid)?
                                            {
                                                duplicate = true;
                                                taken_by = Self::primary_key_of(&schema, &row);
                                            }
                                        }
                                        if !duplicate {
                                            if let Ok(found) =
                                                self.query_by_column(table_name, pk_name, pk_value)
                                            {
                                                for &rid in &found {
                                                    if self
                                                        .get_table_row(table_name, rid)?
                                                        .is_some()
                                                    {
                                                        duplicate = true;
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                        if duplicate {
                                            lookup.remove_pk(&pk_key);
                                            return Err(Self::primary_key_taken_error(
                                                table_name, pk_value, taken_by,
                                            ));
                                        }
                                    }
                                    Err(_) => {
                                        return Err(StorageError::InvalidData(format!(
                                            "Duplicate primary key {:?} for table '{}'",
                                            pk_value, table_name
                                        )));
                                    }
                                }
                            } else {
                                // No PK cache yet — fall back to slow path
                                match self.query_by_column(table_name, pk_name, pk_value) {
                                    Ok(found) if !found.is_empty() => {
                                        let mut has_live = false;
                                        for &rid in &found {
                                            if self.get_table_row(table_name, rid)?.is_some() {
                                                has_live = true;
                                                break;
                                            }
                                        }
                                        if has_live {
                                            return Err(StorageError::InvalidData(format!(
                                                "Duplicate primary key {:?} for table '{}'",
                                                pk_value, table_name
                                            )));
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
            }
        }

        // 2. 🚀 P3+4: For AUTO_INCREMENT primary key, use per-table counter
        // Ensure row has enough slots for AUTO_INCREMENT PK column before validation
        if schema.is_primary_key_auto_increment() {
            if let Some(pk_col_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_col_name) {
                    while row.len() <= pk_col.position {
                        row.push(Value::Null);
                    }
                }
            }
        }

        // 3. Validate row (before allocating AUTO_INCREMENT to avoid ID waste)
        schema.validate_row(&row).map_err(|e| {
            // 🔑 Roll back the PK reservation made above (insert_if_absent at
            // step 1.5). A validation failure (e.g. type mismatch) must NOT
            // leave a phantom PK entry in the cache — otherwise a later valid
            // INSERT with the same PK fails with "Duplicate primary key" even
            // though no row was ever stored.
            if !schema.is_primary_key_auto_increment() {
                if let Some(pk_name) = schema.primary_key() {
                    if let Some(pk_col) = schema.get_column(pk_name) {
                        if let Some(pk_value) = row.get(pk_col.position) {
                            let pk_key = crate::database::pk_cache::PkKey::from_value(pk_value);
                            if let Some(lookup) = self.pk_lookup.get(table_name) {
                                // Only remove if it still maps to the placeholder
                                // row_id we inserted (0). If a concurrent insert
                                // replaced it with a real row, leave it alone.
                                if lookup.get_pk(&pk_key) == Some(0) {
                                    lookup.remove_pk(&pk_key);
                                }
                            }
                        }
                    }
                }
            }
            StorageError::InvalidData(format!(
                "Row validation failed for table '{}': {}",
                table_name, e
            ))
        })?;

        // 🚨 Critical: coerce whole-number Floats into Integer/Timestamp columns.
        // validate_row ALLOWS Float(3.0) for an Integer column (to support
        // overflow promotion from arithmetic like val + 100 near i64::MAX), but
        // if we store the Float as-is its f64 bit pattern is reinterpreted as
        // i64 on read → silent data corruption (3.0 → 4613937818241073152).
        // Convert valid whole-number Floats back to Integer here. Fractional
        // floats are rejected by validate_row above.
        let col_types = schema.col_types();
        for (i, ct) in col_types.iter().enumerate() {
            if matches!(
                ct,
                crate::types::ColumnType::Integer | crate::types::ColumnType::Timestamp
            ) {
                if let Some(crate::types::Value::Float(f)) = row.get(i) {
                    // Same bounds as the UPDATE path: strict < 2^63 because
                    // `i64::MAX as f64` rounds up to 2^63.
                    if f.is_finite()
                        && f.fract() == 0.0
                        && *f < 9223372036854775808.0
                        && *f > -9223372036854775809.0
                    {
                        row[i] = crate::types::Value::Integer(*f as i64);
                    }
                }
            }
        }

        let row_id = if schema.is_primary_key_auto_increment() {
            // Check if the user provided an explicit PK value.
            let explicit_id = schema
                .primary_key()
                .and_then(|pk| schema.get_column(pk))
                .and_then(|col| row.get(col.position).cloned())
                .and_then(|v| {
                    if let Value::Integer(i) = v {
                        Some(i)
                    } else {
                        None
                    }
                });

            if let Some(explicit) = explicit_id {
                // 🔑 User provided an explicit ID for an AUTO_INCREMENT column.
                // Check PK uniqueness first — explicit IDs can collide with
                // previously auto-assigned IDs (the bug: explicit ID was accepted
                // without checking, allowing duplicate PKs).
                let pk_val = Value::Integer(explicit);
                let pk_key = crate::database::pk_cache::PkKey::from_value(&pk_val);
                // 🔑 Check BOTH the PK cache AND storage: auto-assigned rows
                // are not registered in the pk cache, and query_by_column
                // needs a column index — the cache-only/index-only checks both
                // missed collisions (duplicate PKs accepted). AUTO_INCREMENT
                // ids ARE row ids, so a direct row fetch is O(1) and exact.
                let mut collides = false;
                if let Some(lookup) = self.pk_lookup.get(table_name) {
                    collides = lookup.get_pk(&pk_key).is_some();
                }
                // 🔴 0.18.8: which key the row under this one has, if it is not this one.
                let mut taken_by: Option<i64> = None;
                if !collides {
                    if let Some(other) =
                        self.integer_pk_place_taken_by(table_name, &schema, explicit)?
                    {
                        collides = true;
                        taken_by = Some(other);
                    }
                }
                if collides {
                    return Err(Self::primary_key_taken_error(table_name, &pk_val, taken_by));
                }

                // Use it, but advance the counter past it so the next auto
                // insert doesn't collide.
                let counter = {
                    self.table_auto_increment
                        .entry(table_name.to_string())
                        .or_insert_with(|| {
                            Arc::new(std::sync::atomic::AtomicI64::new(
                                schema.get_auto_increment_start(),
                            ))
                        })
                        .value()
                        .clone()
                };
                // Advance counter to max(current, explicit + 1).
                let _ = counter.fetch_max(explicit + 1, std::sync::atomic::Ordering::Relaxed);
                // 🔴 0.18.8: a negative explicit key is stored under its own place
                // (see `pk_key`) — it used to leave as a row id and was stopped
                // as "row ids exhausted". It is below the counter; nothing to persist.
                if explicit >= 0 {
                    if let Err(e) = self
                        .table_registry
                        .update_auto_increment_counter(table_name, explicit)
                    {
                        warn_log!(
                            "[MoteDB] Auto-increment counter update failed for {}: {}",
                            table_name,
                            e
                        );
                    }
                }
                crate::database::pk_key::pk_row_id(explicit)
            } else {
                // 🚀 Phase 4: Use per-table AUTO_INCREMENT counter (lock-free AtomicI64)
                let counter = {
                    self.table_auto_increment
                        .entry(table_name.to_string())
                        .or_insert_with(|| {
                            Arc::new(std::sync::atomic::AtomicI64::new(
                                schema.get_auto_increment_start(),
                            ))
                        })
                        .value()
                        .clone()
                };

                // 🚀 Phase 5: Overflow protection (B1). 🔴 0.18.8: the limit is the one
                // the table has — an AUTO_INCREMENT id is the row's key, and a table has 2^32
                // keys (see `pk_key`). The guard stood at i64::MAX - 1000: past 4294967295 the
                // id handed out was the key of a row written 2^32 ids before.
                let id = self.next_free_auto_increment_id(table_name, &counter)?;

                // P2: Update persisted counter (lazy — persisted during checkpoint)
                if let Err(e) = self
                    .table_registry
                    .update_auto_increment_counter(table_name, id)
                {
                    warn_log!(
                        "[MoteDB] Auto-increment counter update failed for {}: {}",
                        table_name,
                        e
                    );
                }

                // Fill AUTO_INCREMENT primary key with id
                if let Some(pk_col_name) = schema.primary_key() {
                    if let Some(pk_col) = schema.get_column(pk_col_name) {
                        // Ensure row has enough slots
                        while row.len() <= pk_col.position {
                            row.push(Value::Null);
                        }
                        // Fill in id as primary key value
                        row[pk_col.position] = Value::Integer(id);
                    }
                }

                id as RowId
            } // end else (auto counter path)
        } else {
            // Non-AUTO_INCREMENT: if the PK is an Integer column with a user-
            // provided value, use it as the row_id. This makes composite_key =
            // (table_id << 32) | pk_value, enabling O(log N) RowMap binary
            // search for point queries (WHERE pk = value) without a secondary
            // index. Falls back to global row_id for non-integer or NULL PKs.
            //
            // 🔑 For negative PK values, map to the high u32 range
            // (0x80000000 + |pk_val|) so they never collide with auto-assigned
            // row_ids from next_row_id (which starts at 0). Without this, a
            // negative PK like -90 would get row_id=0, colliding with PK=0's
            // row_id=0, causing data loss during flush dedup.
            if let Some(pk_col_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_col_name) {
                    if matches!(pk_col.col_type, crate::types::ColumnType::Integer) {
                        if let Some(Value::Integer(pk_val)) = row.get(pk_col.position) {
                            if *pk_val >= 0 {
                                *pk_val as RowId
                            } else {
                                // Map negative PK to high u32 range to avoid
                                // collision with next_row_id values (0, 1, 2...).
                                // 0x80000000 + |pk_val| keeps it unique per PK value.
                                0x8000_0000u64 | (*pk_val as u64 & 0x7FFF_FFFF)
                            }
                        } else {
                            self.next_row_id
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                        }
                    } else {
                        self.next_row_id
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    }
                } else {
                    self.next_row_id
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                }
            } else {
                self.next_row_id
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            }
        };

        // 4. Determine partition
        let composite_key = self.make_composite_key(table_name, row_id);
        let partition = (composite_key % self.num_partitions as u64) as PartitionId;

        // 🔴 0.18.8: a row stored under an internal id takes the next of 2^32 — past the
        // last one it took the key of another (see `pk_key`). A key of the table's own is
        // always below that (said above).
        crate::database::pk_key::check_internal_row_id(table_name, row_id)?;

        // 5. Encode row to raw bytes (shared between WAL and LSM — zero-copy recovery)
        let col_types = schema.col_types();
        let row_data = row_format::encode(&row, col_types).or_else(|_| {
            bincode::serialize(&row)
                .map_err(|e| StorageError::Serialization(format!("Row encode failed: {}", e)))
        })?;

        // 6. Increment pending counter BEFORE WAL write (checkpoint uses this as barrier)
        self.increment_pending_updates();

        // 7. Write to WAL for durability
        self.wal
            .log_insert_raw_ref(table_name, partition, row_id, &row_data, 0)?;

        // 7. Write to columnar buffer (primary storage). Skip LSM — columnar is the source of truth.
        let ts = self
            .write_lsn
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // 🔑 PERF: use put_ref (&str) to avoid table_name.to_string() allocation.
        self.row_cache.put_ref(table_name, row_id, row.clone());

        // 🚀 Columnar write buffer (zero-encode path).
        // 🔑 PERF: Skip the legacy columnar_write_bufs for ColSegmentStore tables
        // — the data is written to ColSegmentStore below (the source of truth since
        // v0.3.0), and sync_col_segment_to_sstables copies it into columnar_sstables
        // for legacy read paths. Writing it here too doubled the per-INSERT work
        // (add_values + lock + Vec<Value> clone) for zero benefit — removing it cut
        // single-row INSERT from 9.5µs to ~6µs on the NoSync path.
        // The legacy buffer is still used by pre-v0.3 tables that lack a
        // ColSegmentStore entry (created lazily below).
        if !self.col_segment_stores.contains_key(table_name) {
            use dashmap::mapref::entry::Entry;
            let builder_arc = match self.columnar_write_bufs.entry(table_name.to_string()) {
                Entry::Occupied(o) => o.get().clone(),
                Entry::Vacant(v) => {
                    let indexes_dir = self.path.join("indexes");
                    std::fs::create_dir_all(&indexes_dir).ok();
                    let path = indexes_dir.join(format!("{}_col.sst", table_name));
                    let b = Arc::new(parking_lot::Mutex::new(
                        crate::storage::lsm::columnar::ColumnarSSTableBuilder::new(
                            path,
                            schema.col_types().to_vec(),
                        ),
                    ));
                    v.insert(b.clone());
                    b
                }
            };
            let mut builder = builder_arc.lock();
            // 🔑 PERF: composite_key already packs table_id<<32 | row_id — reuse it.
            let _ = builder.add_values(composite_key, ts, false, &row);
        }

        // S9: also write to ColSegmentStore (so single-row INSERTs survive restart).
        // 🔑 PERF: use append_row_ref (by reference) instead of append_rows
        // (which clones Vec<Value> into a tuple). Saves one heap alloc per INSERT.
        {
            // 🔑 PERF: reuse composite_key (table_id<<32 | row_id), and pass
            // col_types by reference — get_or_create skips the to_vec() when the
            // store already exists (the common case after the first insert).
            let store = self.get_or_create_col_segment_store(table_name, schema.col_types())?;
            store.append_row_ref(composite_key, ts, &row)?;
            // Timestamp index maintenance (query visibility before flush).
            self.index_row_timestamp(&row, row_id);
            // Memory-aware flush: trigger when write buffer exceeds ~8MB of heap.
            // This bounds the write_buf to ~8MB regardless of row width, while
            // keeping segment count reasonable (2M rows → ~40 segments).
            // Segment pages are released after flush (see release_pages below).
            if store.buffered_bytes() >= 8 * 1024 * 1024 {
                store.flush_buffer()?;
                // Release mmap pages from old segments so RSS stays low.
                // Pages re-fault from OS page cache on next read.
                // 🔒 Snapshot Arcs BEFORE looping: DashMap::iter() holds shard
                // read locks while the loop body runs — doing (possibly slow)
                // release work under those locks stalls writers on this map.
                let stores: Vec<Arc<crate::storage::col_segment::ColSegmentStore>> = self
                    .col_segment_stores
                    .iter()
                    .map(|e| Arc::clone(e.value()))
                    .collect();
                for s in stores {
                    s.release_query_memory();
                }
                // Purge freed heap to OS (jemalloc arena purge on all platforms).
                crate::purge_memory_to_os();
            }
        }

        // 7. Update indexes
        {
            let mut index_errors: Vec<String> = Vec::new();

            // Reusable index key buffer (allocated once, reused per column)
            let mut index_key_buf = String::with_capacity(table_name.len() + 1 + 16);

            for col_def in &schema.columns {
                let col_name = &col_def.name;
                let col_value = row.get(col_def.position);

                let Some(col_value) = col_value else {
                    continue;
                };

                // In-memory PK lookup (O(1) resolution, bypasses disk-based B-Tree)
                if let Some(pk_name) = schema.primary_key() {
                    if col_name == pk_name && !schema.is_primary_key_auto_increment() {
                        if let Some(lookup) = self.pk_lookup.get(table_name) {
                            lookup.insert(
                                crate::database::pk_cache::PkKey::from_value(col_value),
                                row_id,
                            );
                        }
                    }
                }

                // 7.1 Column Index — reuse key buffer to avoid per-column allocation
                {
                    index_key_buf.clear();
                    index_key_buf.push_str(table_name);
                    index_key_buf.push('.');
                    index_key_buf.push_str(col_name);
                    // NULL values are valid SQL but not indexable — skipped.
                    // 🔴 0.18.7: 更新失败的列索引摘出查询, 直到按表重建成功 —— 行本身已经
                    // 写进去了（见 `column_index_write_failed`）。
                    let failed = match self.column_indexes.get(&index_key_buf) {
                        Some(index_ref) if !matches!(col_value, Value::Null) => {
                            index_ref.value().insert(col_value, row_id).err()
                        }
                        _ => None,
                    };
                    if let Some(e) = failed {
                        self.column_index_write_failed(table_name, col_name, &e);
                    }
                }

                // 7.2 Vector Index
                if let crate::types::ColumnType::Tensor(_dim) = col_def.col_type {
                    if let Some(index_name) = self.index_registry.find_by_column(
                        table_name,
                        col_name,
                        crate::database::index_metadata::IndexType::Vector,
                    ) {
                        let f32_vec = match col_value {
                            crate::types::Value::Vector(vec) => Some(vec.as_slice().to_vec()),
                            crate::types::Value::Tensor(tensor) => Some(tensor.to_f32()),
                            _ => None,
                        };
                        if let Some(vec) = f32_vec {
                            if let Err(_e) = self.update_vector(row_id, &index_name, &vec) {
                                debug_log!(
                                    "[insert_row] Failed to update vector index '{}': {}",
                                    index_name,
                                    _e
                                );
                                index_errors.push(index_name.clone());
                            }
                        }
                    }
                }

                // 7.3 Text Index
                if matches!(col_def.col_type, crate::types::ColumnType::Text) {
                    if let Some(index_name) = self.index_registry.find_by_column(
                        table_name,
                        col_name,
                        crate::database::index_metadata::IndexType::Text,
                    ) {
                        if let crate::types::Value::Text(text) = col_value {
                            if let Err(_e) = self.insert_text(row_id, &index_name, text) {
                                debug_log!(
                                    "[insert_row] Failed to update text index '{}': {}",
                                    index_name,
                                    _e
                                );
                                index_errors.push(index_name.clone());
                            }
                        }
                    }
                }

                // 7.4 i-Octree Index (3D point cloud)
                if matches!(col_def.col_type, crate::types::ColumnType::Spatial) {
                    if let Some(index_name) = self.index_registry.find_by_column(
                        table_name,
                        col_name,
                        crate::database::index_metadata::IndexType::Octree,
                    ) {
                        if let crate::types::Value::Spatial(geom) = col_value {
                            if let Err(_e) = self.insert_ioctree_point(row_id, &index_name, geom) {
                                debug_log!(
                                    "[insert_row] Failed to update ioctree index '{}': {}",
                                    index_name,
                                    _e
                                );
                                index_errors.push(index_name.clone());
                            }
                        }
                    }
                }
            }

            // Mark only the individual failed indexes as stale
            if !index_errors.is_empty() {
                debug_log!(
                    "[insert_row] {} index updates failed for table '{}', marking stale",
                    index_errors.len(),
                    table_name
                );
                for idx_name in &index_errors {
                    self.index_registry.mark_stale(idx_name);
                }
            }
        } // end index_update_strategy check

        // 9. Increment row count for COUNT(*) fast path
        if let Some(counter) = self.table_row_count.get(table_name) {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }

        reservation.kept();
        Ok(row_id)
    }

    /// Get a row from a specific table (table-aware API)
    ///
    /// # Arguments
    /// * `table_name` - Name of the table
    /// * `row_id` - Internal row ID
    ///
    /// # Example
    /// ```ignore
    /// let row = db.get_table_row("users", row_id)?;
    /// ```ignore
    pub fn get_table_row(&self, table_name: &str, row_id: RowId) -> Result<Option<Row>> {
        ensure_open!(self);
        let schema = self.table_registry.get_table(table_name)?;
        self.get_table_row_with_schema(table_name, row_id, &schema)
    }

    /// Get a row using a pre-fetched schema (avoids redundant RwLock acquisition).
    pub fn get_table_row_with_schema(
        &self,
        table_name: &str,
        row_id: RowId,
        schema: &crate::types::TableSchema,
    ) -> Result<Option<Row>> {
        // Try cache first
        if let Some(row_arc) = self.row_cache.get(table_name, row_id) {
            if let Some((next_row_id, count, stride)) =
                self.row_cache.check_prefetch(table_name, row_id)
            {
                self.trigger_prefetch(table_name, next_row_id, count, stride);
            }
            return Ok(Some((*row_arc).clone()));
        }

        // 🆕 S9: ColSegmentStore cached point lookup — FIRST after row_cache.
        // Uses per-segment column decode cache (get_row_cached), so repeated
        // lookups (e.g. UPDATE of 500 rows) are O(1) per row after the first
        // column decompress. This must precede the columnar_sstables check
        // below, which calls the uncached ColumnarSSTable::get_row (decompresses
        // the whole column on every call — was 8.7ms/row, the UPDATE bottleneck).
        let composite_key = self.make_composite_key(table_name, row_id);
        if let Some(store) = self.col_segment_stores.get(table_name) {
            if let Some(row) = store.get(composite_key) {
                // 🔒 put_if_absent (round-9): a read fill must never overwrite
                // a committer's fresh entry (cache poisoning → stale UPDATE
                // bases that first-committer-wins cannot detect).
                let _ = self
                    .row_cache
                    .put_if_absent(table_name, row_id, row.clone());
                return Ok(Some(row));
            }
            // Not in any segment — key doesn't exist (store is authoritative).
            return Ok(None);
        }

        // Check write buffer for tombstones / updates before consulting SSTable
        if let Some(builder_arc) = self.columnar_write_bufs.get(table_name) {
            let guard = builder_arc.value().lock();
            if let Some(deleted) = guard.check_key(composite_key) {
                if deleted {
                    return Ok(None); // Tombstoned in write buffer
                }
                // Key exists in buffer but cache missed — row_cache should have caught it.
                // Fall through: try SSTable, then LSM.
            }
        }

        // 🚀 Columnar point query: binary search in RowMap, O(log N)
        if let Some(col_sst) = self.columnar_sstables.get(table_name) {
            let key = self.make_composite_key(table_name, row_id);
            if let Some(row) = col_sst.get_row(key, schema.col_types()) {
                let _ = self
                    .row_cache
                    .put_if_absent(table_name, row_id, row.clone());
                return Ok(Some(row));
            }
            return Ok(None);
        }

        // Cache miss - load from LSM
        let composite_key = self.make_composite_key(table_name, row_id);

        if let Some(value) = self.lsm_engine.get(composite_key)? {
            if value.deleted {
                return Ok(None);
            }

            let data: Vec<u8> = match &value.data {
                crate::storage::lsm::ValueData::Inline(bytes) => bytes.to_vec(),
                crate::storage::lsm::ValueData::Blob(blob_ref) => {
                    match self.lsm_engine.resolve_blob(blob_ref) {
                        Ok(data) => data,
                        Err(e) => {
                            return Err(StorageError::Serialization(format!(
                                "Failed to resolve blob for row {}: {}",
                                row_id, e
                            )))
                        }
                    }
                }
            };

            let col_types = schema.col_types();
            let fc = row_format::compute_fixed_count(col_types);
            let row: Row = row_format::decode_fast(&data, col_types, fc).map_err(|e| {
                StorageError::Serialization(format!("Failed to deserialize row {}: {}", row_id, e))
            })?;

            let _ = self
                .row_cache
                .put_if_absent(table_name, row_id, row.clone());

            if let Some((next_row_id, count, stride)) =
                self.row_cache.check_prefetch(table_name, row_id)
            {
                self.trigger_prefetch(table_name, next_row_id, count, stride);
            }

            Ok(Some(row))
        } else {
            Ok(None)
        }
    }

    /// Get a row as Arc<Row> — avoids cloning the row data for cache hits.
    /// Use when the caller doesn't need to modify the row (PK SELECT fast path).
    pub fn get_table_row_arc(
        &self,
        table_name: &str,
        row_id: RowId,
        schema: &crate::types::TableSchema,
    ) -> Result<Option<Arc<Row>>> {
        // Fast path: skip prefetch tracking for single-row lookups
        if let Some(row_arc) = self.row_cache.get_fast(table_name, row_id) {
            if let Some((next_row_id, count, stride)) =
                self.row_cache.check_prefetch(table_name, row_id)
            {
                self.trigger_prefetch(table_name, next_row_id, count, stride);
            }
            return Ok(Some(row_arc));
        }

        // 🆕 S9: Check ColSegmentStore FIRST (before LSM) — ColSegmentStore
        // tables store data in segments, not in LSM. Without this check,
        // FTS/Vector/Column index lookups fail to load matching rows.
        let composite_key = self.make_composite_key(table_name, row_id);
        if let Some(store) = self.col_segment_stores.get(table_name) {
            if let Some(row) = store.get(composite_key) {
                let row_arc = Arc::new(row);
                self.row_cache
                    .put_arc(table_name.to_string(), row_id, Arc::clone(&row_arc));
                return Ok(Some(row_arc));
            }
            // Not in any segment — fall through to LSM (some tables have
            // data split between ColSegmentStore and LSM).
        }

        // Cache miss — load from LSM (no prefetch for single-row PK lookup)
        if let Some(value) = self.lsm_engine.get(composite_key)? {
            if value.deleted {
                return Ok(None);
            }
            let data = match &value.data {
                crate::storage::lsm::ValueData::Inline(bytes) => bytes.as_slice(),
                crate::storage::lsm::ValueData::Blob(_) => {
                    return Err(StorageError::InvalidData(
                        "Blob values not yet supported".into(),
                    ));
                }
            };
            let col_types = schema.col_types();
            let fc = row_format::compute_fixed_count(col_types);
            let row: Row = row_format::decode_fast(data, col_types, fc).map_err(|e| {
                StorageError::Serialization(format!("Failed to deserialize row {}: {}", row_id, e))
            })?;
            let row_arc = Arc::new(row);
            self.row_cache
                .put_arc(table_name.to_string(), row_id, Arc::clone(&row_arc));
            Ok(Some(row_arc))
        } else {
            Ok(None)
        }
    }

    /// Read a row with MVCC snapshot isolation. For transactional reads, the version
    /// store's `get_visible_version` is consulted to filter out rows that are not yet
    /// committed under the given snapshot. Rows that were inserted via the auto-commit
    /// path (not through a transaction) have no version-store entry and are always visible.
    pub fn get_table_row_arc_with_mvcc(
        &self,
        table_name: &str,
        row_id: RowId,
        schema: &crate::types::TableSchema,
        snapshot: &crate::txn::Snapshot,
        isolation: crate::txn::IsolationLevel,
    ) -> Result<Option<Arc<Row>>> {
        // Check version store first — if this row_id has transactional data,
        // version store visibility rules take precedence over LSM.
        let row_key = (table_name.to_string(), row_id);
        if let Some(visible) =
            self.version_store
                .get_visible_version(row_key.clone(), snapshot, isolation)?
        {
            return Ok(Some(Arc::new(visible)));
        }

        // Check if version store has any entry (even if not visible). If so, the row
        // exists transactionally but is hidden by MVCC — don't fall through to LSM.
        if self.version_store.versions.get(&row_key).is_some() {
            return Ok(None); // Row exists but is not visible under this snapshot
        }

        // No version store entry — fall through to LSM (auto-commit path)
        self.get_table_row_arc(table_name, row_id, schema)
    }

    /// Update a row in a specific table (table-aware API)
    ///
    /// # Arguments
    /// * `table_name` - Name of the table
    /// * `row_id` - Internal row ID
    /// * `old_row` - Old row data (to avoid re-loading)
    /// * `new_row` - New row data
    ///
    /// # Example
    /// ```ignore
    /// db.update_row_in_table("users", row_id, old_row, vec![Value::Integer(1), Value::Text("Bob".into())])?;
    /// ```ignore
    pub fn update_row_in_table(
        &self,
        table_name: &str,
        row_id: RowId,
        old_row: Row,
        new_row: Row,
    ) -> Result<()> {
        ensure_open!(self);
        let schema = self.table_registry.get_table(table_name)?;
        self.update_row_with_schema_ref(table_name, row_id, &old_row, new_row, &schema)
    }

    /// Update a row with pre-resolved schema (avoids redundant lookup).
    /// Takes ownership of old_row for backwards compatibility.
    pub fn update_row_in_table_with_schema(
        &self,
        table_name: &str,
        row_id: RowId,
        old_row: Row,
        new_row: Row,
        schema: &crate::types::TableSchema,
    ) -> Result<()> {
        self.update_row_with_schema_ref(table_name, row_id, &old_row, new_row, schema)
    }

    /// Current WW registry stamp for a row (read-time anchor for
    /// first-committer-wins on UPDATE reads).
    pub fn row_commit_stamp_of(&self, table_name: &str, row_id: RowId) -> u64 {
        self.row_commit_ts
            .get(&(table_name.to_string(), row_id))
            .map(|g| *g)
            .unwrap_or(0)
    }

    /// 🔒 WW registry stamp for autocommit row writes — a concurrent
    /// explicit txn COMMITting the same row afterwards must see this stamp
    /// and conflict (autocommit itself serializes under write_lock).
    pub(crate) fn stamp_row_commit_autocommit(&self, table_name: &str, row_ids: &[RowId]) {
        // 🔒 Only for REAL autocommit writes: in-txn statements route through
        // here too (e.g. upsert DO UPDATE inside a transaction) — stamping
        // then made the txn's own COMMIT self-conflict on its write_set rows
        // (upsert-hits-same-txn-insert regression, round-7).
        if crate::sql::executor::QueryExecutor::is_in_transaction_tls() {
            return;
        }
        let stamp = self.txn_coordinator.allocate_stamp();
        for &r in row_ids {
            *self
                .row_commit_ts
                .entry((table_name.to_string(), r))
                .or_insert(0) = stamp;
        }
    }

    /// Core UPDATE implementation — borrows old_row (avoids caller clone).
    pub fn update_row_with_schema_ref(
        &self,
        table_name: &str,
        row_id: RowId,
        old_row: &Row,
        new_row: Row,
        schema: &crate::types::TableSchema,
    ) -> Result<()> {
        self.update_row_with_schema_impl(table_name, row_id, old_row, new_row, schema, false)?;
        self.stamp_row_commit_autocommit(table_name, &[row_id]);
        Ok(())
    }

    /// 🔑 批量 UPDATE: 逐行落缓冲/墓碑/缓存, WAL 全部 deferred 入队,
    /// 语句级一次 wal_group_barrier —— 此前逐行各等一次组提交 fsync
    /// (~3.2ms/行; UPDATE 10% 行 @100K 曾 40s)。
    pub fn update_rows_batch_with_schema(
        &self,
        table_name: &str,
        updates: Vec<(RowId, Row, Row)>,
        schema: &crate::types::TableSchema,
    ) -> Result<u64> {
        let mut n = 0u64;
        // 🔑 D1: one page-cache flush at batch end instead of one write()
        // syscall per record (Periodic durability).
        self.wal.begin_deferred_batch();
        let result = (|| -> Result<()> {
            for (row_id, old_row, new_row) in updates {
                self.update_row_with_schema_impl(
                    table_name, row_id, &old_row, new_row, schema, true,
                )?;
                n += 1;
            }
            Ok(())
        })();
        self.wal.end_deferred_batch();
        result?;
        self.wal.wal_group_barrier();
        Ok(n)
    }

    /// 🔁 Per-column secondary index maintenance for a row UPDATE
    /// (column/vector/text/spatial indexes + pk_cache relocation). Shared by
    /// the autocommit in-place update path and the transactional COMMIT
    /// apply of buffered pending updates. `eff_rid` is the row's effective
    /// row_id after any PK relocation.

    /// 🔁 Schema coercion for a row about to be written: Float→Integer/
    /// Timestamp whole-number promotion (with precise i64 range check) and
    /// Integer→Float promotion for FLOAT columns. Shared by the in-place
    /// update path and the M1 buffered pending-update paths (the buffered
    /// path skips validate_row, and an uncoerced Integer(42) landing in a
    /// FLOAT column stored the i64 bit pattern → read back as 0.0; E2E
    /// "RELEASE keeps changes" caught it).
    pub(crate) fn coerce_row_to_schema(schema: &crate::types::TableSchema, row: &mut Row) {
        // 🔴 Pad a short row up to the schema width FIRST. After
        // `ALTER TABLE ADD COLUMN`, the stored old row still has the old
        // width, so an UPDATE built a same-width new_row and validation
        // failed with "Column count mismatch: expected N, got N-1" (B-02);
        // the transactional SET path buffered it narrow and the builder
        // panicked at close (B-16). Missing trailing columns take the
        // column's DEFAULT, matching what the ALTER backfill wrote into old
        // segments (plain NULL when there is none).
        if row.len() < schema.columns.len() {
            for col in &schema.columns[row.len()..] {
                row.push(col.default_value.clone().unwrap_or(Value::Null));
            }
        }
        for (i, ct) in schema.col_types().iter().enumerate() {
            if matches!(
                ct,
                crate::types::ColumnType::Integer | crate::types::ColumnType::Timestamp
            ) {
                if let Some(crate::types::Value::Float(f)) = row.get(i) {
                    // 🔑 Check f64 fits in i64 precisely. `i64::MAX as f64` rounds
                    // UP to 2^63 (the next representable f64), so a direct `<=`
                    // comparison lets 2^63 through (which overflows `as i64`).
                    if f.is_finite()
                        && f.fract() == 0.0
                        && *f < 9223372036854775808.0
                        && *f > -9223372036854775809.0
                    {
                        row[i] = crate::types::Value::Integer(*f as i64);
                    }
                }
                // 🔴 0.18.8: a TIMESTAMP value in an INT column is its
                // microseconds — the number a timestamp compares equal to.
                // Validation accepts the pair for compatibility, and the
                // integer encoder, which has no arm for a timestamp, wrote 0:
                // `INSERT INTO n SELECT id, ts FROM events` turned every
                // timestamp into 0.
                if *ct == crate::types::ColumnType::Integer {
                    if let Some(crate::types::Value::Timestamp(ts)) = row.get(i) {
                        let micros = ts.as_micros();
                        row[i] = crate::types::Value::Integer(micros);
                    }
                }
            }
            if matches!(ct, crate::types::ColumnType::Float) {
                match row.get(i) {
                    Some(crate::types::Value::Integer(v)) => {
                        row[i] = crate::types::Value::Float(*v as f64);
                    }
                    // 🔖 FLOAT columns accept quoted numeric spellings — Rust
                    // f64 parsing covers '3.5' and the IEEE specials
                    // ('NaN' / 'inf' / 'Infinity'), which otherwise have NO
                    // literal form at all (round-14: even a bare NaN keyword
                    // parses as a column). DATE/VECTOR/TIMESTAMP already
                    // accept their string spellings; this closes the gap.
                    // Unparseable text stays Text and fails validation with
                    // the existing clear error (same pattern as Date).
                    Some(crate::types::Value::Text(s)) => {
                        if let Ok(f) = s.as_str().trim().parse::<f64>() {
                            row[i] = crate::types::Value::Float(f);
                        }
                    }
                    _ => {}
                }
            }
            // 🔖 DATE columns accept string literals 'YYYY-MM-DD' (and
            // datetime strings — truncated to the date part) and TIMESTAMP
            // values (truncated to the UTC day).
            if matches!(ct, crate::types::ColumnType::Date) {
                match row.get(i) {
                    Some(crate::types::Value::Text(t)) => {
                        if let Some(d) = crate::types::Date::parse(t.as_str()) {
                            row[i] = crate::types::Value::Date(d);
                        }
                    }
                    Some(crate::types::Value::Timestamp(ts)) => {
                        let days = ts.as_micros().div_euclid(86_400_000_000) as i32;
                        row[i] = crate::types::Value::Date(crate::types::Date::from_days(days));
                    }
                    _ => {}
                }
            }
            // 🔖 TIMESTAMP columns accept integer microseconds, ISO strings
            // and DATE values (midnight UTC). The column-list INSERT path
            // already did this in row_converter; UPDATE … SET ts = 3000000
            // (and raw-API inserts) reached storage as Integer/Text, which
            // the Timestamp encoder writes as 0 — the row silently read back
            // as the epoch.
            if matches!(ct, crate::types::ColumnType::Timestamp) {
                match row.get(i) {
                    Some(crate::types::Value::Integer(us)) => {
                        row[i] = crate::types::Value::Timestamp(
                            crate::types::Timestamp::from_micros(*us),
                        );
                    }
                    Some(crate::types::Value::Text(s)) => {
                        if let Some(ts) = crate::types::Timestamp::parse_iso(s.as_str()) {
                            row[i] = crate::types::Value::Timestamp(ts);
                        }
                    }
                    Some(crate::types::Value::Date(d)) => {
                        row[i] = crate::types::Value::Timestamp(
                            crate::types::Timestamp::from_micros(d.days() as i64 * 86_400_000_000),
                        );
                    }
                    _ => {}
                }
            }
            // 🔖 VECTOR columns accept quoted literals '[0.1, 0.2, …]' — the
            // SQL lexer has no bracketed-literal token, so the quoted form
            // arrives as TEXT. KNN predicates already parse this spelling
            // (executor fast path); INSERT/UPDATE must too or the same query
            // style that sorts correctly fails to write. Dimension must
            // match the declared one (a mismatch stays Text and fails
            // validation with a clear error).
            if let crate::types::ColumnType::Tensor(dim) = ct {
                if let Some(crate::types::Value::Text(s)) = row.get(i) {
                    if s.starts_with('[') && s.ends_with(']') {
                        let parsed: Option<Vec<f32>> = s[1..s.len() - 1]
                            .split(',')
                            .map(|p| p.trim().parse::<f32>().ok())
                            .collect();
                        if let Some(v) = parsed.filter(|v| v.len() == *dim) {
                            row[i] = crate::types::Value::Vector(crate::types::ArcVec::new(v));
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn update_indexes_for_row(
        &self,
        table_name: &str,
        schema: &crate::types::TableSchema,
        row_id: RowId,
        eff_rid: RowId,
        old_row: &Row,
        new_row: &Row,
    ) {
        let rid_changed = eff_rid != row_id;
        let mut index_errors = Vec::new();

        // Reusable index key buffer
        let mut index_key_buf = String::with_capacity(table_name.len() + 1 + 16);

        for col_def in &schema.columns {
            let col_name = &col_def.name;
            let old_value = old_row.get(col_def.position);
            let new_value = new_row.get(col_def.position);

            // Skip unchanged columns (unless the row moved — index entries
            // must be re-keyed to the new row_id)
            if old_value == new_value && !rid_changed {
                continue;
            }

            // 6.1 Column Index — reuse key buffer
            {
                index_key_buf.clear();
                index_key_buf.push_str(table_name);
                index_key_buf.push('.');
                index_key_buf.push_str(col_name);
            }
            let mut column_index_error: Option<crate::StorageError> = None;
            if let Some(index_ref) = self.column_indexes.get(&index_key_buf) {
                let index = index_ref.value();
                let old_is_null = old_value.is_none() || matches!(old_value, Some(Value::Null));
                let new_is_null = new_value.is_none() || matches!(new_value, Some(Value::Null));

                if rid_changed {
                    // Row moved: unconditionally re-key (value may be identical)
                    if !old_is_null {
                        if let Some(old_val) = old_value {
                            if let Err(_e) = index.delete(old_val, row_id) {
                                column_index_error = Some(_e);
                            }
                        }
                    }
                    if !new_is_null {
                        if let Some(new_val) = new_value {
                            if let Err(_e) = index.insert(new_val, eff_rid) {
                                column_index_error = Some(_e);
                            }
                        }
                    }
                } else if !old_is_null && !new_is_null {
                    if let (Some(old_val), Some(new_val)) = (old_value, new_value) {
                        if let Err(_e) = index.update(old_val, new_val, row_id) {
                            column_index_error = Some(_e);
                        }
                    }
                } else if !old_is_null && new_is_null {
                    if let Some(old_val) = old_value {
                        if let Err(_e) = index.delete(old_val, row_id) {
                            column_index_error = Some(_e);
                        }
                    }
                } else if old_is_null && !new_is_null {
                    if let Some(new_val) = new_value {
                        if let Err(_e) = index.insert(new_val, eff_rid) {
                            column_index_error = Some(_e);
                        }
                    }
                }
                // NULL -> NULL: no index change needed
            }
            // 🔴 0.18.7: 列索引的一次更新失败之后, 它与表就不一致了 —— 行本身已经写进去。
            // 把它摘出查询, 直到按表重建成功（见 `column_index_write_failed`）。此前只记一条
            // debug 日志、往登记项上标一个没有人读的 stale 标志: 之后走这个索引的查询照常
            // 返回少行的结果。
            if let Some(e) = column_index_error {
                self.column_index_write_failed(table_name, col_name, &e);
            }

            // 6.2 Vector Index
            if let crate::types::ColumnType::Tensor(_dim) = col_def.col_type {
                if let Some(index_name) = self.index_registry.find_by_column(
                    table_name,
                    col_name,
                    crate::database::index_metadata::IndexType::Vector,
                ) {
                    let mut failed = false;
                    if let Err(_e) = self.delete_vector(row_id, &index_name) {
                        debug_log!(
                            "[update_row] Failed to delete old vector '{}': {}",
                            index_name,
                            _e
                        );
                        failed = true;
                    }

                    if let Some(new_vec) = new_value.and_then(|v| match v {
                        crate::types::Value::Vector(vec) => Some(vec.as_slice().to_vec()),
                        crate::types::Value::Tensor(tensor) => Some(tensor.to_f32()),
                        _ => None,
                    }) {
                        if let Err(_e) = self.update_vector(eff_rid, &index_name, &new_vec) {
                            debug_log!(
                                "[update_row] Failed to update vector index '{}': {}",
                                index_name,
                                _e
                            );
                            failed = true;
                        }
                    }
                    if failed {
                        index_errors.push(index_name.clone());
                    }
                }
            }

            // 6.3 Text Index
            if matches!(col_def.col_type, crate::types::ColumnType::Text) {
                if let Some(index_name) = self.index_registry.find_by_column(
                    table_name,
                    col_name,
                    crate::database::index_metadata::IndexType::Text,
                ) {
                    if let (
                        Some(crate::types::Value::Text(old_text)),
                        Some(crate::types::Value::Text(new_text)),
                    ) = (old_value, new_value)
                    {
                        if rid_changed {
                            // 行搬移：旧文档按 row_id 摘除，新文档挂 eff_rid
                            if let Err(_e) = self.delete_text(row_id, &index_name, old_text) {
                                debug_log!(
                                    "[update_row] Failed to delete text index '{}': {}",
                                    index_name,
                                    _e
                                );
                                index_errors.push(index_name.clone());
                            }
                            if let Err(_e) = self.insert_text(eff_rid, &index_name, new_text) {
                                debug_log!(
                                    "[update_row] Failed to insert text index '{}': {}",
                                    index_name,
                                    _e
                                );
                                index_errors.push(index_name.clone());
                            }
                        } else if let Err(_e) =
                            self.update_text(row_id, &index_name, old_text, new_text)
                        {
                            debug_log!(
                                "[update_row] Failed to update text index '{}': {}",
                                index_name,
                                _e
                            );
                            index_errors.push(index_name.clone());
                        }
                    }
                }
            }

            // 6.4 i-Octree Index (3D point cloud)
            if matches!(col_def.col_type, crate::types::ColumnType::Spatial) {
                if let Some(octree_name) = self.index_registry.find_by_column(
                    table_name,
                    col_name,
                    crate::database::index_metadata::IndexType::Octree,
                ) {
                    let mut failed = false;
                    if let Err(_e) = self.delete_ioctree_point(row_id, &octree_name) {
                        debug_log!(
                            "[update_row] Failed to delete old ioctree point '{}': {}",
                            octree_name,
                            _e
                        );
                        failed = true;
                    }
                    if let Some(crate::types::Value::Spatial(new_geom)) = new_value {
                        if let Err(_e) = self.insert_ioctree_point(eff_rid, &octree_name, new_geom)
                        {
                            debug_log!(
                                "[update_row] Failed to update ioctree index '{}': {}",
                                octree_name,
                                _e
                            );
                            failed = true;
                        }
                    }
                    if failed {
                        index_errors.push(octree_name.clone());
                    }
                }
            }
        }

        // 7. Update PK lookup cache if primary key value changed
        if let Some(pk_name) = schema.primary_key() {
            if !schema.is_primary_key_auto_increment() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    let old_pk = old_row.get(pk_col.position);
                    let new_pk = new_row.get(pk_col.position);
                    if old_pk != new_pk {
                        if let Some(pk_lookup) = self.pk_lookup.get(table_name) {
                            if let Some(old_val) = old_pk {
                                let old_key = crate::database::pk_cache::PkKey::from_value(old_val);
                                pk_lookup.remove_pk(&old_key);
                            }
                            if let Some(new_val) = new_pk {
                                let new_key = crate::database::pk_cache::PkKey::from_value(new_val);
                                pk_lookup.insert(new_key, eff_rid);
                            }
                        }
                    }
                }
            }
        }

        // If any index update failed, mark ALL indexes for this table stale
        if !index_errors.is_empty() {
            debug_log!(
                "[update_row] {} index updates failed for table '{}', marking all stale",
                index_errors.len(),
                table_name
            );
            for meta in self.index_registry.list_table_indexes(table_name) {
                // 列索引只在自己的一次更新失败时才 stale（见上）。
                if meta.index_type != crate::database::index_metadata::IndexType::Column {
                    self.index_registry.mark_stale(&meta.name);
                }
            }
        }

        // Global timestamp index: a changed ts (or a moved row) must move
        // its entry too, or the range API keeps returning the old row_id.
        self.unindex_row_timestamp(old_row, row_id);
        self.index_row_timestamp(new_row, eff_rid);
    }

    /// 🔁 Secondary index removal for a DELETEd row (column/vector/text/
    /// spatial). Shared by the autocommit delete path and the transactional
    /// COMMIT apply of buffered pending deletes.
    ///
    /// `column_indexes` is false when the caller deletes many rows at once:
    /// their column index entries are dropped together afterwards
    /// (`column_index_removal`, `remove_from_column_indexes`).
    pub(crate) fn remove_row_from_indexes(
        &self,
        table_name: &str,
        schema: &crate::types::TableSchema,
        row_id: RowId,
        old_row: &Row,
        column_indexes: bool,
    ) {
        // DashMap direct lookup for indexed columns
        let prefix_len = table_name.len() + 1;

        for col_def in &schema.columns {
            let col_name = &col_def.name;
            let col_value = old_row.get(col_def.position);

            let Some(col_value) = col_value else {
                continue;
            };

            // Column Index — single DashMap lookup
            if column_indexes {
                let mut col_index_key = String::with_capacity(prefix_len + col_name.len());
                col_index_key.push_str(table_name);
                col_index_key.push('.');
                col_index_key.push_str(col_name);
                let failed = match self.column_indexes.get(&col_index_key) {
                    Some(index_ref) => index_ref.value().delete(col_value, row_id).err(),
                    None => None,
                };
                if let Some(e) = failed {
                    self.column_index_write_failed(table_name, col_name, &e);
                }
            }

            // Vector Index
            if let crate::types::ColumnType::Tensor(_dim) = col_def.col_type {
                if let Some(index_name) = self.index_registry.find_by_column(
                    table_name,
                    col_name,
                    crate::database::index_metadata::IndexType::Vector,
                ) {
                    if let Err(_e) = self.delete_vector(row_id, &index_name) {
                        debug_log!(
                            "[delete_row] Failed to delete from vector index '{}': {}",
                            index_name,
                            _e
                        );
                        self.index_registry.mark_stale(&index_name);
                    }
                }
            }

            // Text Index
            if matches!(col_def.col_type, crate::types::ColumnType::Text) {
                if let Some(index_name) = self.index_registry.find_by_column(
                    table_name,
                    col_name,
                    crate::database::index_metadata::IndexType::Text,
                ) {
                    if let crate::types::Value::Text(text) = col_value {
                        if let Err(_e) = self.delete_text(row_id, &index_name, text) {
                            debug_log!(
                                "[delete_row] Failed to delete from text index '{}': {}",
                                index_name,
                                _e
                            );
                            self.index_registry.mark_stale(&index_name);
                        }
                    }
                }
            }

            // i-Octree Index (3D point cloud)
            if matches!(col_def.col_type, crate::types::ColumnType::Spatial) {
                if let Some(octree_name) = self.index_registry.find_by_column(
                    table_name,
                    col_name,
                    crate::database::index_metadata::IndexType::Octree,
                ) {
                    if let Err(_e) = self.delete_ioctree_point(row_id, &octree_name) {
                        debug_log!(
                            "[delete_row] Failed to delete from ioctree index '{}': {}",
                            octree_name,
                            _e
                        );
                        self.index_registry.mark_stale(&octree_name);
                    }
                }
            }
        }

        // Global timestamp index — nothing removed the deleted row's entry
        // before, so query_timestamp_range kept returning its row_id.
        self.unindex_row_timestamp(old_row, row_id);
    }
    fn update_row_with_schema_impl(
        &self,
        table_name: &str,
        row_id: RowId,
        old_row: &Row,
        mut new_row: Row,
        schema: &crate::types::TableSchema,
        defer_wal: bool,
    ) -> Result<()> {
        ensure_open!(self);
        // 🔴 0.18.8: before the WAL record below. A batch asks once per row —
        // the first row's answer is the table's, and a refusal ends the batch
        // before it has written anything.
        self.refuse_writes_to_table(table_name)?;
        // 🔑 Coerce Float→Integer for whole-number overflow promotion.
        // Arithmetic like val + 100 when val is near i64::MAX promotes to Float;
        // if the Float is a whole number, cast it back to Integer so it stores
        // correctly (otherwise the f64 bit pattern is stored as i64 = garbage).
        // 🔑 BUT only if the value fits in i64 range — `as i64` saturates,
        // silently truncating values > i64::MAX back to i64::MAX. Values
        // outside i64 range are kept as Float (the column is Integer, so this
        // will fail validation below with a clear error).
        Self::coerce_row_to_schema(schema, &mut new_row);
        // 🔴 0.18.8: the new row's integer primary key must be one the table can
        // store by key, and it must have one (see `pk_key`) — before the WAL
        // record. Until now `UPDATE … SET id = NULL` left the row where it was,
        // without a key, under a number a key spells.
        crate::database::pk_key::check_updated_rows(
            table_name,
            schema,
            std::slice::from_ref(&new_row),
        )?;
        // 🔑 Validate the new row against schema (same as INSERT/batch INSERT).
        // Without this, UPDATE t SET int_col = 3.5 bypasses type checking
        // and stores a Float bit pattern as Integer → garbage on read.
        schema.validate_row(&new_row).map_err(|e| {
            StorageError::InvalidData(format!("UPDATE row validation failed: {}", e))
        })?;

        // 🔴 0.18.8: where the row is stored afterwards — the key of its new
        // integer primary key when that changed (AUTO_INCREMENT tables
        // included: until now an UPDATE of their id left the row under the old
        // key, with the new id inside — a row no lookup by that id could find).
        let relocated_to: Option<RowId> = schema
            .primary_key()
            .and_then(|n| schema.get_column(n))
            .and_then(
                |c| match (old_row.get(c.position), new_row.get(c.position)) {
                    (Some(Value::Integer(o)), Some(Value::Integer(n))) if o != n => {
                        Some(crate::database::pk_key::pk_row_id(*n))
                    }
                    _ => None,
                },
            );

        // 1. Check PK uniqueness if primary key is being changed
        {
            if let Some(pk_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    let old_pk = old_row.get(pk_col.position);
                    let new_pk = new_row.get(pk_col.position);
                    if old_pk != new_pk {
                        if let Some(new_val) = new_pk {
                            if !matches!(new_val, Value::Null) {
                                let pk_key = crate::database::pk_cache::PkKey::from_value(new_val);
                                // Check PK cache for existing entry with different row_id
                                let mut cache_hit = false;
                                if let Some(lookup) = self.pk_lookup.get(table_name) {
                                    if let Some(existing_rid) = lookup.get_pk(&pk_key) {
                                        if existing_rid != row_id {
                                            return Err(StorageError::InvalidData(format!(
                                                "Duplicate primary key {:?} for table '{}'",
                                                new_val, table_name
                                            )));
                                        }
                                        cache_hit = true;
                                    }
                                }
                                // 🔴 Storage fallback on cache miss: the pk cache
                                // is created EMPTY at open for ColSegmentStore
                                // tables (warm_pk_cache only covers legacy LSM
                                // ones) and is LRU-bounded — a miss proves
                                // nothing. UPDATE t SET id = <existing> used to
                                // sail through and the relocation path appended
                                // the new version at the existing row's key,
                                // newest-wins shadowing it into oblivion.
                                // Integer PK's row_id equals the PK value (same
                                // encoding as the txn insert path).
                                if !cache_hit {
                                    if let Value::Integer(pk_int) = new_val {
                                        let rid = crate::database::pk_key::pk_row_id(*pk_int);
                                        // 🔴 0.18.8: says which key the row under this
                                        // one has, when it is not this one.
                                        let taken_by = if rid != row_id {
                                            self.integer_pk_place_taken_by(
                                                table_name, schema, *pk_int,
                                            )?
                                        } else {
                                            None
                                        };
                                        if let Some(other) = taken_by {
                                            return Err(Self::primary_key_taken_error(
                                                table_name,
                                                new_val,
                                                Some(other),
                                            ));
                                        }
                                    }
                                    // Non-Integer PKs: no row_id==pk shortcut —
                                    // mirror the txn path's query_by_column
                                    // fallback (best-effort; errors when the
                                    // table has no column index are swallowed).
                                    if let Ok(found) =
                                        self.query_by_column(table_name, pk_name, new_val)
                                    {
                                        for rid in found {
                                            if rid != row_id
                                                && self.get_table_row(table_name, rid)?.is_some()
                                            {
                                                return Err(StorageError::InvalidData(format!(
                                                    "Duplicate primary key {:?} for table '{}'",
                                                    new_val, table_name
                                                )));
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // 🔴 0.18.8: an AUTO_INCREMENT table hands its ids out from a counter. A
        // row moved to a higher key takes the counter past it — until now the
        // counter stayed behind, and the day it reached that key the new row
        // wrote over the moved one.
        if let Some(place) = relocated_to {
            if schema.is_primary_key_auto_increment() {
                self.advance_auto_increment_past(table_name, schema, place as i64);
            }
        }

        // 2. Construct composite key
        let composite_key = self.make_composite_key(table_name, row_id);

        // 3. Determine partition
        let partition = (composite_key % self.num_partitions as u64) as PartitionId;

        // 4. Encode rows to raw bytes
        let col_types = schema.col_types();
        let raw_old = row_format::encode(old_row, col_types).or_else(|_| {
            bincode::serialize(&old_row)
                .map_err(|e| StorageError::Serialization(format!("Row encode failed: {}", e)))
        })?;
        let raw_new = row_format::encode(&new_row, col_types).or_else(|_| {
            bincode::serialize(&new_row)
                .map_err(|e| StorageError::Serialization(format!("Row encode failed: {}", e)))
        })?;

        // 5. Increment pending counter BEFORE WAL write (checkpoint barrier)
        self.increment_pending_updates();

        // 6. Write to WAL first (durability) — raw bytes
        if defer_wal {
            self.wal.log_update_raw_ref_deferred(
                table_name, partition, row_id, &raw_old, &raw_new, 0,
            )?;
        } else {
            self.wal
                .log_update_raw_ref(table_name, partition, row_id, &raw_old, &raw_new, 0)?;
        }

        // 6. Write to columnar buffer (primary storage) + WAL (durability)
        let timestamp = self
            .write_lsn
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // 🔑 PK changed: the row physically moves to the NEW pk-derived
        // composite key (the store block below tombstones the old key and
        // appends at the new one). The cache must follow — putting the new
        // row under the OLD row_id leaves a ghost entry that get_table_row
        // (old) keeps returning even though the row is gone there, making
        // one row visible under two ids (and point-read dup checks misfire).
        let cache_relocate_rid = relocated_to;
        match cache_relocate_rid {
            Some(new_rid) => {
                self.row_cache.invalidate(table_name, row_id);
                self.row_cache
                    .put(table_name.to_string(), new_rid, new_row.clone());
            }
            None => {
                self.row_cache
                    .put(table_name.to_string(), row_id, new_row.clone());
            }
        }

        // Add new row to columnar buffer (create if first write to this table)
        {
            // S9: append the updated row to ColSegmentStore so queries see it.
            // 🔑 PERF: skip the legacy columnar_write_bufs for ColSegmentStore
            // tables (same optimization as INSERT) — halves UPDATE columnar work.
            // 🔑 PERF: use append_row_ref (by reference) to avoid Vec<Value> clone.
            let store = self.get_or_create_col_segment_store(table_name, schema.col_types())?;
            let table_id = self.table_registry.get_table_id(table_name).unwrap_or(0) as u64;

            // 🔑 If the PK value changed, we need to:
            // 1. Tombstone the OLD composite_key (so WHERE old_pk finds nothing)
            // 2. Insert the new row at the NEW composite_key (so WHERE new_pk finds it)
            // Without this, the row stays at the old row_id's composite_key and
            // WHERE old_pk still returns it (with the new PK value).
            let pk_changed = relocated_to.is_some();

            if pk_changed {
                // Tombstone the old composite_key (sets the overlap flag
                // inside its critical section — round-10).
                let old_key = (table_id << 32) | (row_id & 0xFFFFFFFF);
                store.append_tombstone(old_key, timestamp)?;

                // Insert at the new composite_key (derived from new PK value).
                // 🔒 _marked variants (round-10): overlap flag + append atomic
                // w.r.t. a concurrent full merge's flag reset.
                if let Some(pk_name) = schema.primary_key() {
                    if let Some(pk_col) = schema.get_column(pk_name) {
                        if let Some(Value::Integer(new_pk)) = new_row.get(pk_col.position) {
                            let new_row_id = if *new_pk >= 0 {
                                *new_pk as u64
                            } else {
                                0x8000_0000u64 | (*new_pk as u64 & 0x7FFF_FFFF)
                            };
                            let new_key = (table_id << 32) | (new_row_id & 0xFFFFFFFF);
                            store.append_row_ref_marked(new_key, timestamp, &new_row)?;
                        } else {
                            // Non-integer PK — fall back to old behavior.
                            let key = (table_id << 32) | (row_id & 0xFFFFFFFF);
                            store.append_row_ref_marked(key, timestamp, &new_row)?;
                        }
                    } else {
                        let key = (table_id << 32) | (row_id & 0xFFFFFFFF);
                        store.append_row_ref_marked(key, timestamp, &new_row)?;
                    }
                } else {
                    let key = (table_id << 32) | (row_id & 0xFFFFFFFF);
                    store.append_row_ref_marked(key, timestamp, &new_row)?;
                }
            } else {
                // PK unchanged — write at the same composite_key as before.
                let key = (table_id << 32) | (row_id & 0xFFFFFFFF);
                store.append_row_ref_marked(key, timestamp, &new_row)?;
            }
            if store.buffered_bytes() >= 4 * 1024 * 1024 {
                let _ = store.flush_buffer();
            }

            // Legacy builder: only for pre-S9 tables without a ColSegmentStore.
            if !self.col_segment_stores.contains_key(table_name) {
                use dashmap::mapref::entry::Entry;
                let builder_arc = match self.columnar_write_bufs.entry(table_name.to_string()) {
                    Entry::Occupied(o) => o.get().clone(),
                    Entry::Vacant(v) => {
                        let indexes_dir = self.path.join("indexes");
                        std::fs::create_dir_all(&indexes_dir).ok();
                        let col_sst_path = indexes_dir.join(format!("{}_col.sst", table_name));
                        let b = Arc::new(parking_lot::Mutex::new(
                            crate::storage::lsm::columnar::ColumnarSSTableBuilder::new(
                                col_sst_path,
                                schema.col_types().to_vec(),
                            ),
                        ));
                        v.insert(b.clone());
                        b
                    }
                };
                let mut builder = builder_arc.lock();
                let legacy_key = (table_id << 32) | (row_id & 0xFFFFFFFF);
                let _ = builder.add_values(legacy_key, timestamp, false, &new_row);
            }
        }

        // 6. Update indexes (shared helper — also used by the transactional
        // commit apply for buffered pending updates).
        let eff_rid: RowId = cache_relocate_rid.unwrap_or(row_id);
        self.update_indexes_for_row(table_name, schema, row_id, eff_rid, old_row, &new_row);

        Ok(())
    }

    /// Delete a row from a specific table (table-aware API)
    ///
    /// # Arguments
    /// * `table_name` - Name of the table
    /// * `row_id` - Internal row ID
    /// * `old_row` - Old row data (to avoid re-loading)
    ///
    /// # Example
    /// ```ignore
    /// db.delete_row_from_table("users", row_id, old_row)?;
    /// ```ignore
    pub fn delete_row_from_table(
        &self,
        table_name: &str,
        row_id: RowId,
        old_row: Row,
    ) -> Result<()> {
        self.delete_row_impl(table_name, row_id, old_row, false, true)?;
        self.stamp_row_commit_autocommit(table_name, &[row_id]);
        Ok(())
    }

    /// Rows a batch delete collects the column index entries of before it
    /// drops them once per index ([`Self::delete_rows_batch`]).
    const DELETE_INDEX_CHUNK: usize = 16_384;

    /// 🔑 批量 DELETE: WAL deferred + 语句级栅栏 (同 UPDATE 批量化)。
    ///
    /// 🔴 0.18.8: the column index entries of the rows go in one pass per
    /// index and chunk, not row by row — each row's entry used to rewrite
    /// the leaf page of the index file that held it (`ColumnIndexRemoval`).
    pub fn delete_rows_batch(
        &self,
        table_name: &str,
        mut deletes: Vec<(RowId, Row)>,
    ) -> Result<u64> {
        let mut n = 0u64;
        self.wal.begin_deferred_batch();
        let result = (|| -> Result<()> {
            for chunk in deletes.chunks_mut(Self::DELETE_INDEX_CHUNK) {
                let mut removal = self.column_index_removal(table_name)?;
                for (row_id, old_row) in chunk.iter_mut() {
                    let marks = removal.marks();
                    removal.add(*row_id, old_row);
                    let old_row = std::mem::take(old_row);
                    if let Err(e) = self.delete_row_impl(table_name, *row_id, old_row, true, false)
                    {
                        // The rows before it are deleted: their entries go.
                        removal.rewind_to(&marks);
                        self.remove_from_column_indexes(table_name, removal);
                        return Err(e);
                    }
                    n += 1;
                }
                self.remove_from_column_indexes(table_name, removal);
            }
            Ok(())
        })();
        self.wal.end_deferred_batch();
        result?;
        self.wal.wal_group_barrier();
        Ok(n)
    }

    fn delete_row_impl(
        &self,
        table_name: &str,
        row_id: RowId,
        old_row: Row,
        defer_wal: bool,
        column_indexes: bool,
    ) -> Result<()> {
        ensure_open!(self);
        // 1. Get schema (old_row is now passed in to avoid re-loading)
        let schema = self.table_registry.get_table(table_name)?;

        // 🔴 0.18.8: before the WAL record below (see `refuse_writes_to_table`).
        self.refuse_writes_to_table(table_name)?;

        // 2. Construct composite key
        let composite_key = self.make_composite_key(table_name, row_id);

        // 3. Determine partition
        let partition = (composite_key % self.num_partitions as u64) as PartitionId;

        // 4. Compute timestamp (used by both WAL and LSM)
        let timestamp = self
            .write_lsn
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        // 5. Write to WAL first (durability guarantee)
        //    WAL must be written BEFORE any mutation so that a crash at any
        //    point below can be recovered correctly.
        // 5. Write to WAL first (durability guarantee) — raw bytes
        let col_types = schema.col_types();
        let raw_old = row_format::encode(&old_row, col_types).or_else(|_| {
            bincode::serialize(&old_row)
                .map_err(|e| StorageError::Serialization(format!("Row encode failed: {}", e)))
        })?;
        self.increment_pending_updates();
        if defer_wal {
            self.wal.log_delete_raw_deferred(
                table_name,
                partition,
                composite_key,
                raw_old,
                timestamp,
                0,
            )?;
        } else {
            self.wal
                .log_delete_raw(table_name, partition, composite_key, raw_old, timestamp, 0)?;
        }

        // 🚀 Columnar tombstone is the source of truth. LSM delete removed.
        // Columnar tombstone below marks the row deleted in all reads.
        // 🔑 与 INSERT/UPDATE 相同的守卫（此前 DELETE 漏掉，BUG #46）：对
        // ColSegmentStore 表，legacy 墓碑通道是多余的 —— add_values 携带
        // 完整旧行数据在内存累积，VACUUM 3a finish() 落盘成 indexes/
        // {table}_col.sst = 被删行的完整尸体文件（磁盘 = 活数据 + 尸体，
        // 实测删一半后 VACUUM 磁盘反涨 85%）。S9 路径已把墓碑写进
        // ColSegmentStore write_buf（见下），可见性由它保证。
        if !self.col_segment_stores.contains_key(table_name) {
            use dashmap::mapref::entry::Entry;
            let builder_arc = match self.columnar_write_bufs.entry(table_name.to_string()) {
                Entry::Occupied(o) => o.get().clone(),
                Entry::Vacant(v) => {
                    let indexes_dir = self.path.join("indexes");
                    std::fs::create_dir_all(&indexes_dir).ok();
                    let col_sst_path = indexes_dir.join(format!("{}_col.sst", table_name));
                    let b = Arc::new(parking_lot::Mutex::new(
                        crate::storage::lsm::columnar::ColumnarSSTableBuilder::new(
                            col_sst_path,
                            schema.col_types().to_vec(),
                        ),
                    ));
                    v.insert(b.clone());
                    b
                }
            };
            let mut builder = builder_arc.lock();
            let table_id = self.table_registry.get_table_id(table_name).unwrap_or(0) as u64;
            let key = (table_id << 32) | (row_id & 0xFFFFFFFF);
            let _ = builder.add_values(key, timestamp, true, &old_row);
        }

        // 🆕 S9: write tombstone to ColSegmentStore so multi-segment scans
        // see the deletion (legacy columnar_write_bufs tombstone is not read
        // by ColSegmentStore scan paths).
        //
        // 🔑 PERF: tombstone 写入 write_buf 即可，无需每行 flush。
        // 旧代码每行 DELETE 都 flush_buffer()（= 1 次 segment 写盘 + 1 次 manifest
        // fsync），导致 DELETE 比 UPDATE 慢 ~875×。现在 tombstone 留在 write_buf，
        // 由两条路径保证可见性：
        //   1. 同表查询前 ensure_query_visibility() 会 flush write_buf（含 tombstone）
        //   2. 缓冲超 8MB 时触发阈值 flush（与 INSERT 路径一致）
        // 正确性依据：newest-version-wins 按 timestamp 比较，tombstone 的 timestamp
        // 来自单调递增的 write_lsn，天然大于所有已写入行，无需靠 flush 保证顺序。
        // 重启正确性由 WAL recovery 的 DeleteRaw/Delete 重建 tombstone 保证（core.rs）。
        if self.col_segment_stores.contains_key(table_name) {
            if let Some(store) = self.col_segment_stores.get(table_name) {
                let table_id = self.table_registry.get_table_id(table_name).unwrap_or(0) as u64;
                let key = (table_id << 32) | (row_id & 0xFFFFFFFF);
                store.append_tombstone(key, timestamp)?;
                // 阈值 flush（同 INSERT 路径）：缓冲超 8MB 才落盘，避免逐行 fsync。
                if store.buffered_bytes() >= 8 * 1024 * 1024 {
                    let _ = store.flush_buffer();
                    for entry in self.col_segment_stores.iter() {
                        entry.release_query_memory();
                    }
                    crate::purge_memory_to_os();
                }
            }
        }

        // Invalidate cache AFTER LSM write — single invalidation
        self.row_cache.invalidate(table_name, row_id);

        // 7.1 Decrement row count for COUNT(*) fast path
        // Use saturating subtract via fetch_update to avoid both underflow
        // AND the stuck-at-zero bug from CAS-based guard loops.
        if let Some(counter) = self.table_row_count.get(table_name) {
            let _ = counter.fetch_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |c| Some(c.saturating_sub(1)),
            );
        }

        // 7.2 Remove from PK lookup cache (prevents stale lookups)
        if let Some(pk_name) = schema.primary_key() {
            if !schema.is_primary_key_auto_increment() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    if let Some(pk_value) = old_row.get(pk_col.position) {
                        if let Some(lookup) = self.pk_lookup.get(table_name) {
                            lookup
                                .remove_pk(&crate::database::pk_cache::PkKey::from_value(pk_value));
                        }
                    }
                }
            }
        }

        // 8. Secondary index removal (shared with the transactional COMMIT
        // apply of buffered pending deletes).
        self.remove_row_from_indexes(table_name, &schema, row_id, &old_row, column_indexes);

        Ok(())
    }

    /// Scan all rows in a specific table
    ///
    /// # Arguments
    /// * `table_name` - Name of the table
    ///
    /// # Example
    /// ```ignore
    /// let rows = db.scan_table_rows("users")?;
    /// ```ignore
    pub fn scan_table_rows(&self, table_name: &str) -> Result<Vec<(RowId, Row)>> {
        ensure_open!(self);
        let schema = self.table_registry.get_table(table_name)?;
        let col_types = schema.col_types();

        let table_prefix = self.compute_table_prefix(table_name);
        let start_key = table_prefix << 32;
        let end_key = (table_prefix + 1) << 32;

        // Use streaming scan to avoid materializing full BTreeMap (saves ~420 MB for 300K rows)
        let lsm_iter = self.lsm_engine.scan_range_streaming(start_key, end_key)?;

        let mut result = Vec::new();
        for item in lsm_iter {
            let (composite_key, value) = item?;
            if value.deleted {
                continue;
            }

            let row_id = (composite_key & 0xFFFFFFFF) as RowId;

            let data = match &value.data {
                crate::storage::lsm::ValueData::Inline(bytes) => bytes.as_slice(),
                crate::storage::lsm::ValueData::Blob(_) => {
                    return Err(StorageError::InvalidData(
                        "Blob references should be resolved by LSM engine".into(),
                    ));
                }
            };

            // Deserialize row
            let row: Row = deserialize_row(data, col_types)?;
            result.push((row_id, row));
        }

        Ok(result)
    }

    /// 🚀 流式扫描表行（批量迭代器，内存友好）
    ///
    /// 返回一个迭代器，每次产出一批行数据（默认 1000 行），而不是一次性加载全部。
    ///
    /// # 性能对比
    /// - `scan_table_rows()`: 30 万行 × 1.4 KB = 420 MB 内存峰值 🔴
    /// - `scan_table_rows_batched()`: 1000 行 × 1.4 KB = 1.4 MB 内存峰值 ✅
    ///
    /// # 使用场景
    /// - COUNT(*) - 只需遍历不需要保存全部数据
    /// - WHERE 过滤 - 逐批过滤，只保留匹配的行
    /// - UPDATE/DELETE - 逐批处理，减少内存占用
    ///
    /// # 示例
    /// ```ignore
    /// let iter = db.scan_table_rows_batched("users", 1000)?;
    /// let mut count = 0;
    /// for batch_result in iter {
    ///     let batch = batch_result?;
    ///     count += batch.len();
    /// }
    /// println!("Total rows: {}", count);
    /// ```
    ///
    /// 行在 LSM 里的表按 LSM 的批次给; 列存（ColSegmentStore）的表按段流式读（key
    /// 升序、每个 key 的最新版本、跳过墓碑 —— 与 [`Self::scan_table_rows_streaming`]
    /// 同一批行）, 每批 `batch_size` 行, 最后一批可以更短。`batch_size` 为 0 时列存的表
    /// 把剩下的行放在一个批次里。
    pub fn scan_table_rows_batched(
        &self,
        table_name: &str,
        batch_size: usize,
    ) -> Result<TableRowBatchedIterator> {
        self.scan_table_rows_batched_with(table_name, batch_size, false)
    }

    /// 🔴 0.18.8: [`Self::scan_table_rows_batched`] 读出来的行要往下写的形式 —— 建索引、
    /// 导出。同一批行、同样的批次; 区别在值: 段里读不出来的值（解不开的列、文本列里偏移
    /// 对不上的行）是 `Err`, 不是 NULL。宽松的那个把它们当 NULL 给出来, 此前建索引、导出
    /// 照样往下走, 把 NULL 写了进去。
    ///
    /// 只对列存（ColSegmentStore）的表有区别: 行在 LSM 里的表不经过列解码。
    pub fn scan_table_rows_batched_strict(
        &self,
        table_name: &str,
        batch_size: usize,
    ) -> Result<TableRowBatchedIterator> {
        self.scan_table_rows_batched_with(table_name, batch_size, true)
    }

    fn scan_table_rows_batched_with(
        &self,
        table_name: &str,
        batch_size: usize,
        strict: bool,
    ) -> Result<TableRowBatchedIterator> {
        ensure_open!(self);
        // Get table schema first (validates table exists)
        let schema = self.table_registry.get_table(table_name)?;

        // 🔴 0.18.7: 列存（ColSegmentStore）的表按段流式读, 再切成批。此前这类表也去
        // 查 LSM —— 它们的行不在 LSM 里, 迭代器一个批次都不给（与
        // `scan_table_rows_streaming` 对同一张表的结果不一致）。
        if self.col_segment_stores.contains_key(table_name)
            || self.columnar_sstables.contains_key(table_name)
        {
            return Ok(TableRowBatchedIterator {
                lsm_iter: None,
                stream: Some(self.scan_table_rows_streaming_with(table_name, strict)?),
                batch_size,
                pending_err: None,
                _table_name: table_name.to_string(),
                col_types: None,
                fixed_count: 0,
            });
        }

        // Use LSM batched scan
        let table_prefix = self.compute_table_prefix(table_name);
        let start_key = table_prefix << 32;
        let end_key = (table_prefix + 1) << 32;

        let lsm_iter = self
            .lsm_engine
            .scan_range_batched(start_key, end_key, batch_size)?;

        Ok(TableRowBatchedIterator {
            lsm_iter: Some(lsm_iter),
            stream: None,
            batch_size,
            pending_err: None,
            _table_name: table_name.to_string(),
            col_types: Some(schema.col_types().to_vec()),
            fixed_count: crate::storage::row_format::compute_fixed_count(schema.col_types()),
        })
    }

    /// 🚀 真正的流式扫描表行（O(1) 内存占用）
    ///
    /// 使用多路归并迭代器，逐个返回行数据，**真正的流式处理**，不预先加载任何数据到内存。
    ///
    /// # 内存对比
    /// - `scan_table_rows()`: 30 万行 × 1.4 KB = 420 MB 🔴
    /// - `scan_table_rows_batched()`: 仍需合并所有数据 = 420 MB 🔴
    /// - `scan_table_rows_streaming()`: 13 个迭代器 × 1.5 KB = 20 KB ✅
    /// - **节省 99.995% 内存**
    ///
    /// # 使用场景
    /// - COUNT(*) - 只需遍历不需要保存数据
    /// - WHERE 过滤 - 逐行过滤，只保留匹配的行
    /// - 大表查询 - 避免内存溢出
    ///
    /// # 示例
    /// ```ignore
    /// let iter = db.scan_table_rows_streaming("users")?;
    /// let mut count = 0;
    /// for result in iter {
    ///     let (row_id, row) = result?;
    ///     count += 1;
    /// }
    /// println!("Total rows: {}", count);
    /// ```
    pub fn scan_table_rows_streaming(&self, table_name: &str) -> Result<TableRowStreamingIterator> {
        self.scan_table_rows_streaming_with(table_name, false)
    }

    /// 🔴 0.18.8: [`Self::scan_table_rows_streaming`] 读出来的行要往下写的形式 ——
    /// UPDATE 的新版本、建索引、导出。同一批行、同样的顺序; 区别在值: 段里读不出来的值
    /// （解不开的列、文本列里偏移对不上的行）是 `Err`, 不是 NULL。宽松的那个把它们当 NULL
    /// 给出来, 只读的 SELECT 要的是这个; 此前往下写的调用方也用它, 读不出来的旧值就以 NULL
    /// 的样子写回了表、写进了索引和导出文件。
    ///
    /// 只对列存（ColSegmentStore）的表有区别: 行在 LSM 里的表不经过列解码。
    pub fn scan_table_rows_streaming_strict(
        &self,
        table_name: &str,
    ) -> Result<TableRowStreamingIterator> {
        self.scan_table_rows_streaming_with(table_name, true)
    }

    fn scan_table_rows_streaming_with(
        &self,
        table_name: &str,
        strict: bool,
    ) -> Result<TableRowStreamingIterator> {
        ensure_open!(self);
        let schema = self.table_registry.get_table(table_name)?;
        let col_types = schema.col_types();

        // Columnar-backed scan: if the table's data lives in a columnar SSTable
        // (rather than the LSM), decode column arrays and synthesize rows.
        // Falling back to the LSM scan here would yield empty/stale results.
        // 🆕 S9: ColSegmentStore tables — flush buffer (cheap) then sync to
        // columnar_sstables (no compaction). 🔑 PERF: the old code ran up to 5
        // force_compact_all() passes PER TABLE PER JOIN CALL — rewriting the
        // entire table 10x for a 2-table join. sync_col_segment_to_sstables
        // updates columnar_sstables from the latest segment without compaction.
        // 🆕 S9 → 0.18.7: ColSegmentStore 的表直接按段读 —— key 升序、每个 key 只取
        // 最新版本、跳过墓碑, 行号与合并成一段之后相同。以前这里先
        // `sync_col_segment_to_sstables`: 它为了让只认"一个 SSTable = 整张表"的旧读路径
        // 看到整张表, 表里一有两个段就先把整张表合并重写一遍 —— 一条 JOIN、一条带
        // 子查询的 UPDATE、建一个向量索引都可能重写整张表。现在只为看到还没落盘的
        // 写入做一次 flush, 段多了按 `prepare_for_query` 的阈值整理尾巴。
        if let Some(store) = self.col_segment_stores.get(table_name) {
            let _ = store.prepare_for_query();
            let segs = store.segments_snapshot();
            let cursor = crate::storage::col_segment::KeyOrderCursor::new(&segs);
            // 🔴 0.18.8: 建游标时各段的键已经读了一遍。键读不出来的段放不回它的行 ——
            // 这份快照是坏段被摘掉之前取的, 在这里就报错, 不按行号表的估计值交出行。
            if let Some(seg) = segs.iter().find(|seg| seg.sst.keys_damaged()) {
                return Err(StorageError::Corruption(format!(
                    "segment {:010}.sst is damaged ({}): its rows cannot be placed",
                    seg.id,
                    seg.sst.damage_reason().unwrap_or_default()
                )));
            }
            let n = segs.len();
            return Ok(TableRowStreamingIterator {
                inner: TableRowStreamingInner::ColSegment(Box::new(ColSegmentScan {
                    segs,
                    cursor,
                    col_types: col_types.to_vec(),
                    readers: (0..n).map(|_| None).collect(),
                    visited: vec![0; n],
                    strict,
                })),
            });
        }
        if let Some(col_sst) = self.columnar_sstables.get(table_name).as_deref() {
            col_sst.load_full_keys()?;
            let num_cols = col_types.len();
            let mut segments: Vec<ColumnarSegment> = Vec::with_capacity(num_cols);
            for col_idx in 0..num_cols {
                segments.push(build_column_segment(col_sst, col_idx, col_sst.num_rows)?);
            }
            let col_names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
            return Ok(TableRowStreamingIterator {
                inner: TableRowStreamingInner::Columnar {
                    row_map: col_sst.row_map.clone(),
                    segments,
                    col_names,
                    col_types: col_types.to_vec(),
                    current_idx: 0,
                    num_rows: col_sst.num_rows,
                },
            });
        }

        // Use LSM streaming scan
        let table_prefix = self.compute_table_prefix(table_name);
        let start_key = table_prefix << 32;
        let end_key = (table_prefix + 1) << 32;

        let lsm_iter = self.lsm_engine.scan_range_streaming(start_key, end_key)?;
        let use_raw = lsm_iter.has_raw_sst();

        // Detect whether any column is nullable
        let has_nullable = schema.columns.iter().any(|c| c.nullable);
        Ok(TableRowStreamingIterator {
            inner: TableRowStreamingInner::Lsm {
                lsm_iter: Box::new(lsm_iter),
                decode_ctx: {
                    let mut ctx = crate::storage::row_format::SchemaDecodeContext::new(col_types);
                    ctx.trust_utf8 = true; // Data encoded by MoteDB, safe to skip UTF-8 validation
                    ctx.skip_magic_check = true; // All data from our own encode()
                    if !has_nullable {
                        ctx.has_nullable_columns = false;
                    }
                    Some(ctx)
                },
                use_raw,
            },
        })
    }

    /// 🔴 0.18.8: the process-wide count of segment files found damaged, as
    /// of now. A statement that reads rows it hands on — `INSERT … SELECT`'s
    /// SELECT, an UPDATE fetching old rows by row id, any statement over a
    /// table whose rows may have lost their keys — takes one before it reads
    /// and asks [`Self::damage_found_since`] after.
    pub(crate) fn damage_watch(&self) -> u64 {
        crate::storage::lsm::columnar::damage_epoch()
    }

    /// 🔴 0.18.8: a table of this database with a segment file that is not
    /// read as it was written — one that cannot be opened, or one a read found
    /// damaged — with the first such segment's id and why. Such a table hands
    /// out NULL for the values it cannot read, and keeps doing so; a statement
    /// that cannot tell which tables it read (`INSERT … SELECT`) must not
    /// write those on.
    pub(crate) fn damaged_table(&self) -> Option<(String, u64, String)> {
        for entry in self.col_segment_stores.iter() {
            let (table, store) = entry.pair();
            store.refresh_damage();
            if let Some(s) = store.first_damaged_segment() {
                return Some((table.clone(), s.id, s.reason));
            }
        }
        None
    }

    /// A segment file was found damaged while the statement read (after
    /// `watch` was taken), and it is one of this database's: the read paths
    /// hand such values out as NULL, so `what` must not go on with them. The
    /// common case — nothing found — is one atomic load per table.
    pub(crate) fn damage_found_since(&self, watch: u64, what: &str) -> Result<()> {
        if self.damage_watch() == watch {
            return Ok(());
        }
        for entry in self.col_segment_stores.iter() {
            let (table, store) = entry.pair();
            store.refresh_damage();
            if let Some((id, reason)) = store.damage_since(watch) {
                return Err(StorageError::Corruption(format!(
                    "{what} read a value that cannot be read — segment {id:010}.sst of table \
                     '{table}' is damaged ({reason}); writing it on would put a NULL in place \
                     of real data; nothing was written"
                )));
            }
        }
        Ok(())
    }

    /// Like [`Self::damage_found_since`], for the worse kind: a segment whose
    /// row map's keys are damaged is dropped from its table, and a statement
    /// that was reading when that happened may have walked rows it could not
    /// place. It fails instead of answering.
    pub(crate) fn rows_unplaceable_since(&self, watch: u64, what: &str) -> Result<()> {
        if self.damage_watch() == watch {
            return Ok(());
        }
        for entry in self.col_segment_stores.iter() {
            let (table, store) = entry.pair();
            store.refresh_damage();
            if let Some((id, reason)) = store.unplaceable_since(watch) {
                return Err(StorageError::Corruption(format!(
                    "{what} was reading table '{table}' when segment {id:010}.sst turned out \
                     to be damaged ({reason}); its rows cannot be placed and are not read from \
                     now on — nothing was written"
                )));
            }
        }
        Ok(())
    }

    /// Raw byte streaming scan — returns (row_id, raw_data_bytes) without decoding.
    /// Caller can use row_format::get_column() for partial decode.
    pub fn scan_table_raw_streaming(&self, table_name: &str) -> Result<TableRawStreamingIterator> {
        ensure_open!(self);
        let table_prefix = self.compute_table_prefix(table_name);
        let start_key = table_prefix << 32;
        let end_key = (table_prefix + 1) << 32;
        let lsm_iter = self.lsm_engine.scan_range_streaming(start_key, end_key)?;
        Ok(TableRawStreamingIterator { lsm_iter })
    }

    /// Zero-copy decode streaming scan — yields (row_id) and decodes each row
    /// directly into a caller-provided Vec via `decode_row_into`.
    ///
    /// Uses `ValueBytes` (Arc-shared block data) instead of `to_vec()`,
    /// eliminating the per-row memcpy that `scan_table_raw_streaming` performs.
    pub fn scan_table_decode_streaming(
        &self,
        table_name: &str,
        col_types: &[crate::types::ColumnType],
    ) -> Result<TableDecodeStreamingIterator> {
        ensure_open!(self);
        let table_prefix = self.compute_table_prefix(table_name);
        let start_key = table_prefix << 32;
        let end_key = (table_prefix + 1) << 32;
        let lsm_iter = self.lsm_engine.scan_range_streaming(start_key, end_key)?;
        let use_raw = lsm_iter.has_raw_sst();
        let mut ctx = crate::storage::row_format::SchemaDecodeContext::new(col_types);
        ctx.trust_utf8 = true;
        ctx.skip_magic_check = true; // All data from our own encode()
        Ok(TableDecodeStreamingIterator {
            lsm_iter,
            decode_ctx: ctx,
            use_raw,
        })
    }

    /// Columnar streaming scan — decodes rows into `ColumnArray` slices instead
    /// of `Vec<Value>`. Uses O(columns) allocations instead of O(rows), saving
    /// ~50% memory and improving cache locality for aggregate queries.
    ///
    /// Returns a `ColumnarRowSet` containing all rows decoded into column arrays.
    /// The caller can then compute COUNT/SUM/MIN/MAX directly from typed arrays.
    pub fn scan_table_columnar(
        &self,
        table_name: &str,
        col_types: &[crate::types::ColumnType],
        column_names: Vec<String>,
    ) -> Result<crate::storage::row_format::ColumnarRowSet> {
        ensure_open!(self);
        let table_prefix = self.compute_table_prefix(table_name);
        let start_key = table_prefix << 32;
        let end_key = (table_prefix + 1) << 32;
        let mut lsm_iter = self.lsm_engine.scan_range_streaming(start_key, end_key)?;

        let mut ctx = crate::storage::row_format::SchemaDecodeContext::new(col_types);
        ctx.trust_utf8 = true;
        ctx.skip_magic_check = true;

        // Detect nullable columns
        let schema = self.table_registry.get_table(table_name)?;
        let has_nullable = schema.columns.iter().any(|c| c.nullable);
        if !has_nullable {
            ctx.has_nullable_columns = false;
        }

        let mut result = crate::storage::row_format::ColumnarRowSet::new(column_names, col_types);
        let mut col_data: Vec<crate::storage::row_format::ColumnArray> = col_types
            .iter()
            .map(|ct| match ct {
                crate::types::ColumnType::Integer => {
                    crate::storage::row_format::ColumnArray::Integers(Vec::new())
                }
                crate::types::ColumnType::Float => {
                    crate::storage::row_format::ColumnArray::Floats(Vec::new())
                }
                crate::types::ColumnType::Text => {
                    crate::storage::row_format::ColumnArray::Texts(Vec::new())
                }
                crate::types::ColumnType::Timestamp => {
                    crate::storage::row_format::ColumnArray::Timestamps(Vec::new())
                }
                crate::types::ColumnType::Boolean => {
                    crate::storage::row_format::ColumnArray::Bools(Vec::new())
                }
                _ => crate::storage::row_format::ColumnArray::Values(Vec::new()),
            })
            .collect();

        // Pre-allocate 300K capacity per column
        let size_hint = self
            .fast_row_count(table_name)
            .map(|c| c as usize)
            .unwrap_or(1024);
        for arr in &mut col_data {
            match arr {
                crate::storage::row_format::ColumnArray::Integers(v) => v.reserve(size_hint),
                crate::storage::row_format::ColumnArray::Floats(v) => v.reserve(size_hint),
                crate::storage::row_format::ColumnArray::Texts(v) => v.reserve(size_hint),
                crate::storage::row_format::ColumnArray::Timestamps(v) => v.reserve(size_hint),
                crate::storage::row_format::ColumnArray::Bools(v) => v.reserve(size_hint),
                crate::storage::row_format::ColumnArray::Values(v) => v.reserve(size_hint),
            }
        }

        let mut col_validity: Vec<crate::storage::colbatch::ValidityBitmap> = col_types
            .iter()
            .map(|_| crate::storage::colbatch::ValidityBitmap::with_capacity(size_hint))
            .collect();

        let mut count = 0usize;
        loop {
            match lsm_iter.next() {
                Some(Ok((_composite_key, value))) => {
                    if value.deleted {
                        continue;
                    }
                    let data = match &value.data {
                        crate::storage::lsm::ValueData::Inline(bytes) => bytes.as_slice(),
                        _ => continue,
                    };
                    if let Err(_e) = crate::storage::row_format::decode_row_into_columns(
                        &ctx,
                        data,
                        &mut col_data,
                        &mut col_validity,
                    ) {
                        continue; // skip malformed rows
                    }
                    count += 1;
                }
                Some(Err(_)) => break,
                None => break,
            }
        }

        result.data = col_data;
        result.validity = col_validity;
        result.num_rows = count;
        Ok(result)
    }

    /// Returns true if this table stores its data in a columnar SSTable
    /// (rather than the LSM row store). Used by the query layer to pick the
    /// correct scan path — scanning the LSM for a columnar table yields empty
    /// results because the data lives in `columnar_sstables`, not the LSM.
    pub fn is_columnar_table(&self, table_name: &str) -> bool {
        self.columnar_sstables.contains_key(table_name)
            || self.columnar_write_bufs.contains_key(table_name)
            || self.col_segment_stores.contains_key(table_name)
    }

    /// Get or create the multi-segment ColSegmentStore for a table.
    /// This is the new append-only path; coexists with the legacy
    /// single-SSTable fields during migration (S6-S9).
    /// Enforce per-table TTLs: for every TimeSeries table with a TTL, purge
    /// rows older than now − TTL via the retention path. Called at open and
    /// checkpoint — the TTL syntax was parsed but never enforced (old rows
    /// survived checkpoints and reopens forever).
    pub fn enforce_ttls(&self) {
        let tables = match self.table_registry.list_tables() {
            Ok(t) => t,
            Err(_) => return,
        };
        let now_micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(i64::MAX);
        for table in tables {
            let Ok(schema) = self.table_registry.get_table(&table) else {
                continue;
            };
            if schema.table_type != crate::types::TableType::TimeSeries {
                continue;
            }
            let Some(ttl) = schema.ttl else { continue };
            let cutoff = now_micros.saturating_sub(ttl.seconds as i64 * 1_000_000);
            match self.gc_timeseries(&table, cutoff) {
                Ok(n) if n > 0 => {
                    debug_log!("[TTL] purged {n} expired rows from '{}'", table)
                }
                Ok(_) => {}
                Err(e) => warn_log!("[TTL] enforcement failed for '{}': {:?}", table, e),
            }
        }
    }

    /// TimeSeries retention purge: delete rows with ts < cutoff.
    ///
    /// 🔑 方案 E: TimeSeries retention purge, segment-store edition. The
    /// buffers are flushed first so unflushed rows are covered; the `ts`
    /// column is scanned for the expired rows' keys; each row then leaves the
    /// way a deleted one does — through [`Self::delete_rows_batch`].
    ///
    /// 🔴 0.18.8: the purge used to write the tombstones itself and stop
    /// there. A delete does more than that, and the purge skipped all of it:
    /// the row cache kept the purged row (a point read gave it back), the
    /// primary-key cache kept its key (an insert of the key was told
    /// "Duplicate primary key" until the next reopen), and the column,
    /// vector, text, spatial and timestamp indexes kept its entries — all
    /// until the database was reopened. A time-series table keyed by device
    /// took no new reading from a device whose old one had expired.
    pub fn gc_timeseries(&self, table_name: &str, cutoff_ts: i64) -> Result<usize> {
        ensure_open!(self);
        let schema = self.table_registry.get_table(table_name)?;
        let Some(ts_col) = schema.timeseries_column.as_ref() else {
            return Ok(0);
        };
        let Some(ts_pos) = schema.get_column_position(ts_col) else {
            return Ok(0);
        };
        let store = self.get_or_create_col_segment_store(table_name, schema.col_types())?;
        let _ = store.flush_buffer();

        // Collect keys of expired rows (empty projection — keys only).
        let expired: Vec<u64> = store
            .scan_projected_filtered(Some(ts_pos), &[], &|v| match v {
                Some(Value::Timestamp(t)) => t.as_micros() < cutoff_ts,
                Some(Value::Integer(i)) => *i < cutoff_ts,
                _ => false,
            })
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        if expired.is_empty() {
            return Ok(0);
        }

        // The rows are read back in chunks — a purge of millions of rows
        // does not hold them all at once — and deleted chunk by chunk.
        let mut purged: u64 = 0;
        for chunk in expired.chunks(Self::TTL_PURGE_CHUNK) {
            let mut rows = Vec::with_capacity(chunk.len());
            for &key in chunk {
                // Gone since the scan (a delete racing the purge): nothing to do.
                if let Some(row) = store.get(key) {
                    rows.push((key & 0xFFFF_FFFF, row));
                }
            }
            purged += self.delete_rows_batch(table_name, rows)?;
        }
        let n = usize::try_from(purged).unwrap_or(usize::MAX);
        debug_log!(
            "[gc_timeseries] '{}': deleted {} rows (cutoff {})",
            table_name,
            n,
            cutoff_ts
        );
        Ok(n)
    }

    /// Rows a TTL purge reads back and deletes at a time ([`Self::gc_timeseries`]).
    const TTL_PURGE_CHUNK: usize = 10_000;

    /// Maintain the in-memory timestamp index after a row lands (runtime
    /// insert paths). Mirrors the rebuild/recovery fill: index the row's
    /// FIRST timestamp column (wherever it sits — v1 required ts-first rows
    /// via `row.first()`, so non-first-column ts tables were only indexed at
    /// checkpoint/reopen, leaving `query_timestamp_range` empty until then).
    /// The index is a row-id filter: entries for later-deleted rows are
    /// tolerated (liveness is checked when rows are fetched), exactly like
    /// recovery-built entries.
    pub(crate) fn index_row_timestamp(&self, row: &Row, row_id: RowId) {
        // First Value::Timestamp anywhere in the row == the first
        // Timestamp-typed column's value (typed storage guarantees earlier
        // columns never carry Timestamp values), matching
        // rebuild_timestamp_index's schema-position() pick.
        if let Some(crate::types::Value::Timestamp(ts)) = row
            .iter()
            .find(|v| matches!(v, crate::types::Value::Timestamp(_)))
        {
            // Write path: materializes the index file on first TIMESTAMP row.
            let ts_idx = self.timestamp_index.ensure();
            if let Ok(idx) = ts_idx {
                let _ = idx.write().insert(ts.as_micros_u64(), row_id);
            }
        }
    }

    /// Inverse of `index_row_timestamp` for a deleted or pre-update row:
    /// removes exactly the (ts, row_id) pair, leaving other rows that share
    /// the same microsecond in place.
    pub(crate) fn unindex_row_timestamp(&self, row: &Row, row_id: RowId) {
        if let Some(crate::types::Value::Timestamp(ts)) = row
            .iter()
            .find(|v| matches!(v, crate::types::Value::Timestamp(_)))
        {
            // Never materialized ⇒ nothing was ever indexed.
            if let Some(idx) = self.timestamp_index.get_if_init() {
                let _ = idx.write().remove_entry(ts.as_micros_u64(), row_id);
            }
        }
    }

    pub fn get_or_create_col_segment_store(
        &self,
        table_name: &str,
        col_types: &[crate::types::ColumnType],
    ) -> Result<Arc<crate::storage::col_segment::ColSegmentStore>> {
        // 🔑 Atomic entry-based creation (fixes concurrent INSERT data loss).
        // 🔑 PERF: takes &[ColumnType] so callers don't pay a to_vec() when the
        // store already exists (the common case — every INSERT after the first).
        //
        // 🔒 LOCK DISCIPLINE: the Vacant arm used to run ColSegmentStore::create
        // (directory + file I/O) while HOLDING the shard write lock via the
        // VacantEntry guard. Any other thread blocked on that shard (iter(),
        // entry(), insert()) stalled for the whole I/O duration — the signature
        // of the intermittent full-suite deadlock (thread stuck in
        // DashMap::_insert with every other thread idle). Create the store
        // OUTSIDE any map lock, then race-insert via entry(): losers drop their
        // fresh store and reuse the winner's.
        if let Some(store) = self.get_col_segment_store(table_name) {
            return Ok(store);
        }
        // 🔑 方案 E (v0.15): TimeSeries tables are served by the unified
        // ColSegmentStore like every other table — same write/read/recovery
        // path. Legacy .mcdb data is migrated at open (core.rs).
        // Create OUTSIDE any map lock (directory + file I/O). Holding the
        // shard write lock across I/O stalled every other thread touching
        // this map — the signature of the intermittent suite-wide deadlock.
        // 🔑 P2: pass the shared global manifest + this table's registry id.
        let table_id = self
            .table_registry
            .get_table_id(table_name)
            .unwrap_or(crate::storage::col_segment::LOCAL_TABLE_ID);
        // 🔴 调用方没给列类型（查询路径上的"行数探测"传 `&[]`）时按表在注册表里的
        // schema 取。此前照空建存储: 空表上先跑一次 `ORDER BY emb <-> … LIMIT k` 就
        // 建出了一个没有列的存储，之后的 INSERT 全部落进它 —— 写缓冲按存储的列逐列
        // 追加，一列都没有，各列的值当场丢掉。读回整行 NULL、`UPDATE` 报
        // "Column 'id' cannot be null"，CHECKPOINT / 重开之后依然如此。
        let mut col_types = col_types.to_vec();
        if col_types.is_empty() {
            if let Ok(schema) = self.table_registry.get_table(table_name) {
                if !schema.col_types().is_empty() {
                    col_types = schema.col_types().to_vec();
                }
            }
        }
        let store = crate::storage::col_segment::ColSegmentStore::create(
            &self.path,
            table_name,
            col_types,
            Some((self.col_manifest.clone(), table_id)),
        )?;
        // 🚀 compact_storage: 从 DBConfig 继承到 store
        store.set_compact_storage(self.compact_storage);
        // col_cache 字节预算同样从 DBConfig 继承（None = 存储层默认 64MB）。
        store.set_col_cache_budget(
            self.col_cache_budget_mb
                .map(|mb| mb.saturating_mul(1024 * 1024))
                .unwrap_or(crate::storage::col_segment::DEFAULT_COL_CACHE_BUDGET_BYTES),
        );
        // 解码 VECTOR 列的独立预算（edge/robotics/embodied preset 会调小，
        // 否则向量 top-k 可把 RSS 顶破边缘设备的内存上限）。
        store.set_vector_cache_budget(
            self.vector_cache_budget_mb
                .map(|mb| mb.saturating_mul(1024 * 1024))
                .unwrap_or(crate::storage::col_segment::DEFAULT_VECTOR_COL_CACHE_BUDGET_BYTES),
        );
        // 🔴 0.18.8: the table's row counter, if it has one by now, follows a
        // damaged segment out of the table (see `ColSegmentStore::drop_segment`).
        let counter = self
            .table_row_count
            .get(table_name)
            .map(|c| std::sync::Arc::clone(c.value()));
        if let Some(counter) = counter {
            store.attach_row_counter(counter);
        }
        // Race-safe publish: winner inserts, loser reuses the winner's store.
        use dashmap::mapref::entry::Entry;
        let store = match self.col_segment_stores.entry(table_name.to_string()) {
            Entry::Vacant(v) => {
                // 🔖 Install the dataset-GC filter on fresh stores: pinned
                // segment ids (COMMIT DATASET) survive compaction GC.
                let refs = self.dataset_refs.clone();
                let tname = table_name.to_string();
                store.set_gc_filter(std::sync::Arc::new(move |id: u64| {
                    refs.get(&tname).is_some_and(|set| set.contains(&id))
                }));
                v.insert(store.clone());
                store
            }
            Entry::Occupied(o) => {
                let st = o.get().clone();
                // 🔖 Stores constructed on the open path never saw the
                // dataset-filter install — backfill it here (idempotent).
                if !st.gc_filter_installed() {
                    let refs = self.dataset_refs.clone();
                    let tname = table_name.to_string();
                    st.set_gc_filter(std::sync::Arc::new(move |id: u64| {
                        refs.get(&tname).is_some_and(|set| set.contains(&id))
                    }));
                }
                st
            }
        };
        // Budget choke point: every statement that touches a col-segment table
        // funnels through here, so trim here covers query paths that never call
        // release_pages_only (aggregates, GROUP BY early returns, api redirect).
        // Caches filled by the PREVIOUS query are dropped once over budget, so
        // sustained RSS stays flat as data grows. Cost: N atomic loads.
        let cleared = store.trim_col_cache_to_budget();
        // A large trim means we are in the over-budget regime where every scan
        // re-decodes whole columns: the freed dirty pages would otherwise sit
        // in allocator arenas (macOS has no jemalloc background thread, and
        // decay only fires on allocation activity in the SAME arena). Purging
        // here converges RSS to the live set. Gated at 4MB so small tables
        // and steady-state workloads pay nothing.
        if cleared >= 4 * 1024 * 1024 {
            crate::purge_memory_to_os();
        }
        Ok(store)
    }

    /// Read-only accessor for ColSegmentStore — no String allocation, no entry
    /// creation. Used by the point-query fast path where the store always exists
    /// (the table was queried via execute(), which implies it was created).
    /// Returns None if no store exists yet (caller falls back to full path).
    pub fn get_col_segment_store(
        &self,
        table_name: &str,
    ) -> Option<Arc<crate::storage::col_segment::ColSegmentStore>> {
        // DashMap::get borrows the key (no String alloc) and returns a guard.
        // Clone the Arc under the guard, then release. ~10x cheaper than entry().
        self.col_segment_stores
            .get(table_name)
            .map(|r| Arc::clone(r.value()))
    }

    /// Whether this table has an active ColSegmentStore (new multi-segment path).
    pub fn has_col_segment_store(&self, table_name: &str) -> bool {
        self.col_segment_stores.contains_key(table_name)
    }

    /// 🆕 S9: 让只认"一个 SSTable = 整张表"的旧读路径（legacy aggregate / GROUP BY /
    /// DISTINCT / Top-K）能看到一张 ColSegmentStore 表: 表里只有一段时, 把这一段的
    /// SSTable 放进 `columnar_sstables`（共用同一个 Arc, 不拷贝）。
    ///
    /// 🔴 0.18.7: 表里有不止一段时**不再合并**。此前这里 `while segment_count() >= 2 {
    /// force_compact_all() }` —— 于是任何一条走到旧读路径的语句（表达式聚合
    /// `SUM(v * 2)`、`COUNT(DISTINCT …)`、JOIN、带子查询的 DML、建向量索引）都可能
    /// 把整张表重写一遍: 实测这样的语句 10 万行 0.17–0.46 s、100 万行 3.9–6.6 s（含语句
    /// 本身）。现在多段的表摘掉
    /// `columnar_sstables` 里的条目 —— 旧读路径见到没有条目就各自回退到按段读的
    /// 通用路径（它们都先查 `contains_key`）。表只有一段时这些快路径照旧。
    /// 整表合并留给显式的回收点（`VACUUM`）和 checkpoint（`compact_for_checkpoint`）。
    pub fn sync_col_segment_to_sstables(&self, table_name: &str) {
        // 🔒 Clone the Arc out of the guard immediately — the old code held the
        // DashMap read Ref across flush_buffer/force_compact_all (heavy I/O),
        // blocking any writer on this shard for the whole compaction.
        let store = match self.get_col_segment_store(table_name) {
            Some(s) => s,
            None => return,
        };
        // 还没落盘的写入先落盘（cheap delta write）; 段数达到阈值时按
        // prepare_for_query 的既有策略整理（尾巴小就只并尾巴）。
        let _ = store.prepare_for_query();
        if store.segment_count() != 1 {
            // 零段（空表）: 旧条目已经不代表这张表; 多段: 没有可以放进去的"整张表"。
            self.columnar_sstables.remove(table_name);
            return;
        }
        if let Some(sst) = store.latest_segment_sst() {
            self.columnar_sstables.insert(table_name.to_string(), sst);
        }
    }

    /// Finalize unflushed columnar write buffer for a table.
    /// Converts accumulated INSERT data to a columnar SSTable file.
    /// Safe: only removes from write buffer AFTER successful finalization.
    pub fn finalize_columnar_buffer(&self, table_name: &str) {
        // S9: for tables on the ColSegmentStore path, just flush the store's
        // in-memory buffer (cheap delta write). The legacy single-SSTable merge
        // below is skipped — it was the full-table-rewrite regression source.
        if self.col_segment_stores.contains_key(table_name) {
            if let Some(store) = self.col_segment_stores.get(table_name) {
                let _ = store.flush_buffer();
            }
            return;
        }
        if let Some(builder_arc) = self.columnar_write_bufs.get(table_name) {
            let (path, num_rows) = {
                let guard = builder_arc.value().lock();
                (guard.path.clone(), guard.num_rows)
            };
            if num_rows == 0 {
                return;
            }

            // MERGE: read existing SSTable rows into the builder so finalize
            // produces a complete file, not just the buffer's delta.
            // Buffer entries override SSTable entries (higher timestamp = newer).
            if let Some(old_sst) = self.columnar_sstables.get(table_name) {
                let col_types: Vec<crate::types::ColumnType> = old_sst
                    .column_tags
                    .iter()
                    .map(|t| t.to_column_type())
                    .collect();
                let mut guard = builder_arc.value().lock();
                let _ = old_sst.load_all_timestamps();
                let _ = old_sst.load_full_keys();
                for i in 0..old_sst.num_rows {
                    if old_sst.row_map.is_deleted(i) {
                        continue;
                    }
                    let k = old_sst.row_map.key(i);
                    // Skip if buffer already has a newer entry for this key
                    if guard.check_key(k).is_some() {
                        continue;
                    }
                    let ts = old_sst.row_map.timestamp_loaded(i);
                    if let Some(row) = old_sst.get_row(k, &col_types) {
                        let _ = guard.add_values(k, ts, false, &row);
                    }
                }
            }

            let result = builder_arc.value().lock().finish_and_reset();
            match result {
                Ok(()) => {
                    if let Ok(col_sst) = crate::storage::lsm::columnar::ColumnarSSTable::open(&path)
                    {
                        self.columnar_sstables
                            .insert(table_name.to_string(), Arc::new(col_sst));
                    }
                }
                Err(e) => {
                    debug_log!(
                        "[columnar] Finalize failed for '{}': {:?} — data preserved",
                        table_name,
                        e
                    );
                }
            }
        }
    }

    /// Scan from a columnar SSTable, yielding rows one at a time via iterator.
    /// Much faster than row-based scan + uses O(columns) memory instead of O(rows).
    pub fn scan_columnar_sstable_streaming(
        &self,
        table_name: &str,
        col_types: &[crate::types::ColumnType],
    ) -> Result<ColumnarScanIterator> {
        // Finalize with merge: combines write buffer + existing SSTable.
        // Safe now: merge reads old SSTable rows before overwriting.
        self.finalize_columnar_buffer(table_name);

        let col_sst = match self.columnar_sstables.get(table_name) {
            Some(sst) => sst.clone(),
            None => {
                return Err(StorageError::InvalidData(format!(
                    "No columnar SSTable for table '{}'",
                    table_name
                )))
            }
        };

        let num_cols = col_types.len();
        let mut segments: Vec<ColumnarSegment> = Vec::with_capacity(num_cols);
        for col_idx in 0..num_cols {
            segments.push(build_column_segment(&col_sst, col_idx, col_sst.num_rows)?);
        }

        Ok(ColumnarScanIterator {
            row_map: col_sst.row_map.clone(),
            segments,
            col_types: col_types.to_vec(),
            current_idx: 0,
            num_rows: col_sst.num_rows,
            match_filter: None,
        })
    }

    /// Streaming columnar scan with column projection — only reads the specified
    /// column positions. For SELECT id, amount, only 2/4 segments are loaded.
    pub fn scan_columnar_sstable_projection(
        &self,
        table_name: &str,
        col_types: &[crate::types::ColumnType],
        col_positions: &[usize],
    ) -> Result<ColumnarScanIterator> {
        let col_sst = match self.columnar_sstables.get(table_name) {
            Some(sst) => sst.clone(),
            None => {
                return Err(StorageError::InvalidData(format!(
                    "No columnar SSTable for table '{}'",
                    table_name
                )))
            }
        };

        // Build mapping: output position → segment index in SSTable
        let mut segments: Vec<(usize, ColumnarSegment)> = Vec::with_capacity(col_positions.len());
        for &col_idx in col_positions {
            // 🚨 Guard: a column added via ALTER TABLE ADD COLUMN won't be
            // present in an SSTable written before the ALTER (column_tags is
            // shorter). Indexing directly would panic; reading via read_text/
            // read_fixed would OOB column_index. Emit an all-NULL segment.
            let seg = match col_sst.column_tags.get(col_idx) {
                Some(t) if t.is_fixed() => {
                    ColumnarSegment::Fixed(col_sst.read_fixed_i64_lenient(col_idx)?)
                }
                Some(_) => ColumnarSegment::Text(col_sst.read_text(col_idx)?),
                None => ColumnarSegment::null_for(col_sst.num_rows),
            };
            segments.push((col_idx, seg));
        }

        Ok(ColumnarScanIterator {
            row_map: col_sst.row_map.clone(),
            segments: segments.into_iter().map(|(_, s)| s).collect(),
            col_types: col_positions
                .iter()
                .map(|&i| col_types[i].clone())
                .collect(),
            current_idx: 0,
            num_rows: col_sst.num_rows,
            match_filter: None,
        })
    }

    /// Streaming columnar scan with equality filter on one column.
    /// Only rows matching filter_col = filter_value are yielded.
    /// For WHERE region = 'US' (100K/300K), this saves decoding 200K rows.
    pub fn scan_columnar_sstable_filtered(
        &self,
        table_name: &str,
        col_types: &[crate::types::ColumnType],
        filter_col: usize,
        filter_value: &crate::types::Value,
    ) -> Result<ColumnarScanIterator> {
        let col_sst = match self.columnar_sstables.get(table_name) {
            Some(sst) => sst.clone(),
            None => return Err(StorageError::InvalidData("No columnar SSTable".into())),
        };

        let num_cols = col_types.len();
        let mut segments: Vec<ColumnarSegment> = Vec::with_capacity(num_cols);
        for col_idx in 0..num_cols {
            segments.push(build_column_segment(&col_sst, col_idx, col_sst.num_rows)?);
        }

        // Find matching row indices by scanning the filter column
        let mut match_indices: Vec<usize> = Vec::new();
        // Boolean columns store 1 byte/row; get_i64/get_f64 would slice 8 bytes
        // and panic. Route bool columns through get_bool, comparing against the
        // integer/bool literal's truthiness (TRUE↔non-zero).
        let filter_is_bool = matches!(
            col_types.get(filter_col),
            Some(crate::types::ColumnType::Boolean)
        );
        for row_idx in 0..col_sst.num_rows {
            if col_sst.row_map.is_deleted(row_idx) {
                continue;
            }
            let matches = match &segments[filter_col] {
                ColumnarSegment::Fixed(f) => match filter_value {
                    crate::types::Value::Integer(iv) => {
                        if filter_is_bool {
                            f.get_bool(row_idx) == Some(*iv != 0)
                        } else {
                            f.get_i64(row_idx) == Some(*iv)
                        }
                    }
                    crate::types::Value::Bool(bv) => {
                        if filter_is_bool {
                            f.get_bool(row_idx) == Some(*bv)
                        } else {
                            f.get_i64(row_idx) == Some(if *bv { 1 } else { 0 })
                        }
                    }
                    crate::types::Value::Float(fv) => {
                        if filter_is_bool {
                            false
                        } else {
                            (f.get_f64(row_idx).unwrap_or(f64::NAN) - fv).abs() < f64::EPSILON
                        }
                    }
                    _ => false,
                },
                ColumnarSegment::Text(t) => match filter_value {
                    crate::types::Value::Text(tv) => t.get_str(row_idx) == Some(tv.as_str()),
                    _ => false,
                },
                // Vector/Spatial columns aren't supported as filter columns
                // here; the caller routes such queries through a different path.
                ColumnarSegment::Vector(_) | ColumnarSegment::Spatial(_) => false,
                // ALTER-added column on a pre-ALTER SSTable: all NULL → never
                // matches a non-NULL filter value.
                ColumnarSegment::AllNull => false,
            };
            if matches {
                match_indices.push(row_idx);
            }
        }

        Ok(ColumnarScanIterator {
            row_map: col_sst.row_map.clone(),
            segments,
            col_types: col_types.to_vec(),
            current_idx: 0,
            num_rows: col_sst.num_rows,
            match_filter: Some(match_indices),
        })
    }

    /// Streaming columnar scan with text prefix filter (LIKE 'prefix%').
    /// Only rows where the text column starts with `prefix` are yielded.
    pub fn scan_columnar_sstable_prefix(
        &self,
        table_name: &str,
        col_types: &[crate::types::ColumnType],
        filter_col: usize,
        prefix: &str,
    ) -> Result<ColumnarScanIterator> {
        let col_sst = match self.columnar_sstables.get(table_name) {
            Some(sst) => sst.clone(),
            None => return Err(StorageError::InvalidData("No columnar SSTable".into())),
        };

        let num_cols = col_types.len();
        let mut segments: Vec<ColumnarSegment> = Vec::with_capacity(num_cols);
        for col_idx in 0..num_cols {
            segments.push(build_column_segment(&col_sst, col_idx, col_sst.num_rows)?);
        }

        // Find rows where text column starts with prefix
        let mut match_indices: Vec<usize> = Vec::new();
        if let ColumnarSegment::Text(ref text_seg) = segments[filter_col] {
            for row_idx in 0..col_sst.num_rows {
                if col_sst.row_map.is_deleted(row_idx) {
                    continue;
                }
                if let Some(s) = text_seg.get_str(row_idx) {
                    if s.starts_with(prefix) {
                        match_indices.push(row_idx);
                    }
                }
            }
        }

        Ok(ColumnarScanIterator {
            row_map: col_sst.row_map.clone(),
            segments,
            col_types: col_types.to_vec(),
            current_idx: 0,
            num_rows: col_sst.num_rows,
            match_filter: Some(match_indices),
        })
    }

    /// Columnar Top-K: find indices of top K rows by a column value.
    /// Returns (row_indices, values) for the top K, without materializing rows.
    pub fn scan_columnar_sstable_topk(
        &self,
        table_name: &str,
        sort_col: usize,
        k: usize,
        ascending: bool,
    ) -> Result<(Vec<usize>, Vec<crate::types::Value>)> {
        let col_sst = match self.columnar_sstables.get(table_name) {
            Some(sst) => sst.clone(),
            None => return Err(StorageError::InvalidData("No columnar SSTable".into())),
        };
        use std::cmp::Reverse;
        use std::collections::BinaryHeap;

        if col_sst.column_tags[sort_col].is_fixed() {
            let seg = col_sst.read_fixed_i64_lenient(sort_col)?;
            if ascending {
                let mut heap: BinaryHeap<(OrderedF64, usize)> = BinaryHeap::with_capacity(k + 1);
                for i in 0..col_sst.num_rows {
                    if col_sst.row_map.is_deleted(i) {
                        continue;
                    }
                    if let Some(v) = seg.get_f64(i) {
                        heap.push((OrderedF64(v), i));
                        if heap.len() > k {
                            heap.pop();
                        }
                    }
                }
                let mut res: Vec<(OrderedF64, usize)> = heap.into_vec();
                res.sort_by_key(|(v, _)| *v);
                res.truncate(k);
                let indices: Vec<usize> = res.iter().map(|(_, i)| *i).collect();
                let vals: Vec<crate::types::Value> = res
                    .iter()
                    .map(|(v, _)| crate::types::Value::Float(v.0))
                    .collect();
                Ok((indices, vals))
            } else {
                let mut heap: BinaryHeap<Reverse<(OrderedF64, usize)>> =
                    BinaryHeap::with_capacity(k + 1);
                for i in 0..col_sst.num_rows {
                    if col_sst.row_map.is_deleted(i) {
                        continue;
                    }
                    if let Some(v) = seg.get_f64(i) {
                        heap.push(Reverse((OrderedF64(v), i)));
                        if heap.len() > k {
                            heap.pop();
                        }
                    }
                }
                let mut res: Vec<Reverse<(OrderedF64, usize)>> = heap.into_vec();
                res.sort_by_key(|r| std::cmp::Reverse(r.0 .0));
                res.truncate(k);
                let indices: Vec<usize> = res.iter().map(|r| r.0 .1).collect();
                let vals: Vec<crate::types::Value> = res
                    .iter()
                    .map(|r| crate::types::Value::Float(r.0 .0 .0))
                    .collect();
                Ok((indices, vals))
            }
        } else {
            // Text sort column
            let seg = col_sst.read_text(sort_col)?;
            if ascending {
                let mut heap: BinaryHeap<(String, usize)> = BinaryHeap::with_capacity(k + 1);
                for i in 0..col_sst.num_rows {
                    if col_sst.row_map.is_deleted(i) {
                        continue;
                    }
                    if let Some(s) = seg.get_str(i) {
                        heap.push((s.to_string(), i));
                        if heap.len() > k {
                            heap.pop();
                        }
                    }
                }
                let mut res: Vec<(String, usize)> = heap.into_vec();
                res.sort_by(|a, b| a.0.cmp(&b.0));
                res.truncate(k);
                let indices: Vec<usize> = res.iter().map(|(_, i)| *i).collect();
                let vals: Vec<crate::types::Value> = res
                    .iter()
                    .map(|(s, _)| {
                        crate::types::Value::Text(crate::types::ArcString(std::sync::Arc::from(
                            s.as_str(),
                        )))
                    })
                    .collect();
                Ok((indices, vals))
            } else {
                let mut heap: BinaryHeap<Reverse<(String, usize)>> =
                    BinaryHeap::with_capacity(k + 1);
                for i in 0..col_sst.num_rows {
                    if col_sst.row_map.is_deleted(i) {
                        continue;
                    }
                    if let Some(s) = seg.get_str(i) {
                        heap.push(Reverse((s.to_string(), i)));
                        if heap.len() > k {
                            heap.pop();
                        }
                    }
                }
                let mut res: Vec<Reverse<(String, usize)>> = heap.into_vec();
                res.sort_by(|a, b| b.0 .0.cmp(&a.0 .0));
                res.truncate(k);
                let indices: Vec<usize> = res.iter().map(|r| r.0 .1).collect();
                let vals: Vec<crate::types::Value> = res
                    .iter()
                    .map(|r| {
                        crate::types::Value::Text(crate::types::ArcString(std::sync::Arc::from(
                            r.0 .0.as_str(),
                        )))
                    })
                    .collect();
                Ok((indices, vals))
            }
        }
    }
} // impl MoteDB

/// OrderedF64: f64 wrapper with total ordering for BinaryHeap.
/// NaN sorts last (largest) so it's popped first from a max-heap.
#[derive(Clone, Copy, PartialEq)]
struct OrderedF64(f64);

impl Eq for OrderedF64 {}
impl PartialOrd for OrderedF64 {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for OrderedF64 {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self.0.is_nan(), other.0.is_nan()) {
            (true, true) => std::cmp::Ordering::Equal,
            (true, false) => std::cmp::Ordering::Greater,
            (false, true) => std::cmp::Ordering::Less,
            (false, false) => self
                .0
                .partial_cmp(&other.0)
                .unwrap_or(std::cmp::Ordering::Equal),
        }
    }
}

impl MoteDB {
    /// Fetch specific rows by index from a columnar SSTable.
    /// Used after top-K or filter to materialize only the winning rows.
    pub fn scan_columnar_sstable_rows(
        &self,
        table_name: &str,
        col_types: &[crate::types::ColumnType],
        indices: &[usize],
    ) -> Result<Vec<Vec<Value>>> {
        let iter = self.scan_columnar_sstable_streaming(table_name, col_types)?;
        let mut rows = Vec::with_capacity(indices.len());
        for &idx in indices {
            rows.push(iter.build_row(idx));
        }
        Ok(rows)
    }

    /// Batch version: collect all rows (used when materialization is needed).
    pub fn scan_columnar_sstable(
        &self,
        table_name: &str,
        col_types: &[crate::types::ColumnType],
    ) -> Result<Vec<Vec<Value>>> {
        let iter = self.scan_columnar_sstable_streaming(table_name, col_types)?;
        let mut rows = Vec::with_capacity(iter.num_rows);
        for row in iter {
            rows.push(row);
        }
        Ok(rows)
    }

    /// Get approximate row count for a table (fast estimation)
    ///
    /// Uses LSM storage statistics to estimate row count without full scan.
    /// Useful for query optimization (e.g., index selectivity calculation).
    ///
    /// # Performance
    /// - Full scan: O(n) - 300ms for 300K rows
    /// - Estimation: O(1) - <1ms (reads metadata only)
    ///
    /// # Accuracy
    /// - ±5% error rate (due to tombstones and MemTable)
    /// - Accurate enough for query planning
    ///
    /// # Example
    /// ```ignore
    /// let count = db.estimate_table_row_count("users")?;
    /// // count ≈ 100,000 (actual: 95,000-105,000)
    /// ```
    pub fn estimate_table_row_count(&self, table_name: &str) -> Result<usize> {
        // Validate table exists
        let _schema = self.table_registry.get_table(table_name)?;

        // Use LSM metadata to estimate count
        let table_prefix = self.compute_table_prefix(table_name);
        let start_key = table_prefix << 32;
        let end_key = (table_prefix + 1) << 32;

        // Count SSTable entries (fast - reads metadata only)
        let sst_count = self
            .lsm_engine
            .estimate_key_count_in_range(start_key, end_key)?;

        // MemTable typically contains 1-5% of data, add 5% buffer for safety
        let estimated_total = (sst_count as f64 * 1.05) as usize;

        Ok(estimated_total)
    }

    /// Fast row count from atomic counter (O(1), may be approximate)
    pub fn fast_row_count(&self, table_name: &str) -> Option<u64> {
        self.table_row_count
            .get(table_name)
            .map(|c| c.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// 🚀 PHASE B.2: Scan table rows with partial deserialization
    ///
    /// Only deserializes the columns specified in `col_positions`, skipping others.
    /// Uses a reusable output buffer to avoid per-row allocations.
    ///
    /// ## Performance
    /// - SELECT 2/10 columns: 5x faster (400µs → 80µs)
    /// - SELECT 5/10 columns: 2x faster (400µs → 200µs)
    /// - SELECT * : fallback to full deserialization
    pub fn scan_table_rows_partial(
        &self,
        table_name: &str,
        col_positions: &[usize],
    ) -> Result<TableRowPartialIterator> {
        ensure_open!(self);
        let schema = self.table_registry.get_table(table_name)?;
        let col_types = schema.col_types();
        let fixed_count = crate::storage::row_format::compute_fixed_count(col_types);

        let table_prefix = self.compute_table_prefix(table_name);
        let start_key = table_prefix << 32;
        let end_key = (table_prefix + 1) << 32;

        let lsm_iter = self.lsm_engine.scan_range_streaming(start_key, end_key)?;

        Ok(TableRowPartialIterator {
            lsm_iter,
            col_types: col_types.to_vec(),
            fixed_count,
            col_positions: col_positions.to_vec(),
            out_buf: Vec::new(),
        })
    }

    // ==================== Batch Operations ====================

    /// Batch insert rows to a specific table with incremental index updates
    ///
    /// **NOTE**: This method updates indexes incrementally for each row, ensuring consistency
    /// even for small datasets (< 500 rows) that don't trigger batch index building.
    ///
    /// # Example
    /// ```ignore
    /// let rows = vec![
    ///     vec![Value::Integer(1), Value::Text("Alice".into())],
    ///     vec![Value::Integer(2), Value::Text("Bob".into())],
    /// ];
    /// let row_ids = db.batch_insert_rows_to_table("users", rows)?;
    /// ```ignore
    pub fn batch_insert_rows_to_table(
        &self,
        table_name: &str,
        mut rows: Vec<Row>,
    ) -> Result<Vec<RowId>> {
        ensure_open!(self);
        if rows.is_empty() {
            return Ok(Vec::new());
        }

        // 1. Get table schema
        let schema = self.table_registry.get_table(table_name)?;

        // 🔴 0.18.8: before the WAL records and the primary-key reservations below.
        self.refuse_writes_to_table(table_name)?;

        // 🚀 Fast path: AUTO_INCREMENT tables with columnar storage skip per-row
        // validation, WAL clone overhead, and mmap page release. This is the
        // hot path for bulk INSERT benchmarks — ~3x faster than the full path.
        let auto_inc = schema.is_primary_key_auto_increment();
        // 🔑 Only when NO row carries an explicit PK value. The full path
        // honors explicit AUTO_INCREMENT PKs (value becomes the row id, counter
        // bumps past it, uniqueness enforced); the fast path assigns counter
        // ids — taking it with explicit PKs silently discarded them (a
        // divergence between the two paths, data-affecting).
        // 1.5 🔖 Coerce literal forms to schema types + pad short rows to the
        // schema width (DEFAULT/NULL for trailing columns) — BEFORE the
        // fast-path gates. The ≥100-row fast paths skip the slow path's
        // coerce+validate section; without this, a short row at row 100 got
        // NULLs where rows 1..99 got DEFAULTs (P3: same input, different
        // result at exactly the batch-size threshold).
        for row in rows.iter_mut() {
            Self::coerce_row_to_schema(&schema, row);
        }
        // 🔴 0.18.8: an integer primary key the table cannot store by key (see
        // `pk_key`) — the whole batch, before anything is written.
        crate::database::pk_key::check_rows(table_name, &schema, &rows)?;
        // 🔴 0.18.8: … nor one whose place is taken (see `batch_primary_keys_taken`).
        if let Some(e) = self.batch_primary_keys_taken(table_name, &schema, &rows)? {
            return Err(e);
        }

        let has_explicit_pk = schema
            .primary_key()
            .and_then(|pk| schema.get_column(pk))
            .map(|c| c.position)
            .is_some_and(|p| {
                rows.iter()
                    .any(|r| !matches!(r.get(p), None | Some(Value::Null)))
            });
        // Only use fast_batch_insert for large batches with ColSegmentStore.
        // Single-row inserts go through the normal path (WAL + index updates).
        if auto_inc && !has_explicit_pk && rows.len() >= 100 {
            return self.fast_batch_insert(table_name, rows, &schema);
        }
        // 🚀 显式整型 PK 大批快路径: row_id = PK 值 (慢路径同语义), 批内+
        // 存量唯一性经 pk_lookup, 免整行 clone 进 WAL 与逐行 validate —
        // auto-inc 快路径的全部节省。PK 负值/超 2^31 → 慢路径 (row_id 映射
        // 复杂); TEXT PK → 慢路径。
        let explicit_pk_fast = schema
            .primary_key()
            .and_then(|pk| schema.get_column(pk))
            .map(|c| c.position)
            .is_some_and(|p| {
                rows.len() >= 100
                    && self.pk_lookup.get(table_name).is_some()
                    && rows.iter().all(|r| {
                        matches!(r.get(p), Some(Value::Integer(v)) if (0..0x8000_0000i64).contains(v))
                    })
            });
        if explicit_pk_fast {
            return self.fast_batch_insert_explicit(table_name, rows, &schema);
        }

        // 2. Validate all rows (coercion+padding already ran above, ahead of
        // the fast-path gates)
        for (idx, row) in rows.iter().enumerate() {
            schema.validate_row(row).map_err(|e| {
                StorageError::InvalidData(format!(
                    "Row {} validation failed for table '{}': {}",
                    idx, table_name, e
                ))
            })?;
        }

        // 2.4b 🔑 TIMESTAMP 列的 Integer 强转: SQL 插入路径在求值层已把
        // 整数 micros 包成 Value::Timestamp, 直通批量路径 (insert_arrays)
        // 传的是裸 Integer — 不转的话按 Timestamp 变体编码落 0
        // (读回全 0, insert_arrays ts 对拍抓出)。
        for row in rows.iter_mut() {
            for (i, ct) in schema.col_types().iter().enumerate() {
                if matches!(ct, crate::types::ColumnType::Timestamp) {
                    if let Some(crate::types::Value::Integer(m)) = row.get(i) {
                        row[i] = crate::types::Value::Timestamp(
                            crate::types::Timestamp::from_micros(*m),
                        );
                    }
                }
            }
        }

        // 2.5 Check primary key uniqueness for non-AUTO_INCREMENT tables.
        // 🔑 Track reserved PKs so we can roll them back if validation (step 3)
        // fails — otherwise a failed batch leaves phantom PK entries in the
        // cache, blocking future inserts with the same PK.
        let mut reserved_pks: Vec<crate::database::pk_cache::PkKey> = Vec::new();
        let rollback_reserved = |reserved: &[crate::database::pk_cache::PkKey]| {
            if let Some(lookup) = self.pk_lookup.get(table_name) {
                for pk in reserved {
                    // Only remove placeholder entries (row_id 0) we inserted;
                    // a concurrent real insert may have replaced one.
                    if lookup.get_pk(pk) == Some(0) {
                        lookup.remove_pk(pk);
                    }
                }
            }
        };
        // 🔑 AUTO_INCREMENT tables DO check uniqueness when the caller
        // supplies an explicit PK value (`INSERT INTO t (id, …) VALUES (1, …)`).
        // The old blanket `!is_auto_increment` gate let duplicates through —
        // two rows claimed the same PK and the counter kept ticking past it.
        // NULL at the PK position means "auto-assign" (column omitted or
        // explicit NULL) and is exempt here.
        // 🔴 0.18.8: a primary key the table is not stored under is checked
        // through a column index on the key column (`pk_key::indexed_pk_position`).
        let indexed_pk = crate::database::pk_key::indexed_pk_position(&schema).is_some();
        if !schema.is_primary_key_auto_increment()
            || rows.iter().any(|row| {
                schema
                    .primary_key()
                    .and_then(|n| schema.get_column(n))
                    .and_then(|c| row.get(c.position))
                    .map(|v| !matches!(v, Value::Null))
                    .unwrap_or(false)
            })
        {
            if let Some(pk_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    let mut batch_pks: HashSet<crate::database::pk_cache::PkKey> =
                        HashSet::with_capacity(rows.len());
                    for (idx, row) in rows.iter().enumerate() {
                        if let Some(pk_value) = row.get(pk_col.position) {
                            // NULL primary key is invalid per SQL standard —
                            // EXCEPT on AUTO_INCREMENT tables, where NULL means
                            // "auto-assign" (and the column may simply have been
                            // omitted).
                            if matches!(pk_value, Value::Null) {
                                if schema.is_primary_key_auto_increment() {
                                    continue;
                                }
                                rollback_reserved(&reserved_pks);
                                return Err(StorageError::InvalidData(format!(
                                    "Batch row {}: NULL primary key is not allowed for table '{}'",
                                    idx, table_name
                                )));
                            }
                            let pk_key = crate::database::pk_cache::PkKey::from_value(pk_value);
                            // Intra-batch duplicate check
                            if !batch_pks.insert(pk_key.clone()) {
                                rollback_reserved(&reserved_pks);
                                return Err(StorageError::InvalidData(format!(
                                    "Batch row {}: duplicate primary key {:?} within batch for table '{}'", idx, pk_value, table_name
                                )));
                            }
                            // Atomic check-and-insert into PK cache.
                            // This reserves the PK key, preventing concurrent inserts
                            // from using the same key (eliminates TOCTOU race).
                            if let Some(lookup) = self.pk_lookup.get(table_name) {
                                match lookup
                                    .insert_if_absent(pk_key.clone(), 0 /* placeholder */)
                                {
                                    Ok(()) => {
                                        reserved_pks.push(pk_key); // track for rollback
                                                                   // 🔴 0.18.8: a miss proves nothing — the cache is
                                                                   // empty after every `open()` and bounded. A key the
                                                                   // table is not stored under was asked of storage
                                                                   // above (`batch_primary_keys_taken`); any other is
                                                                   // asked of the key column's index, as the single-row
                                                                   // path does.
                                        if indexed_pk
                                            && self.primary_key_is_in_store(
                                                table_name, pk_name, pk_value,
                                            )?
                                        {
                                            rollback_reserved(&reserved_pks);
                                            return Err(StorageError::InvalidData(format!(
                                                "Batch row {}: duplicate primary key {:?} for table '{}'",
                                                idx, pk_value, table_name
                                            )));
                                        }
                                    }
                                    Err(_) => {
                                        rollback_reserved(&reserved_pks);
                                        return Err(StorageError::InvalidData(format!(
                                            "Batch row {}: duplicate primary key {:?} for table '{}'", idx, pk_value, table_name
                                        )));
                                    }
                                }
                            } else {
                                // No PK cache — fall back to slow path (column index check)
                                match self.query_by_column(table_name, pk_name, pk_value) {
                                    Ok(found) if !found.is_empty() => {
                                        let mut has_live = false;
                                        for &rid in &found {
                                            if self.get_table_row(table_name, rid)?.is_some() {
                                                has_live = true;
                                                break;
                                            }
                                        }
                                        if has_live {
                                            rollback_reserved(&reserved_pks);
                                            return Err(StorageError::InvalidData(format!(
                                                "Batch row {}: duplicate primary key {:?} for table '{}'", idx, pk_value, table_name
                                            )));
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
            }
        }

        // 3. Batch allocate row IDs
        let mut row_ids = Vec::with_capacity(rows.len());
        let auto_inc = schema.is_primary_key_auto_increment();

        // Ensure all rows have enough slots for AUTO_INCREMENT PK column
        if auto_inc {
            if let Some(pk_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    for row in rows.iter_mut() {
                        while row.len() <= pk_col.position {
                            row.push(Value::Null);
                        }
                    }
                }
            }
        }

        // Pre-validate all rows before allocating IDs (avoid wasting AUTO_INCREMENT IDs on invalid rows)
        {
            for (idx, row) in rows.iter().enumerate() {
                if let Err(e) = schema.validate_row(row) {
                    // 🔑 Roll back reserved PKs — a validation failure must not
                    // leave phantom PK entries (same fix as insert_row_to_table).
                    rollback_reserved(&reserved_pks);
                    return Err(StorageError::InvalidData(format!(
                        "Row {} validation failed for table '{}': {}",
                        idx, table_name, e
                    )));
                }
            }
        }

        // 🚨 Critical: coerce whole-number Floats into Integer/Timestamp columns
        // (same fix as insert_row_to_table — prevents f64 bit pattern corruption).
        {
            let col_types = schema.col_types();
            for row in rows.iter_mut() {
                for (i, ct) in col_types.iter().enumerate() {
                    if matches!(
                        ct,
                        crate::types::ColumnType::Integer | crate::types::ColumnType::Timestamp
                    ) {
                        if let Some(crate::types::Value::Float(f)) = row.get(i) {
                            if f.is_finite()
                                && f.fract() == 0.0
                                && *f < 9223372036854775808.0
                                && *f > -9223372036854775809.0
                            {
                                row[i] = crate::types::Value::Integer(*f as i64);
                            }
                        }
                    }
                }
            }
        }

        if auto_inc {
            // Use per-table AUTO_INCREMENT counter (consistent with insert_row_to_table)
            let counter = {
                self.table_auto_increment
                    .entry(table_name.to_string())
                    .or_insert_with(|| {
                        Arc::new(std::sync::atomic::AtomicI64::new(
                            schema.get_auto_increment_start(),
                        ))
                    })
                    .value()
                    .clone()
            };
            let pk_col = schema.primary_key().and_then(|n| schema.get_column(n));
            // 🔴 0.18.8: the highest key this batch put a row under.
            let mut highest_key: Option<i64> = None;
            // The table's store, once for every row (no row is stored yet).
            let store = self
                .col_segment_stores
                .get(table_name)
                .map(|e| Arc::clone(e.value()));
            // 🔑 An explicit non-NULL PK value IS the row id (and must advance
            // the counter past it — a later auto-assign must not collide with it).
            let explicit_of = |row: &Row| {
                pk_col
                    .and_then(|c| row.get(c.position))
                    .and_then(|v| match v {
                        Value::Integer(i) => Some(*i),
                        _ => None,
                    })
            };
            // 🔴 0.18.8: a statement in which every row takes an automatic id
            // takes them as one range of the counter. A range entirely above
            // the table's highest key is free as it is; any other range (a
            // counter behind the table) is handed out one id at a time, each
            // asked of the store (`next_free_auto_increment_id`) — the range
            // is not given back, another thread may have taken ids beyond it
            // by then. A statement with an explicit key keeps the order of
            // its rows: each is the row id, and moves the counter, in turn.
            let free_range = if rows.iter().all(|row| explicit_of(row).is_none()) {
                let n = rows.len();
                if n == 0 {
                    None
                } else {
                    let start = counter.fetch_add(n as i64, std::sync::atomic::Ordering::Relaxed);
                    (start >= 0
                        && start as u64 + n as u64 <= crate::database::pk_key::KEY_COUNT as u64
                        && store
                            .as_ref()
                            .is_none_or(|s| start as u64 > s.highest_row_id()))
                    .then_some(start)
                }
            } else {
                None
            };
            let mut next_free = free_range;
            for row in rows.iter() {
                let id = match explicit_of(row) {
                    // 🔴 0.18.8: a negative explicit key is the row's key too —
                    // it used to be swapped for the next automatic id.
                    Some(v) => {
                        if v >= 0 {
                            counter.fetch_max(
                                v.saturating_add(1),
                                std::sync::atomic::Ordering::Relaxed,
                            );
                        }
                        v
                    }
                    None => match next_free {
                        Some(id) => {
                            next_free = Some(id + 1);
                            id
                        }
                        None => self.next_free_auto_increment_id(table_name, &counter)?,
                    },
                };
                highest_key = Some(highest_key.map_or(id, |h| h.max(id)));
                row_ids.push(crate::database::pk_key::pk_row_id(id));
            }
            // 🔴 0.18.8: the counter is persisted with the keys this batch put
            // rows under — it is written at checkpoint from the registry,
            // which until now only the single-row paths told.
            if let Some(highest) = highest_key {
                if let Err(e) = self
                    .table_registry
                    .update_auto_increment_counter(table_name, highest)
                {
                    warn_log!(
                        "[MoteDB] Auto-increment counter update failed for {}: {}",
                        table_name,
                        e
                    );
                }
            }
        } else {
            // Non-AUTO_INCREMENT: use PK value as row_id (matching insert_row_to_table).
            // For Integer PKs, this enables O(log N) binary search in ColSegmentStore.
            // 🔑 Negative PK values are mapped to high u32 range (same as insert_row_to_table).
            if let Some(pk_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    if matches!(pk_col.col_type, crate::types::ColumnType::Integer) {
                        for row in rows.iter() {
                            if let Some(Value::Integer(pk_val)) = row.get(pk_col.position) {
                                let rid = if *pk_val >= 0 {
                                    *pk_val as u64
                                } else {
                                    0x8000_0000u64 | (*pk_val as u64 & 0x7FFF_FFFF)
                                };
                                row_ids.push(rid);
                            } else {
                                // Non-integer PK value — fall back to next_row_id.
                                let id = self
                                    .next_row_id
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                row_ids.push(id);
                            }
                        }
                    } else {
                        // Non-Integer PK column — use next_row_id for all.
                        let start_id = self
                            .next_row_id
                            .fetch_add(rows.len() as u64, std::sync::atomic::Ordering::Relaxed);
                        for i in 0..rows.len() {
                            row_ids.push(start_id + i as u64);
                        }
                    }
                } else {
                    let start_id = self
                        .next_row_id
                        .fetch_add(rows.len() as u64, std::sync::atomic::Ordering::Relaxed);
                    for i in 0..rows.len() {
                        row_ids.push(start_id + i as u64);
                    }
                }
            } else {
                let start_id = self
                    .next_row_id
                    .fetch_add(rows.len() as u64, std::sync::atomic::Ordering::Relaxed);
                for i in 0..rows.len() {
                    row_ids.push(start_id + i as u64);
                }
            }
        }

        // 🔴 0.18.8: a row stored under an internal id takes the next of 2^32 — past the
        // last one it took the key of another (see `pk_key`). Said for the whole batch,
        // before anything is written.
        for &id in &row_ids {
            crate::database::pk_key::check_internal_row_id(table_name, id)?;
        }

        // 3.5 Fill AUTO_INCREMENT PK column values in rows
        let mut rows = rows;
        if auto_inc {
            if let Some(pk_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    for (i, row) in rows.iter_mut().enumerate() {
                        while row.len() <= pk_col.position {
                            row.push(Value::Null);
                        }
                        // 🔴 0.18.8: only a row that asked for an automatic id —
                        // one with an explicit key keeps it (a negative key's
                        // row id is not the key).
                        if matches!(row.get(pk_col.position), None | Some(Value::Null)) {
                            row[pk_col.position] = Value::Integer(row_ids[i] as i64);
                        }
                    }
                }
            }
        }

        // 4. Write WAL first (durability guarantee) + columnar buffer (primary storage).
        //    WAL ensures zero data loss on crash; columnar buffer enables fast reads.
        let col_types = schema.col_types();
        let table_id = self.table_registry.get_table_id(table_name).unwrap_or(0) as u64;
        let base_ts = self
            .write_lsn
            .fetch_add(rows.len() as u64, std::sync::atomic::Ordering::Relaxed);

        // Build WAL records (lightweight: no RawRow encoding, just Row values)
        let wal_records: Vec<WALRecord> = rows
            .iter()
            .enumerate()
            .map(|(i, row)| WALRecord::Insert {
                table_name: table_name.to_string(),
                row_id: row_ids[i],
                partition: (self.make_composite_key(table_name, row_ids[i])
                    % self.num_partitions as u64) as PartitionId,
                data: row.clone(),
                txn_id: 0,
            })
            .collect();
        // 🔴 0.18.8: each record under the partition its key routes to, written
        // in parallel and durable together. The whole batch went to partition 0
        // before (one fsync) while a later DELETE / UPDATE of one of these rows
        // went to the row's own partition — replay walks one partition after
        // another, so after a reopen the rows deleted from a multi-row INSERT
        // came back at random (see `WALManager::batch_append_grouped`).
        self.increment_pending_updates();
        self.wal.batch_append_grouped(wal_records)?;

        // 🆕 S9: write ONLY to the multi-segment ColSegmentStore (single-track).
        // The legacy columnar_write_bufs path is bypassed for batch INSERT —
        // eliminating the dual-write overhead (256ms → ~65ms for 60K rows).
        // Queries route to ColSegmentStore via has_col_segment_store().
        {
            let store = self.get_or_create_col_segment_store(table_name, col_types)?;
            let store_rows: Vec<(u64, u64, Row)> = rows
                .iter()
                .enumerate()
                .map(|(i, row)| {
                    let key = (table_id << 32) | (row_ids[i] & 0xFFFFFFFF);
                    (key, base_ts + i as u64, row.clone())
                })
                .collect();
            // 🔴 0.18.8: a batch that fails here gives its reservations back too,
            // not only one that fails validation above.
            if let Err(e) = store.append_rows(&store_rows) {
                rollback_reserved(&reserved_pks);
                return Err(e);
            }
            // Flush periodically to bound the in-memory buffer (memory-aware).
            if store.buffered_bytes() >= 4 * 1024 * 1024 {
                store.flush_buffer()?;
                // Defer compaction to background (keeps INSERT memory <30MB).
                // Segments are folded at the next checkpoint (tail only) and,
                // once there are three or more, by `prepare_for_query` at a
                // query entry — a query never merges a table just to read it.
            }
        }

        // Release segment mmap pages after bulk INSERT to keep RSS low.
        // Pages re-fault on next read access.
        if let Some(store) = self.col_segment_stores.get(table_name) {
            for seg in store.segments_snapshot() {
                seg.clear_all_caches();
                seg.release_pages();
            }
        }

        // Keeps write buffer under ~1.6 MB (10K × 40B × 4 cols) on embedded devices.
        let _old_count = self
            .pending_updates
            .fetch_add(rows.len(), std::sync::atomic::Ordering::Release);

        // 6.5 Update PK cache for non-auto_increment tables
        if !auto_inc {
            if let Some(pk_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    if let Some(lookup) = self.pk_lookup.get(table_name) {
                        for (i, row) in rows.iter().enumerate() {
                            if let Some(pk_value) = row.get(pk_col.position) {
                                lookup.insert(
                                    crate::database::pk_cache::PkKey::from_value(pk_value),
                                    row_ids[i],
                                );
                            }
                        }
                    }
                }
            }
        }

        // 7. Batch update all indexes
        debug_log!(
            "[batch_insert_rows_to_table] Batch updating indexes for {} rows in table '{}'",
            rows.len(),
            table_name
        );

        // 7.1 Collect data for all column indexes, then insert in parallel.
        //     Each column index is independent — no shared state between them.
        //
        //     🔴 0.18.7: 不再因为"表用了列式存储"就整批跳过。那条假设（查询都走列式过滤、
        //     不走 B-tree 索引）在表上建了列索引时不成立: 批量写进去的行永远不进索引, 之后
        //     走索引的查询不报错地少返回行。表上没有列索引时, 下面这个循环本来就什么都不做。
        {
            let prefix_len = table_name.len() + 1;
            let mut column_tasks: Vec<(
                Arc<crate::index::column_value::ColumnValueIndex>,
                Vec<(Value, RowId)>,
                String,
            )> = Vec::new();

            for col_def in &schema.columns {
                let col_name = &col_def.name;

                // Collect column index data
                let mut col_index_key = String::with_capacity(prefix_len + col_name.len());
                col_index_key.push_str(table_name);
                col_index_key.push('.');
                col_index_key.push_str(col_name);
                if let Some(index_ref) = self.column_indexes.get(&col_index_key) {
                    let mut column_data: Vec<(Value, RowId)> = Vec::with_capacity(rows.len());
                    for (row_id, row) in row_ids.iter().zip(rows.iter()) {
                        if let Some(col_value) = row.get(col_def.position) {
                            column_data.push((col_value.clone(), *row_id));
                        }
                    }
                    if !column_data.is_empty() {
                        column_tasks.push((
                            index_ref.value().clone(),
                            column_data,
                            col_index_key.clone(),
                        ));
                    }
                }
            }

            // Parallel insert into column indexes (one thread per index).
            // Each index has its own mem_buffer and BTree — no shared state.
            // 🔴 0.18.7: 更新失败的列索引摘出查询, 直到按表重建成功 —— 行本身已经写进去了
            // （见 `column_index_write_failed`）。此前多线索引那一支连日志都不留, 单线那一支标一个
            // 没有人读的 stale 标志: 批里有一个 NULL 就整批不进索引, 之后走这个索引的查询照常
            // 少返回行。
            let failed: std::sync::Mutex<Vec<(String, crate::StorageError)>> =
                std::sync::Mutex::new(Vec::new());
            if column_tasks.len() > 1 {
                let failed = &failed;
                std::thread::scope(|s| {
                    for (index, data, key) in column_tasks {
                        s.spawn(move || {
                            if let Err(e) = index.batch_insert(data) {
                                failed.lock().unwrap().push((key, e));
                            }
                        });
                    }
                });
            } else {
                for (index, data, key) in column_tasks {
                    if let Err(e) = index.batch_insert(data) {
                        failed.lock().unwrap().push((key, e));
                    }
                }
            }
            let prefix = format!("{table_name}.");
            for (key, e) in failed.into_inner().unwrap() {
                let column = key.strip_prefix(&prefix).unwrap_or(&key).to_string();
                self.column_index_write_failed(table_name, &column, &e);
            }
        }

        // 7.2 Non-column indexes (vector, text, spatial) — shared with
        //     fast_batch_insert so neither path can leave one behind.
        let row_refs: Vec<&Row> = rows.iter().collect();
        self.batch_update_secondary_indexes(table_name, &schema, &row_ids, &row_refs);

        // 8. Timestamp index maintenance (query visibility before flush)
        for (row_id, row) in row_ids.iter().zip(rows.iter()) {
            self.index_row_timestamp(row, *row_id);
        }

        // 9. Update row count for COUNT(*) fast path
        if let Some(counter) = self.table_row_count.get(table_name) {
            use std::sync::atomic::Ordering;
            counter.fetch_add(rows.len() as u64, Ordering::Relaxed);
        }

        // Auto-flush trigger
        let old_count = self
            .pending_updates
            .fetch_add(rows.len(), std::sync::atomic::Ordering::Release);
        if old_count / 2_000 != (old_count + rows.len()) / 2_000 {
            self.request_auto_flush();
        }

        Ok(row_ids)
    }

    /// 🚀 Fast batch INSERT for AUTO_INCREMENT tables.
    ///
    /// Skips: per-row validation, WAL record cloning, mmap page release, PK cache.
    /// Writes directly to ColSegmentStore buffer. ~3x faster than full path.
    /// Durability: ColSegmentStore MANIFEST is fsync'd on flush_buffer().
    fn fast_batch_insert(
        &self,
        table_name: &str,
        rows: Vec<Row>,
        schema: &crate::types::TableSchema,
    ) -> Result<Vec<RowId>> {
        let n = rows.len();
        // Allocate AUTO_INCREMENT IDs atomically (batch).
        let pk_pos = schema
            .primary_key()
            .and_then(|pk| schema.get_column(pk))
            .map(|c| c.position);
        let counter = {
            self.table_auto_increment
                .entry(table_name.to_string())
                .or_insert_with(|| {
                    Arc::new(std::sync::atomic::AtomicI64::new(
                        schema.get_auto_increment_start(),
                    ))
                })
                .value()
                .clone()
        };
        let start_id = counter.fetch_add(n as i64, std::sync::atomic::Ordering::Relaxed);
        // 🔴 0.18.8: the limit is the table's 2^32 keys (see the single-row path).
        if start_id < 0 || start_id as i128 + n as i128 > crate::database::pk_key::KEY_COUNT as i128
        {
            return Err(crate::database::pk_key::auto_increment_exhausted(
                table_name, start_id,
            ));
        }
        // 🔴 0.18.8: a counter that is behind anyway skips the ids in use (see
        // `next_free_auto_increment_id`). The range just taken is walked once;
        // ids found in use are replaced from the counter, so a row of the batch
        // never takes the key of a live row — and no id is taken that no row
        // gets.
        let store = self
            .col_segment_stores
            .get(table_name)
            .map(|e| Arc::clone(e.value()));
        let free = |id: i64| -> Result<bool> {
            match &store {
                Some(s) if id as u64 <= s.highest_row_id() => {
                    Ok(!s.has_live_key(self.make_composite_key(table_name, id as u64))?)
                }
                _ => Ok(true),
            }
        };
        let mut row_ids: Vec<u64> = Vec::with_capacity(n);
        for candidate in start_id..start_id + n as i64 {
            if free(candidate)? {
                row_ids.push(candidate as u64);
            }
        }
        while row_ids.len() < n {
            let id = counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if !(0..crate::database::pk_key::KEY_COUNT).contains(&id) {
                return Err(crate::database::pk_key::auto_increment_exhausted(
                    table_name, id,
                ));
            }
            if free(id)? {
                row_ids.push(id as u64);
            }
        }
        let _ = self
            .table_registry
            .update_auto_increment_counter(table_name, row_ids.last().copied().unwrap_or(0) as i64);
        let mut rows = rows;
        // Fill PK column values in-place (no clone).
        if let Some(pk_pos) = pk_pos {
            for (i, row) in rows.iter_mut().enumerate() {
                while row.len() <= pk_pos {
                    row.push(Value::Null);
                }
                row[pk_pos] = Value::Integer(row_ids[i] as i64);
            }
        }
        self.fast_batch_insert_with_ids(table_name, rows, schema, row_ids)
    }

    /// 🚀 显式整型 PK 大批快路径 (门在 batch_insert_rows_to_table):
    /// row_id = PK 值, 批内+存量唯一性经 pk_lookup (存真实 row_id — 慢路径
    /// 留 0 占位, 这里直接精确), auto-inc 表 counter 越过最大显式 PK
    /// (慢路径 fetch_max 同语义)。
    fn fast_batch_insert_explicit(
        &self,
        table_name: &str,
        rows: Vec<Row>,
        schema: &crate::types::TableSchema,
    ) -> Result<Vec<RowId>> {
        let pk_pos = schema
            .primary_key()
            .and_then(|pk| schema.get_column(pk))
            .map(|c| c.position)
            .expect("gate checked pk presence");
        // 🔴 0.18.8: the table is asked in storage too — the cache this path
        // trusts is empty after every `open()` (see `batch_primary_keys_taken`).
        if let Some(e) = self.batch_primary_keys_taken(table_name, schema, &rows)? {
            return Err(e);
        }
        let row_ids: Vec<u64> = rows
            .iter()
            .map(|r| match r.get(pk_pos) {
                Some(Value::Integer(v)) => *v as u64,
                _ => unreachable!("gate checked integer pks"),
            })
            .collect();
        let lookup = self.pk_lookup.get(table_name).expect("gate checked");
        let mut reserved: Vec<(crate::database::pk_cache::PkKey, u64)> =
            Vec::with_capacity(rows.len());
        for (row, &rid) in rows.iter().zip(row_ids.iter()) {
            let key = crate::database::pk_cache::PkKey::from_value(&row[pk_pos]);
            match lookup.insert_if_absent(key.clone(), rid) {
                Ok(()) => reserved.push((key, rid)),
                Err(_) => {
                    // 精确回滚: 只移除我们存入的 (key → rid) — rid 是本批
                    // 的 PK 值, 不可能与并发插入者的占位混淆。
                    for (pk, r) in &reserved {
                        if lookup.get_pk(pk) == Some(*r) {
                            lookup.remove_pk(pk);
                        }
                    }
                    return Err(StorageError::InvalidData(format!(
                        "Batch duplicate primary key {:?} for table '{}'",
                        &row[pk_pos], table_name
                    )));
                }
            }
        }
        drop(lookup);
        // auto-inc 表带显式 PK: counter 越过最大值 (慢路径 fetch_max 语义)。
        if schema.is_primary_key_auto_increment() {
            let max_id = row_ids.iter().copied().max().unwrap_or(0) as i64;
            if let Some(counter) = self.table_auto_increment.get(table_name) {
                counter.value().fetch_max(
                    max_id.saturating_add(1),
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
        }
        self.fast_batch_insert_with_ids(table_name, rows, schema, row_ids)
    }

    fn fast_batch_insert_with_ids(
        &self,
        table_name: &str,
        mut rows: Vec<Row>,
        schema: &crate::types::TableSchema,
        row_ids: Vec<u64>,
    ) -> Result<Vec<RowId>> {
        let n = rows.len();
        let col_types = schema.col_types();

        // 🚨 Critical: coerce whole-number Floats into Integer/Timestamp columns.
        // fast_batch_insert skips validate_row, so without this a Float(3.0)
        // written to an Integer column corrupts data (f64 bits read back as i64).
        // 🔑 TIMESTAMP 列还需 Integer→Timestamp 强转 (insert_arrays 直通路径
        // 传裸 micros — Timestamp 变体编码, Integer 落 0 读回全 0; fb593a2 在
        // 慢路径修过, 显式 PK 快路径分流转发了同一形状 — 既有 ts 用例抓出)。
        for row in rows.iter_mut() {
            for (i, ct) in col_types.iter().enumerate() {
                if matches!(
                    ct,
                    crate::types::ColumnType::Integer | crate::types::ColumnType::Timestamp
                ) {
                    if let Some(crate::types::Value::Float(f)) = row.get(i) {
                        if f.is_finite()
                            && f.fract() == 0.0
                            && *f < 9223372036854775808.0
                            && *f > -9223372036854775809.0
                        {
                            row[i] = crate::types::Value::Integer(*f as i64);
                        }
                    }
                }
                if matches!(ct, crate::types::ColumnType::Timestamp) {
                    if let Some(crate::types::Value::Integer(m)) = row.get(i) {
                        row[i] = crate::types::Value::Timestamp(
                            crate::types::Timestamp::from_micros(*m),
                        );
                    }
                }
                // 🔖 DATE 同理: Text 'YYYY-MM-DD' / Timestamp → Date(否则
                // 列式 Date writer 的 _ => 0 兜底静默落 0)。
                if matches!(ct, crate::types::ColumnType::Date) {
                    match row.get(i) {
                        Some(crate::types::Value::Text(t)) => {
                            if let Some(d) = crate::types::Date::parse(t.as_str()) {
                                row[i] = crate::types::Value::Date(d);
                            }
                        }
                        Some(crate::types::Value::Integer(m)) => {
                            row[i] =
                                crate::types::Value::Date(crate::types::Date::from_days(*m as i32));
                        }
                        _ => {}
                    }
                }
            }
        }

        // Write directly to ColSegmentStore (skip WAL for edge config).
        let store = self.get_or_create_col_segment_store(table_name, col_types)?;
        let table_id = self.table_registry.get_table_id(table_name).unwrap_or(0) as u64;
        let base_ts = self
            .write_lsn
            .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);

        // Build store rows: (key, timestamp, values).
        // Use Vec::with_capacity + drain to avoid cloning the rows Vec.
        let mut store_rows: Vec<(u64, u64, Row)> = rows
            .into_iter()
            .enumerate()
            .map(|(i, row)| {
                let key = (table_id << 32) | (row_ids[i] & 0xFFFFFFFF);
                (key, base_ts + i as u64, row)
            })
            .collect();
        // 🔑 Ascending key order for the segment builder: its dedup path
        // short-circuits ONLY on already-sorted keys, otherwise it decodes
        // every row of the whole batch and re-adds them (35× slower flush on
        // shuffled executemany: 356K → 9.2K rows/s). Stable sort preserves
        // duplicate-key append order (newest-last wins), and within one
        // base_ts allocation timestamps stay order-consistent with keys.
        store_rows.sort_by_key(|(k, _, _)| *k);
        // 🔑 pending_updates 信号: checkpoint_impl 在 pending==0 且 WAL 空
        // 时整体早退 (什么都不做) — fast path 不写 WAL, 不置位则段永远不
        // 合并 (WAL-less 加载的 auto-checkpoint 同样从不触发)。慢路径在
        // WAL append 前置位; 这里批末置位。
        self.increment_pending_updates();
        // 🔑 耐久性门 (resource bench crash 段的契约: 返回成功的自动提交
        // 写入必须扛住 kill -9): Synchronous/GroupCommit 下 fast path 也要
        // 写 WAL — 免 WAL 的加速只对 NoSync/Periodic (尾部丢失本就是契约)
        // 开放。两个 fast path (自增/显式 PK) 都经此函数, 一处门控。
        let durable = !matches!(
            self.wal.config.durability_level,
            crate::config::DurabilityLevel::NoSync
                | crate::config::DurabilityLevel::Periodic { .. }
        );
        let __ta = std::time::Instant::now();
        store.append_rows(&store_rows)?;

        if durable {
            // 🔑 WAL 消除: 段直写 + manifest fsync 替代 WAL 重放 — 数据只
            // 写一遍 (段文件 temp+fsync+rename 原子发布 + manifest fsync),
            // kill -9 (页缓存可见) 与掉电 (孤儿领养) 都恢复。此前 WAL
            // bincode 序列化+写盘 (100K×384 = 160MB 额外编码与 IO) 是
            // GroupCommit 档加载吞吐的主要差额。每批一段, 段阵由
            // auto-checkpoint 的段计数触发合并 (max_segment_count)。
            store.flush_buffer_durable()?;
        } else if store.buffered_bytes() >= 4 * 1024 * 1024 {
            // Flush periodically to bound memory (same threshold as full path).
            store.flush_buffer()?;
        }
        let __tb = std::time::Instant::now();

        // 🚨 Column index maintenance (BUG: bulk batches never reached the index).
        // fast_batch_insert used to skip this entirely — rows inserted in
        // batches (≥100 rows, AUTO_INCREMENT tables) were permanently absent
        // from every secondary column index. Index-trusting query paths then
        // returned wrong results (COUNT(*) = 0 for values with thousands of
        // matches) and CHECKPOINT did not rebuild the index. Mirror the full
        // batch path's column_tasks → batch_insert logic here.
        let mut column_tasks: Vec<(
            std::sync::Arc<crate::index::column_value::ColumnValueIndex>,
            Vec<(Value, RowId)>,
            String,
        )> = Vec::new();
        let prefix_len = table_name.len() + 1;
        for col_def in &schema.columns {
            let mut col_index_key = String::with_capacity(prefix_len + col_def.name.len());
            col_index_key.push_str(table_name);
            col_index_key.push('.');
            col_index_key.push_str(&col_def.name);
            if let Some(index_ref) = self.column_indexes.get(&col_index_key) {
                let mut column_data: Vec<(Value, RowId)> = Vec::with_capacity(n);
                // 🔴 store_rows was SORTED by key above; zipping it with the
                // unsorted row_ids paired values with the WRONG row ids for
                // any batch whose PKs were not ascending (explicit-PK fast
                // path: `WHERE tag = 'tag0'` returned [] while the row was
                // plainly there). Recover the row_id from the key's low 32
                // bits — the exact value the key was built from.
                for (key, _ts, row) in store_rows.iter() {
                    let row_id = key & 0xFFFF_FFFF;
                    if let Some(col_value) = row.get(col_def.position) {
                        column_data.push((col_value.clone(), row_id));
                    }
                }
                if !column_data.is_empty() {
                    column_tasks.push((index_ref.value().clone(), column_data, col_index_key));
                }
            }
        }
        // 🔴 0.18.7: 更新失败的列索引摘出查询, 直到按表重建成功 —— 行本身已经写进去了
        // （见 `column_index_write_failed`）。此前多线索引那一支连日志都不留, 单线那一支标一个
        // 没有人读的 stale 标志: 批里有一个 NULL 就整批不进索引, 之后走这个索引的查询照常
        // 少返回行。
        let failed: std::sync::Mutex<Vec<(String, crate::StorageError)>> =
            std::sync::Mutex::new(Vec::new());
        if column_tasks.len() > 1 {
            let failed = &failed;
            std::thread::scope(|s| {
                for (index, data, key) in column_tasks {
                    s.spawn(move || {
                        if let Err(e) = index.batch_insert(data) {
                            failed.lock().unwrap().push((key, e));
                        }
                    });
                }
            });
        } else {
            for (index, data, key) in column_tasks {
                if let Err(e) = index.batch_insert(data) {
                    failed.lock().unwrap().push((key, e));
                }
            }
        }
        let prefix = format!("{table_name}.");
        for (key, e) in failed.into_inner().unwrap() {
            let column = key.strip_prefix(&prefix).unwrap_or(&key).to_string();
            self.column_index_write_failed(table_name, &column, &e);
        }

        let __tc = std::time::Instant::now();
        if std::env::var_os("MOTE_TRACE").is_some() && __tc.duration_since(__ta).as_millis() > 200 {
            eprintln!(
                "[trace] fast_batch_insert slow: n={} append+flush={:?} index={:?}",
                n,
                __tb.duration_since(__ta),
                __tc.duration_since(__tb)
            );
        }

        // Vector / text / spatial indexes. Like the column indexes above, these
        // used to be skipped on this path, so bulk-inserted rows never reached
        // an existing vector index (the SQL layer worked around it by forcing
        // vector tables through the per-row insert, one WAL fsync per row).
        // Same alignment fix: ids derived from the sorted rows' keys, not the
        // pre-sort row_ids vector.
        let sorted_ids: Vec<RowId> = store_rows.iter().map(|(k, _, _)| k & 0xFFFF_FFFF).collect();
        let row_refs: Vec<&Row> = store_rows.iter().map(|(_, _, r)| r).collect();
        self.batch_update_secondary_indexes(table_name, schema, &sorted_ids, &row_refs);

        // 🔴 Global timestamp index: the bulk paths never indexed timestamps
        // at all — a 5000-row `insert_rows` import left query_timestamp_range
        // with ZERO entries (the advertised high-throughput load path produced
        // an empty index; only row-by-row SQL inserts were indexed).
        for (rid, row) in sorted_ids.iter().zip(row_refs.iter()) {
            self.index_row_timestamp(row, *rid);
        }

        // Update row count for COUNT(*) fast path.
        if let Some(counter) = self.table_row_count.get(table_name) {
            counter.fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
        }

        Ok(row_ids)
    }

    /// Batch-maintain the non-column secondary indexes (vector, text, octree)
    /// for freshly inserted rows. Failures mark the index stale rather than
    /// failing the insert — the rows are already durable in the store.
    pub(crate) fn batch_update_secondary_indexes(
        &self,
        table_name: &str,
        schema: &crate::types::TableSchema,
        row_ids: &[RowId],
        rows: &[&Row],
    ) {
        for col_def in &schema.columns {
            let col_name = &col_def.name;

            if let crate::types::ColumnType::Tensor(_dim) = col_def.col_type {
                if let Some(index_name) = self.index_registry.find_by_column(
                    table_name,
                    col_name,
                    crate::database::index_metadata::IndexType::Vector,
                ) {
                    let mut vectors: Vec<(RowId, Vec<f32>)> = Vec::with_capacity(rows.len());
                    for (row_id, row) in row_ids.iter().zip(rows.iter()) {
                        if let Some(crate::types::Value::Vector(arc_vec)) =
                            row.get(col_def.position)
                        {
                            vectors.push((*row_id, arc_vec.to_vec()));
                        }
                    }

                    if !vectors.is_empty() {
                        if let Err(_e) = self.batch_insert_vectors(&index_name, &vectors) {
                            debug_log!(
                                "[batch_insert] Failed to batch update vector index '{}': {}",
                                index_name,
                                _e
                            );
                            self.index_registry.mark_stale(&index_name);
                        }
                    }
                }
            }

            if matches!(col_def.col_type, crate::types::ColumnType::Text) {
                if let Some(index_name) = self.index_registry.find_by_column(
                    table_name,
                    col_name,
                    crate::database::index_metadata::IndexType::Text,
                ) {
                    let mut texts: Vec<(RowId, String)> = Vec::with_capacity(rows.len());
                    for (row_id, row) in row_ids.iter().zip(rows.iter()) {
                        if let Some(crate::types::Value::Text(text)) = row.get(col_def.position) {
                            texts.push((*row_id, text.to_string()));
                        }
                    }

                    if !texts.is_empty() {
                        let texts_ref: Vec<(RowId, &str)> =
                            texts.iter().map(|(id, s)| (*id, s.as_str())).collect();
                        if let Err(_e) = self.batch_insert_texts(&index_name, &texts_ref) {
                            debug_log!(
                                "[batch_insert] Failed to batch update text index '{}': {}",
                                index_name,
                                _e
                            );
                            self.index_registry.mark_stale(&index_name);
                        }
                    }
                }
            }

            if matches!(col_def.col_type, crate::types::ColumnType::Spatial) {
                if let Some(octree_name) = self.index_registry.find_by_column(
                    table_name,
                    col_name,
                    crate::database::index_metadata::IndexType::Octree,
                ) {
                    for (row_id, row) in row_ids.iter().zip(rows.iter()) {
                        if let Some(crate::types::Value::Spatial(geom)) = row.get(col_def.position)
                        {
                            if let Err(_e) = self.insert_ioctree_point(*row_id, &octree_name, geom)
                            {
                                debug_log!(
                                    "[batch_insert] Failed to update ioctree index '{}': {}",
                                    octree_name,
                                    _e
                                );
                                self.index_registry.mark_stale(&octree_name);
                            }
                        }
                    }
                }
            }
        }
    }

    /// Batch get rows from a table (smart optimization for continuous IDs)
    ///
    /// **Smart Strategy**:
    /// - If row_ids are continuous (e.g. [100,101,102,...]): Use LSM range scan (22-45x faster)
    /// - Otherwise: Batch point query (4-9x faster than individual calls)
    ///
    /// # Performance
    /// - Continuous IDs: ~1-2ms for 1000 rows
    /// - Random IDs: ~5-10ms for 1000 rows
    /// - Single calls: ~45ms for 1000 rows (baseline)
    ///
    /// # Example
    /// ```ignore
    /// let row_ids = vec![100, 101, 102, 103]; // Continuous
    /// let rows = db.get_table_rows_batch("robots", &row_ids)?;
    /// ```ignore
    pub fn get_table_rows_batch(
        &self,
        table_name: &str,
        row_ids: &[RowId],
    ) -> Result<Vec<(RowId, Option<Row>)>> {
        let arc_results = self.get_table_rows_batch_arc(table_name, row_ids)?;
        Ok(arc_results
            .into_iter()
            .map(|(rid, opt)| (rid, opt.map(|a| (*a).clone())))
            .collect())
    }

    /// Batch fetch rows, returning Arc<Row> to avoid clone on cache hit
    /// 🚀 A4: 批量取一个 VECTOR 列的 f32 值 (散乱 row_id)。None → 调用方
    /// 回退整行批量取回 (列不存在/表非 ColSegmentStore)。逐 id 经
    /// get_table_row 的向量列点读 — 与整行解码相比免掉其它列的
    /// 解码/分配; row_cache 不参与 (向量列 1.5KB×64 的临时集不值得驻留)。
    pub fn get_table_column_vectors(
        &self,
        table_name: &str,
        col_pos: usize,
        row_ids: &[RowId],
    ) -> Result<Option<Vec<(RowId, Option<Vec<f32>>)>>> {
        let schema = self.table_registry.get_table(table_name)?;
        let ct = schema.col_types().get(col_pos).cloned();
        let Some(ct) = ct else {
            return Ok(None);
        };
        if !matches!(ct, crate::types::ColumnType::Tensor(_)) {
            return Ok(None);
        }
        let store = match self.get_col_segment_store(table_name) {
            Some(s) => s,
            None => return Ok(None),
        };
        let _ = store.prepare_for_query();
        let mut out = Vec::with_capacity(row_ids.len());
        for &rid in row_ids {
            let key = self.make_composite_key(table_name, rid);
            // 🔑 投影点读: 只解码向量列 (整行解码曾让 6 列竞态表的 rerank
            // 占 eval 口径延迟 1/3)
            let v = store.get_projected(key, col_pos);
            out.push((
                rid,
                match v {
                    Some(crate::types::Value::Vector(av)) => Some(av.0.to_vec()),
                    _ => None,
                },
            ));
        }
        Ok(Some(out))
    }

    pub fn get_table_rows_batch_arc(
        &self,
        table_name: &str,
        row_ids: &[RowId],
    ) -> Result<Vec<(RowId, Option<Arc<Row>>)>> {
        if row_ids.is_empty() {
            return Ok(Vec::new());
        }

        let _schema = self.table_registry.get_table(table_name)?;

        // Batch cache check — single lock acquisition for all rows
        let cached = self.row_cache.batch_get(table_name, row_ids);

        let mut missed_ids: Vec<RowId> = Vec::new();
        let mut missed_indices: Vec<usize> = Vec::new();
        let mut results: Vec<(RowId, Option<Arc<Row>>)> = Vec::with_capacity(row_ids.len());

        for (&row_id, opt) in row_ids.iter().zip(cached.into_iter()) {
            match opt {
                Some(arc) => results.push((row_id, Some(arc))),
                None => {
                    results.push((row_id, None));
                    missed_ids.push(row_id);
                    missed_indices.push(results.len() - 1);
                }
            }
        }

        if missed_ids.is_empty() {
            return Ok(results);
        }

        let is_continuous = self.is_continuous_row_ids(&missed_ids);
        let fetched: Vec<(RowId, Option<Row>)> = if missed_ids.len() == 1 {
            // Single row_id: direct point get is faster than scan+filter
            let schema = self.table_registry.get_table(table_name)?;
            let row_id = missed_ids[0];
            let opt = self
                .get_table_row_arc(table_name, row_id, &schema)?
                .map(|arc| match Arc::try_unwrap(arc) {
                    Ok(row) => row,
                    Err(arc) => (*arc).clone(),
                });
            vec![(row_id, opt)]
        } else if is_continuous && !self.has_col_segment_store(table_name) {
            // 🔑 The LSM-range fast path is only valid for LSM-backed rows.
            // ColSegmentStore tables skip LSM at runtime ("columnar is the
            // source of truth") — after a CLEAN close (WAL truncated, LSM
            // empty) it returned 0 rows for every id (MATCH fast path
            // silently returned empty results). Route col-segment tables to
            // the per-id store.get() path instead.
            self.get_table_rows_batch_range(table_name, &missed_ids)?
        } else {
            let mut sorted_ids = missed_ids.clone();
            sorted_ids.sort_unstable();
            sorted_ids.dedup();
            self.get_table_rows_scan_with_filter(table_name, &sorted_ids)?
        };

        // Sort fetched results by row_id for binary search (avoids HashMap allocation)
        let mut fetched_sorted: Vec<(RowId, Row)> = fetched
            .into_iter()
            .filter_map(|(rid, opt)| opt.map(|r| (rid, r)))
            .collect();
        fetched_sorted.sort_unstable_by_key(|(rid, _)| *rid);

        for (i, &row_id) in missed_ids.iter().enumerate() {
            if let Some(&result_idx) = missed_indices.get(i) {
                if let Ok(pos) = fetched_sorted.binary_search_by_key(&row_id, |(rid, _)| *rid) {
                    let row_arc = Arc::new(fetched_sorted[pos].1.clone());
                    results[result_idx] = (row_id, Some(row_arc));
                }
            }
        }

        Ok(results)
    }

    // ==================== Internal Helpers ====================

    /// 🔴 0.18.8: ask a table's segments whether they take a new row, before a
    /// write path touches anything. The stores ask the same question when a
    /// row reaches them — but by then the WAL record is written, and a write
    /// that is refused there comes back at the next open as if it had been
    /// committed: on 0.18.7 an INSERT, an UPDATE or a DELETE refused over a
    /// segment that could not be opened (and the rows of a transaction whose
    /// COMMIT was) was in the table again after a crash.
    ///
    /// A table without a segment store has nothing that can be damaged. Rows
    /// replayed from the WAL at open are not refused (`refuse_writes` is off
    /// for that pass).
    ///
    /// No table of the process has an unsettled segment — the common case —
    /// and the answer is one load: the table's store is not looked up. (It
    /// was on every write: a single-row `INSERT` cost 90 ns more, 6% of its
    /// way through the engine without the fsync.)
    /// The integer primary key of `row` when its key column holds one.
    fn primary_key_of(schema: &crate::types::TableSchema, row: &Row) -> Option<i64> {
        let pos = crate::database::pk_key::integer_pk_position(schema)?;
        match row.get(pos) {
            Some(Value::Integer(v)) => Some(*v),
            _ => None,
        }
    }

    /// 🔴 0.18.8: the primary key of the row stored under the key of integer
    /// primary key `pk` of `table_name`, if there is one — `pk` itself, or
    /// that of another row sharing its 32 bits (see `primary_key_taken_error`).
    pub(crate) fn integer_pk_place_taken_by(
        &self,
        table_name: &str,
        schema: &crate::types::TableSchema,
        pk: i64,
    ) -> Result<Option<i64>> {
        let Some(pos) = crate::database::pk_key::integer_pk_position(schema) else {
            return Ok(None);
        };
        match self.get_table_row(table_name, crate::database::pk_key::pk_row_id(pk))? {
            Some(row) => Ok(Some(match row.get(pos) {
                Some(Value::Integer(v)) => *v,
                _ => pk,
            })),
            None => Ok(None),
        }
    }

    /// 🔴 0.18.8: the error to refuse a batch with, when one of its rows has
    /// an integer primary key whose place is taken — by a row of the table,
    /// or by an earlier row of the same batch under the other spelling of the
    /// same 32-bit key.
    ///
    /// The table is asked in storage, not through the primary-key cache: the
    /// cache is empty after every `open()` and bounded, and the batch paths
    /// that trusted it (multi-row `INSERT`, `insert_rows`, and from 100 rows
    /// up with explicit keys) wrote over a row whose key they were inserting
    /// again — the statement said success, the old row was gone. The single-
    /// row path already asked storage.
    fn batch_primary_keys_taken(
        &self,
        table_name: &str,
        schema: &crate::types::TableSchema,
        rows: &[Row],
    ) -> Result<Option<StorageError>> {
        let Some(pos) = crate::database::pk_key::integer_pk_position(schema) else {
            return Ok(None);
        };
        // A batch of automatic ids (the bulk load) has no key to ask about.
        if !rows
            .iter()
            .any(|row| matches!(row.get(pos), Some(Value::Integer(_))))
        {
            return Ok(None);
        }
        let mut places: std::collections::HashMap<u64, i64> =
            std::collections::HashMap::with_capacity(rows.len());
        for row in rows {
            let Some(Value::Integer(pk)) = row.get(pos) else {
                continue;
            };
            let place = crate::database::pk_key::pk_row_id(*pk);
            if let Some(first) = places.get(&place) {
                let value = Value::Integer(*pk);
                return Ok(Some(Self::primary_key_taken_error(
                    table_name,
                    &value,
                    Some(*first),
                )));
            }
            places.insert(place, *pk);
        }
        // 🔒 An Arc, not the map's guard: the point read below may have to
        // create the table's store.
        let Some(store) = self
            .col_segment_stores
            .get(table_name)
            .map(|e| Arc::clone(e.value()))
        else {
            return Ok(None);
        };
        // Above the highest key the table has, no place is taken (one load —
        // see `highest_row_id`).
        let highest = store.highest_row_id();
        for row in rows {
            let Some(Value::Integer(pk)) = row.get(pos) else {
                continue;
            };
            let place = crate::database::pk_key::pk_row_id(*pk);
            if place > highest {
                continue;
            }
            if store.has_live_key(self.make_composite_key(table_name, place))? {
                let taken_by = self.integer_pk_place_taken_by(table_name, schema, *pk)?;
                let value = Value::Integer(*pk);
                return Ok(Some(Self::primary_key_taken_error(
                    table_name, &value, taken_by,
                )));
            }
        }
        Ok(None)
    }

    /// 🔴 0.18.8: whether a live row of `table_name` has `pk_value` in the
    /// primary key column `pk_name` — asked of the column index on it, the one
    /// a primary key the table is not stored under is checked through
    /// (`pk_key::indexed_pk_position`). Without such an index (a key column a
    /// column index cannot hold) nothing is asked: false.
    pub(crate) fn primary_key_is_in_store(
        &self,
        table_name: &str,
        pk_name: &str,
        pk_value: &Value,
    ) -> Result<bool> {
        let Ok(found) = self.query_by_column(table_name, pk_name, pk_value) else {
            return Ok(false);
        };
        for &rid in &found {
            if self.get_table_row(table_name, rid)?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// 🔴 0.18.8: the error of a primary key whose place is taken. The row
    /// under the key of an integer primary key may be the row of ANOTHER key
    /// that shares its 32 bits — a negative key and a non-negative one from
    /// 2^31 up are kept in the same place, and an earlier release stored keys
    /// beyond the range by their low bits. Until 0.18.8 both were reported as
    /// a duplicate of the key being inserted, which they are not.
    pub(crate) fn primary_key_taken_error(
        table_name: &str,
        pk_value: &Value,
        taken_by: Option<i64>,
    ) -> StorageError {
        if let (Value::Integer(pk), Some(other)) = (pk_value, taken_by) {
            if other != *pk {
                let why = if crate::database::pk_key::pk_is_storable(other) {
                    "a negative key and a non-negative one from 2147483648 up are kept in \
                     the same place"
                } else {
                    "an earlier release stored a key beyond the range by its low bits"
                };
                return StorageError::InvalidData(format!(
                    "primary key {pk} of table '{table_name}' cannot be stored: its place is \
                     taken by the row whose primary key is {other} — {why}"
                ));
            }
        }
        StorageError::InvalidData(format!(
            "Duplicate primary key {:?} for table '{}'",
            pk_value, table_name
        ))
    }

    /// 🔴 0.18.8: the next id the table's AUTO_INCREMENT counter hands out that
    /// no row holds. The counter is kept above every key in use — by the
    /// inserts, by an explicit id, by a row moved to a higher key, and at
    /// `open()` — and this is the last line behind all of them: a counter
    /// that is behind anyway (a database written by an earlier release) skips
    /// the ids in use instead of handing out the key of a live row, which the
    /// insert then wrote over. An id above every key the table holds is free
    /// without a read: one atomic load.
    pub(crate) fn next_free_auto_increment_id(
        &self,
        table_name: &str,
        counter: &std::sync::atomic::AtomicI64,
    ) -> Result<i64> {
        // 🔒 An Arc, not the map's guard (the read below can flush).
        let store = self
            .col_segment_stores
            .get(table_name)
            .map(|e| Arc::clone(e.value()));
        loop {
            let id = counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if !(0..crate::database::pk_key::KEY_COUNT).contains(&id) {
                return Err(crate::database::pk_key::auto_increment_exhausted(
                    table_name, id,
                ));
            }
            if let Some(store) = &store {
                if id as u64 <= store.highest_row_id() {
                    if store.has_live_key(self.make_composite_key(table_name, id as u64))? {
                        continue;
                    }
                }
            }
            return Ok(id);
        }
    }

    /// 🔴 0.18.8: move the table's AUTO_INCREMENT counter past `id` and persist
    /// it — said of a row that now lives under `id` without having taken it
    /// from the counter (an UPDATE of the id).
    pub(crate) fn advance_auto_increment_past(
        &self,
        table_name: &str,
        schema: &crate::types::TableSchema,
        id: i64,
    ) {
        let counter = self
            .table_auto_increment
            .entry(table_name.to_string())
            .or_insert_with(|| {
                Arc::new(std::sync::atomic::AtomicI64::new(
                    schema.get_auto_increment_start(),
                ))
            })
            .value()
            .clone();
        let _ = counter.fetch_max(id.saturating_add(1), std::sync::atomic::Ordering::Relaxed);
        let _ = self
            .table_registry
            .update_auto_increment_counter(table_name, id);
    }

    /// 🔴 0.18.8: the highest primary key a row of the table holds, for a
    /// table whose primary key is an Integer column — from the highest key the
    /// table stores down to the first live row. `ALTER TABLE … AUTO_INCREMENT`
    /// and the counter's recovery at `open()` ask it: the counter may not be
    /// set to a key in use. The key is read from the row itself, not from its
    /// place — the upper half of the key space spells a negative key and a
    /// non-negative one alike (see `pk_key`). A row an earlier release stored
    /// under a key beyond the range is not a key to stay above.
    pub(crate) fn highest_live_integer_key(
        &self,
        table_name: &str,
        schema: &crate::types::TableSchema,
    ) -> Result<Option<i64>> {
        let Some(pos) = crate::database::pk_key::integer_pk_position(schema) else {
            return Ok(None);
        };
        // 🔒 An Arc, not the map's guard (the read below can flush).
        let Some(store) = self
            .col_segment_stores
            .get(table_name)
            .map(|e| Arc::clone(e.value()))
        else {
            return Ok(None);
        };
        let mut place = store.highest_row_id();
        loop {
            if let Some(row) = store.get(self.make_composite_key(table_name, place)) {
                return Ok(match row.get(pos) {
                    Some(Value::Integer(pk)) if crate::database::pk_key::pk_is_storable(*pk) => {
                        Some(*pk)
                    }
                    _ => None,
                });
            }
            if place == 0 {
                return Ok(None);
            }
            place -= 1;
        }
    }

    pub(crate) fn refuse_writes_to_table(&self, table_name: &str) -> Result<()> {
        if !crate::storage::col_segment::ColSegmentStore::any_unsettled_store() {
            return Ok(());
        }
        if let Some(store) = self.col_segment_stores.get(table_name) {
            store.check_writable()?;
        }
        Ok(())
    }

    /// Increment pending updates counter and trigger auto-flush if needed
    /// 🚀 P0 CRITICAL FIX: 使用原子操作避免锁竞争，解决 CPU 飙升问题
    fn increment_pending_updates(&self) {
        use std::sync::atomic::Ordering;

        let count = self.pending_updates.fetch_add(1, Ordering::Release);

        // Trigger auto-flush every 20K writes. This bounds the write_buf to
        // ~20K rows of heap while keeping segment count reasonable (2M rows →
        // ~100 segments, compacted by CHECKPOINT to 1). Previously 2K (too
        // frequent, 1000 segments) then 50K (write_buf too large).
        if count.is_multiple_of(20_000) && count > 0 {
            debug_log!("[AUTO-FLUSH] Triggered after {} writes", count);
            self.request_auto_flush();
        }
    }

    /// Trigger background prefetch
    ///
    /// ⚠️ IMPORTANT: This method MUST NOT call get_table_rows_batch() to avoid infinite recursion!
    fn trigger_prefetch(&self, table_name: &str, start_row_id: RowId, count: usize, stride: i64) {
        // stride == 0 means same row accessed repeatedly — skip prefetch
        if stride == 0 {
            return;
        }
        let mut row_ids_to_fetch = Vec::with_capacity(count);
        let mut current_id = start_row_id as i64;

        // Generate row_ids based on stride
        for _ in 0..count {
            if current_id > 0 {
                row_ids_to_fetch.push(current_id as RowId);
            }
            current_id += stride;

            // Safety check
            if !(0..=i64::MAX / 2).contains(&current_id) {
                break;
            }
        }

        // Record prefetch attempt
        self.row_cache.record_prefetch(row_ids_to_fetch.len());

        // Get schema for correct type-aware decoding (decode_any treats all fixed cols as Integer!)
        let col_types = match self.table_registry.get_table(table_name) {
            Ok(schema) => schema.col_types().to_vec(),
            Err(_) => return,
        };

        // Directly fetch from LSM without triggering get_table_rows_batch (avoid recursion)
        for row_id in row_ids_to_fetch {
            let composite_key = self.make_composite_key(table_name, row_id);

            if let Ok(Some(value)) = self.lsm_engine.get(composite_key) {
                if !value.deleted {
                    if let crate::storage::lsm::ValueData::Inline(bytes) = &value.data {
                        if let Ok(row) = crate::storage::row_format::decode(bytes, &col_types) {
                            self.row_cache.put(table_name.to_string(), row_id, row);
                            self.row_cache.record_prefetch_hit();
                        }
                    }
                }
            }
        }
    }

    /// Check if row_ids are continuous
    fn is_continuous_row_ids(&self, row_ids: &[RowId]) -> bool {
        if row_ids.len() < 2 {
            return false;
        }

        for i in 1..row_ids.len() {
            if row_ids[i] != row_ids[i - 1] + 1 {
                return false;
            }
        }

        true
    }

    /// Batch get using LSM range scan (for continuous row_ids)
    /// Fetch rows for sorted, non-continuous row_ids using a single LSM range scan + HashSet filter.
    /// Converts N random reads into 1 sequential scan — ~100x faster for scattered IDs.
    fn get_table_rows_scan_with_filter(
        &self,
        table_name: &str,
        sorted_ids: &[RowId],
    ) -> Result<Vec<(RowId, Option<Row>)>> {
        if sorted_ids.is_empty() {
            return Ok(Vec::new());
        }

        // 🆕 S9: For ColSegmentStore tables, use store.get() per row_id.
        // This is the authoritative data source — LSM may not have the data.
        if let Some(store) = self.col_segment_stores.get(table_name) {
            let _ = store.flush_buffer();
            let mut result: Vec<(RowId, Option<Row>)> = Vec::with_capacity(sorted_ids.len());
            for &row_id in sorted_ids {
                let composite_key = self.make_composite_key(table_name, row_id);
                let row = store.get(composite_key);
                result.push((row_id, row));
            }
            return Ok(result);
        }

        let min_id = sorted_ids[0];
        let max_id = sorted_ids[sorted_ids.len() - 1];

        let start_key = self.make_composite_key(table_name, min_id);
        let end_key = self.make_composite_key(table_name, max_id + 1);

        // Use streaming scan to avoid materializing all rows into a Vec.
        let lsm_iter = self.lsm_engine.scan_range_streaming(start_key, end_key)?;

        // Pre-compute decode info outside the loop
        let decode_info = self.table_registry.get_table(table_name).ok().map(|s| {
            let col_types = s.col_types();
            let fc = crate::storage::row_format::compute_fixed_count(col_types);
            (col_types.to_vec(), fc)
        });

        let mut result = Vec::with_capacity(sorted_ids.len());
        for item in lsm_iter {
            let (composite_key, value) = item?;
            let row_id = (composite_key & 0xFFFFFFFF) as RowId;

            // Binary search instead of HashSet — avoids heap allocation for id_set
            if sorted_ids.binary_search(&row_id).is_err() {
                continue;
            }

            if value.deleted {
                result.push((row_id, None));
                continue;
            }

            let data = match &value.data {
                crate::storage::lsm::ValueData::Inline(bytes) => bytes.as_slice(),
                crate::storage::lsm::ValueData::Blob(_) => {
                    return Err(StorageError::InvalidData("Blob not supported".into()));
                }
            };

            let row: Row = if let Some((ref col_types, fc)) = decode_info {
                crate::storage::row_format::decode_fast(data, col_types, fc)
                    .map_err(|e| StorageError::Serialization(e.to_string()))?
            } else {
                crate::storage::row_format::decode_any(data)
                    .map_err(|e| StorageError::Serialization(e.to_string()))?
            };

            self.row_cache
                .put(table_name.to_string(), row_id, row.clone());
            result.push((row_id, Some(row)));
        }

        Ok(result)
    }

    fn get_table_rows_batch_range(
        &self,
        table_name: &str,
        row_ids: &[RowId],
    ) -> Result<Vec<(RowId, Option<Row>)>> {
        let min_id = *row_ids.iter().min().unwrap();
        let max_id = *row_ids.iter().max().unwrap();

        let start_key = self.make_composite_key(table_name, min_id);
        let end_key = self.make_composite_key(table_name, max_id + 1);

        let lsm_rows = self.lsm_engine.scan_range(start_key, end_key)?;

        // Pre-compute decode info outside the loop
        let decode_info = self.table_registry.get_table(table_name).ok().map(|s| {
            let col_types = s.col_types();
            let fc = crate::storage::row_format::compute_fixed_count(col_types);
            (col_types.to_vec(), fc)
        });

        let mut result = Vec::new();
        for (composite_key, value) in lsm_rows {
            let row_id = (composite_key & 0xFFFFFFFF) as RowId;

            if value.deleted {
                result.push((row_id, None));
                continue;
            }

            let data = match &value.data {
                crate::storage::lsm::ValueData::Inline(bytes) => bytes.as_slice(),
                crate::storage::lsm::ValueData::Blob(_) => {
                    return Err(StorageError::InvalidData("Blob not supported".into()));
                }
            };

            let row: Row = if let Some((ref col_types, fc)) = decode_info {
                crate::storage::row_format::decode_fast(data, col_types, fc)
                    .map_err(|e| StorageError::Serialization(e.to_string()))?
            } else {
                crate::storage::row_format::decode_any(data)
                    .map_err(|e| StorageError::Serialization(e.to_string()))?
            };

            // Cache row
            self.row_cache
                .put(table_name.to_string(), row_id, row.clone());
            result.push((row_id, Some(row)));
        }

        Ok(result)
    }
}

/// 🚀 表行批量迭代器
///
/// 每次返回一批行数据，避免一次性加载全部数据到内存。
pub struct TableRowBatchedIterator {
    /// LSM 的批量扫描（行在 LSM 里的表）; 列存的表为 `None`。
    lsm_iter: Option<crate::storage::lsm::LSMBatchedIterator>,
    /// 列存的表: 流式扫描, 每次从它取 `batch_size` 行（0 = 剩下的全部一行一批）。
    stream: Option<TableRowStreamingIterator>,
    batch_size: usize,
    /// 流式扫描里遇到的错误: 先把已经取到的这一批交出去, 下一次调用再报它。
    pending_err: Option<crate::error::MoteDBError>,
    _table_name: String,
    col_types: Option<Vec<crate::types::ColumnType>>,
    fixed_count: usize,
}

impl Iterator for TableRowBatchedIterator {
    type Item = Result<Vec<(RowId, Row)>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.stream.is_some() {
            if let Some(e) = self.pending_err.take() {
                return Some(Err(e));
            }
            let it = self.stream.as_mut().unwrap();
            let mut batch: Vec<(RowId, Row)> = Vec::new();
            while self.batch_size == 0 || batch.len() < self.batch_size {
                match it.next() {
                    Some(Ok(item)) => batch.push(item),
                    Some(Err(e)) => {
                        // 已经取到的行先交出去, 错误留给下一次调用
                        self.pending_err = Some(e);
                        break;
                    }
                    None => {
                        self.stream = None;
                        break;
                    }
                }
            }
            return if !batch.is_empty() {
                Some(Ok(batch))
            } else {
                // 手头没有行可交: 错误这一次就交出去（流还留着, 下一次接着读）
                self.pending_err.take().map(Err)
            };
        }
        match self.lsm_iter.as_mut()?.next() {
            Some(Ok(batch)) => {
                let mut result = Vec::with_capacity(batch.len());

                for (composite_key, value) in batch {
                    // Skip tombstones (deleted rows)
                    if value.deleted {
                        continue;
                    }

                    // Extract row_id from composite_key
                    let row_id = (composite_key & 0xFFFFFFFF) as RowId;

                    // Extract data
                    let data = match &value.data {
                        crate::storage::lsm::ValueData::Inline(bytes) => bytes.as_slice(),
                        crate::storage::lsm::ValueData::Blob(_) => {
                            return Some(Err(StorageError::InvalidData(
                                "Blob references should be resolved by LSM engine".into(),
                            )));
                        }
                    };

                    // Deserialize row: prefer schema-aware decode
                    let row: Row = if let Some(ref col_types) = self.col_types {
                        match crate::storage::row_format::decode_fast(
                            data,
                            col_types,
                            self.fixed_count,
                        ) {
                            Ok(row) => row,
                            Err(_) => match crate::storage::row_format::decode_any(data) {
                                Ok(row) => row,
                                Err(e) => {
                                    return Some(Err(StorageError::Serialization(e.to_string())))
                                }
                            },
                        }
                    } else {
                        match crate::storage::row_format::decode_any(data) {
                            Ok(row) => row,
                            Err(e) => return Some(Err(StorageError::Serialization(e.to_string()))),
                        }
                    };

                    result.push((row_id, row));
                }

                Some(Ok(result))
            }
            Some(Err(e)) => Some(Err(e)),
            None => None,
        }
    }
}

/// Raw byte streaming iterator — yields (row_id, raw_bytes) without row decode.
pub struct TableRawStreamingIterator {
    lsm_iter: crate::storage::lsm::MergingIterator,
}

impl Iterator for TableRawStreamingIterator {
    type Item = Result<(RowId, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.lsm_iter.next() {
                Some(Ok((composite_key, value))) => {
                    if value.deleted {
                        continue;
                    }
                    let row_id = (composite_key & 0xFFFFFFFF) as RowId;
                    match &value.data {
                        crate::storage::lsm::ValueData::Inline(bytes) => {
                            return Some(Ok((row_id, bytes.to_vec())));
                        }
                        crate::storage::lsm::ValueData::Blob(_) => {
                            return Some(Err(StorageError::InvalidData(
                                "Blob references should be resolved by LSM engine".into(),
                            )));
                        }
                    }
                }
                Some(Err(e)) => return Some(Err(e)),
                None => return None,
            }
        }
    }
}

/// 🚀 表行流式迭代器（真正的 O(1) 内存占用）
///
/// 逐个返回行数据，不预先加载任何数据到内存。
/// 使用 SchemaDecodeContext 实现预计算 schema 上下文，消除每行冗余计算。
pub struct TableRowStreamingIterator {
    inner: TableRowStreamingInner,
}

enum TableRowStreamingInner {
    /// LSM row-store backed scan.
    Lsm {
        lsm_iter: Box<crate::storage::lsm::MergingIterator>,
        decode_ctx: Option<crate::storage::row_format::SchemaDecodeContext>,
        use_raw: bool,
    },
    /// Columnar SSTable backed scan. For tables whose data lives in the
    /// columnar SSTable (not the LSM), we decode column arrays into rows.
    /// `col_types` drives the decode: Integer→get_i64, Float→get_f64,
    /// Boolean→get_bool. Without it every fixed-width column was decoded as
    /// Integer, reinterpreting Float/Boolean bits as i64 (garbage values).
    Columnar {
        row_map: crate::storage::lsm::columnar::RowMap,
        segments: Vec<ColumnarSegment>,
        col_names: Vec<String>,
        col_types: Vec<crate::types::ColumnType>,
        current_idx: usize,
        num_rows: usize,
    },
    /// ColSegmentStore 表（多段）按段读, 见 [`ColSegmentScan`]。
    ColSegment(Box<ColSegmentScan>),
}

/// 多段的表按段读的状态: 段快照（由老到新）、按 key 序走它的游标、每个段的行读取器。
struct ColSegmentScan {
    segs: Vec<Arc<crate::storage::col_segment::Segment>>,
    cursor: crate::storage::col_segment::KeyOrderCursor,
    col_types: Vec<ColumnType>,
    /// 🔴 0.18.8: `true` —— 读不出来的值是 `Err`（`scan_table_rows_streaming_strict`）;
    /// `false` —— 是 NULL（`scan_table_rows_streaming`, 只读的 SELECT 用）。
    strict: bool,
    /// 每个段的整列缓存读取器（按段记: key 有重叠时相邻的两行可能来自不同的段）。
    readers: Vec<Option<crate::storage::col_segment::OwnedRowReader>>,
    /// 每个段已经访问的行数
    visited: Vec<u32>,
}

/// 一个段先点读这么多行, 之后才切换到整列缓存读取器（同
/// `col_segment_general_scan` 的混合策略; 取舍见 `CachedRowReader`）。
const POINT_READ_BUDGET: u32 = 64;

impl ColSegmentScan {
    fn next_row(&mut self) -> Option<Result<(RowId, Row)>> {
        let (s, i) = self.cursor.next_position(&self.segs)?;
        let seg = &self.segs[s];
        let row_id = (seg.sst.row_map.key(i) & 0xFFFFFFFF) as RowId;
        let read: crate::Result<Row> = if let Some(reader) = &self.readers[s] {
            match self.strict {
                true => reader.try_row(i),
                false => Ok(reader.row(i)),
            }
        } else {
            self.visited[s] += 1;
            if self.visited[s] > POINT_READ_BUDGET {
                let reader = if self.strict {
                    crate::storage::col_segment::OwnedRowReader::new_strict(
                        Arc::clone(seg),
                        self.col_types.clone(),
                    )
                } else {
                    crate::storage::col_segment::OwnedRowReader::new(
                        Arc::clone(seg),
                        self.col_types.clone(),
                    )
                };
                let row = match self.strict {
                    true => reader.try_row(i),
                    false => Ok(reader.row(i)),
                };
                self.readers[s] = Some(reader);
                row
            } else if self.strict {
                seg.try_get_row_at_idx(i, &self.col_types)
            } else {
                Ok(seg.get_row_at_idx(i, &self.col_types))
            }
        };
        Some(read.map(|row| (row_id, row)))
    }
}

impl Iterator for TableRowStreamingIterator {
    type Item = Result<(RowId, Row)>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            TableRowStreamingInner::Lsm {
                lsm_iter,
                decode_ctx,
                use_raw,
            } => lsm_next(lsm_iter, decode_ctx, *use_raw),

            TableRowStreamingInner::Columnar {
                row_map,
                segments,
                col_names,
                col_types,
                current_idx,
                num_rows,
            } => {
                while *current_idx < *num_rows {
                    let idx = *current_idx;
                    *current_idx += 1;
                    if row_map.is_deleted(idx) {
                        continue;
                    }
                    let key = row_map.key(idx);
                    let row_id = (key & 0xFFFFFFFF) as RowId;
                    let mut row: Row = Vec::with_capacity(col_names.len());
                    for (ci, seg) in segments.iter().enumerate() {
                        // Decode by the column's declared type so Float/Boolean
                        // are not reinterpreted as Integer bit patterns.
                        let v = match seg {
                            ColumnarSegment::Fixed(f) => match col_types.get(ci) {
                                Some(crate::types::ColumnType::Float) => {
                                    f.get_f64(idx).map(crate::types::Value::Float)
                                }
                                Some(crate::types::ColumnType::Boolean) => {
                                    f.get_bool(idx).map(crate::types::Value::Bool)
                                }
                                // 🔑 TIMESTAMP decodes as Timestamp (micros) —
                                // the missing arm surfaced as Integer ts values
                                // on every materialized-path read after the
                                // TimeSeries engine unification.
                                Some(crate::types::ColumnType::Timestamp) => {
                                    f.get_i64(idx).map(|m| {
                                        crate::types::Value::Timestamp(
                                            crate::types::Timestamp::from_micros(m),
                                        )
                                    })
                                }
                                Some(crate::types::ColumnType::Date) => f.get_i64(idx).map(|d| {
                                    crate::types::Value::Date(crate::types::Date::from_days(
                                        d as i32,
                                    ))
                                }),
                                _ => f.get_i64(idx).map(crate::types::Value::Integer),
                            }
                            .unwrap_or(crate::types::Value::Null),
                            ColumnarSegment::Text(t) => {
                                // 🔖 BLOB-tagged columns ride the text layout;
                                // decode verbatim bytes (no lossy UTF-8).
                                if matches!(col_types.get(ci), Some(crate::types::ColumnType::Blob))
                                {
                                    t.get_bytes(idx)
                                        .map(|b| {
                                            crate::types::Value::Blob(crate::types::ArcBytes::new(
                                                b.to_vec(),
                                            ))
                                        })
                                        .unwrap_or(crate::types::Value::Null)
                                } else {
                                    t.get_str(idx)
                                        .map(|s| crate::types::Value::Text(s.into()))
                                        .unwrap_or(crate::types::Value::Null)
                                }
                            }
                            ColumnarSegment::Vector(cols) => cols
                                .get(idx)
                                .cloned()
                                .flatten()
                                .map(|f32s| {
                                    crate::types::Value::Vector(crate::types::ArcVec(
                                        std::sync::Arc::from(f32s),
                                    ))
                                })
                                .unwrap_or(crate::types::Value::Null),
                            ColumnarSegment::Spatial(cols) => cols
                                .get(idx)
                                .cloned()
                                .flatten()
                                .map(|g| crate::types::Value::Spatial(std::boxed::Box::new(g)))
                                .unwrap_or(crate::types::Value::Null),
                            ColumnarSegment::AllNull => crate::types::Value::Null,
                        };
                        row.push(v);
                    }
                    return Some(Ok((row_id, row)));
                }
                None
            }

            TableRowStreamingInner::ColSegment(scan) => scan.next_row(),
        }
    }
}

/// Shared LSM scan logic, factored out so the enum dispatch stays readable.
fn lsm_next(
    lsm_iter: &mut crate::storage::lsm::MergingIterator,
    decode_ctx: &mut Option<crate::storage::row_format::SchemaDecodeContext>,
    use_raw: bool,
) -> Option<Result<(RowId, Row)>> {
    if use_raw {
        loop {
            match lsm_iter.next_raw() {
                Some(Ok((composite_key, _ts, deleted, vb))) => {
                    if deleted {
                        continue;
                    }
                    if vb.len == 0 {
                        continue;
                    }
                    let row_id = (composite_key & 0xFFFFFFFF) as RowId;
                    let row: Row = if let Some(ref mut ctx) = decode_ctx {
                        match ctx.decode_row(vb.as_slice()) {
                            Ok(row) => row,
                            Err(e) => return Some(Err(e)),
                        }
                    } else {
                        match crate::storage::row_format::decode_any_with_pool(vb.as_slice(), None)
                        {
                            Ok(row) => row,
                            Err(e) => return Some(Err(e)),
                        }
                    };
                    return Some(Ok((row_id, row)));
                }
                Some(Err(e)) => return Some(Err(e)),
                None => return None,
            }
        }
    }
    loop {
        match lsm_iter.next() {
            Some(Ok((composite_key, value))) => {
                if value.deleted {
                    continue;
                }
                let row_id = (composite_key & 0xFFFFFFFF) as RowId;
                let data = match &value.data {
                    crate::storage::lsm::ValueData::Inline(bytes) => bytes.as_slice(),
                    crate::storage::lsm::ValueData::Blob(_) => {
                        return Some(Err(StorageError::InvalidData(
                            "Blob references should be resolved by LSM engine".into(),
                        )));
                    }
                };
                let row: Row = if let Some(ref mut ctx) = decode_ctx {
                    match ctx.decode_row(data) {
                        Ok(row) => row,
                        Err(e) => return Some(Err(e)),
                    }
                } else {
                    match crate::storage::row_format::decode_any_with_pool(data, None) {
                        Ok(row) => row,
                        Err(e) => return Some(Err(e)),
                    }
                };
                return Some(Ok((row_id, row)));
            }
            Some(Err(e)) => return Some(Err(e)),
            None => return None,
        }
    }
}

/// Zero-copy decode streaming iterator — decodes rows directly into a
/// caller-provided `Vec<Value>` using `ValueBytes::as_slice()`.
///
/// Column segment wrapper for streaming columnar scans.
enum ColumnarSegment {
    Fixed(crate::storage::lsm::columnar::FixedSegment),
    Text(crate::storage::lsm::columnar::TextSegment),
    /// Pre-decoded Vector column: one Vec<f32> per row (None = NULL).
    Vector(Vec<Option<Vec<f32>>>),
    /// Pre-decoded Spatial column: one Geometry per row (None = NULL).
    Spatial(Vec<Option<crate::types::Geometry>>),
    /// Column added after this SSTable was written (ALTER TABLE ADD COLUMN).
    /// All rows read NULL — used when column_tags has no entry for col_idx.
    AllNull,
}

impl ColumnarSegment {
    /// Construct an all-NULL segment for a column that doesn't exist in the
    /// backing SSTable (added later via ALTER TABLE ADD COLUMN).
    fn null_for(_num_rows: usize) -> Self {
        ColumnarSegment::AllNull
    }
}

/// Build a ColumnarSegment from an SSTable column, dispatching on the stored
/// column tag. Vector/Spatial columns are pre-decoded into per-row option vecs
/// (since they have no zero-copy FixedSegment/TextSegment readers used by the
/// row iterators); the rest use zero-copy Fixed/Text segments.
fn build_column_segment(
    col_sst: &crate::storage::lsm::columnar::ColumnarSSTable,
    col_idx: usize,
    num_rows: usize,
) -> Result<ColumnarSegment> {
    use crate::storage::lsm::columnar::ColumnTypeTag;
    col_sst.load_full_keys()?;
    let tag = col_sst.column_tags.get(col_idx);
    match tag {
        Some(ColumnTypeTag::Vector) => {
            // read_vectors returns (row_id, vec) pairs with NULL and deleted
            // rows skipped; scatter_by_row_id maps them back exactly.
            let decoded = col_sst.read_vectors(col_idx)?;
            Ok(ColumnarSegment::Vector(col_sst.scatter_by_row_id(&decoded)))
        }
        Some(ColumnTypeTag::Spatial) => {
            let decoded = col_sst.try_read_spatial(col_idx)?;
            Ok(ColumnarSegment::Spatial(
                col_sst.scatter_by_row_id(&decoded),
            ))
        }
        Some(ColumnTypeTag::Text) => Ok(ColumnarSegment::Text(col_sst.read_text(col_idx)?)),
        // 🔖 BLOB rides the text layout; consumers dispatch on the schema's
        // ColumnType::Blob to decode verbatim bytes (see the Text arms above).
        Some(ColumnTypeTag::Blob) => Ok(ColumnarSegment::Text(col_sst.read_binary(col_idx)?)),
        // 🚨 Column doesn't exist in this SSTable (e.g. it was added by a prior
        // ALTER TABLE ADD COLUMN, but this on-disk SSTable predates it). Reading
        // it via read_text/read_fixed would OOB column_index or misinterpret an
        // unrelated column's bytes ("Text segment too short"). Return an
        // all-NULL segment — every row sees NULL for the new column, which is the
        // correct "new column on pre-existing rows" semantics.
        None => Ok(ColumnarSegment::null_for(num_rows)),
        // Fallback for fixed-width tags (Integer/Float/Bool/Timestamp). These
        // share the read_fixed_i64 reader; build_row reinterprets by col_type.
        Some(_) => Ok(ColumnarSegment::Fixed(
            col_sst.read_fixed_i64_lenient(col_idx)?,
        )),
    }
}

/// Streaming iterator over a columnar SSTable. Yields one row at a time
/// as Vec<Value>, avoiding full materialization.
pub struct ColumnarScanIterator {
    row_map: crate::storage::lsm::columnar::RowMap,
    segments: Vec<ColumnarSegment>,
    col_types: Vec<crate::types::ColumnType>,
    current_idx: usize,
    num_rows: usize,
    /// Pre-computed matching row indices (for filtered scans). If None, scan all.
    pub match_filter: Option<Vec<usize>>,
}

impl Iterator for ColumnarScanIterator {
    type Item = Vec<crate::types::Value>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(ref matches) = self.match_filter {
            // Filtered scan: yield the next matching row. `next()` returns one
            // item per call, so we advance current_idx until we find a row to
            // emit (skipping nothing here — matches already holds live rows).
            if let Some(&row_idx) = matches.get(self.current_idx) {
                self.current_idx += 1;
                return Some(self.build_row(row_idx));
            }
            None
        } else {
            // Full scan: yield all non-deleted rows
            while self.current_idx < self.num_rows {
                let idx = self.current_idx;
                self.current_idx += 1;
                if self.row_map.is_deleted(idx) {
                    continue;
                }
                return Some(self.build_row(idx));
            }
            None
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if let Some(ref m) = self.match_filter {
            let rem = m.len().saturating_sub(self.current_idx);
            (rem, Some(m.len()))
        } else {
            let rem = self.num_rows.saturating_sub(self.current_idx);
            (rem, Some(self.num_rows))
        }
    }
}

impl ColumnarScanIterator {
    pub(crate) fn build_row(&self, idx: usize) -> Vec<crate::types::Value> {
        let mut row = Vec::with_capacity(self.col_types.len());
        for (col_idx, ct) in self.col_types.iter().enumerate() {
            let val = match &self.segments[col_idx] {
                ColumnarSegment::Fixed(f) => match ct {
                    crate::types::ColumnType::Integer => {
                        f.get_i64(idx).map(crate::types::Value::Integer)
                    }
                    crate::types::ColumnType::Float => {
                        f.get_f64(idx).map(crate::types::Value::Float)
                    }
                    crate::types::ColumnType::Boolean => {
                        f.get_bool(idx).map(crate::types::Value::Bool)
                    }
                    _ => None,
                }
                .unwrap_or(crate::types::Value::Null),
                ColumnarSegment::Text(t) => {
                    // 🔖 BLOB columns ride the text layout — verbatim bytes.
                    if matches!(ct, crate::types::ColumnType::Blob) {
                        t.get_bytes(idx)
                            .map(|b| {
                                crate::types::Value::Blob(crate::types::ArcBytes::new(b.to_vec()))
                            })
                            .unwrap_or(crate::types::Value::Null)
                    } else {
                        t.get_str(idx)
                            .map(|s| {
                                crate::types::Value::Text(crate::types::ArcString(
                                    std::sync::Arc::from(s),
                                ))
                            })
                            .unwrap_or(crate::types::Value::Null)
                    }
                }
                ColumnarSegment::Vector(cols) => cols
                    .get(idx)
                    .cloned()
                    .flatten()
                    .map(|v| {
                        crate::types::Value::Vector(crate::types::ArcVec(std::sync::Arc::from(v)))
                    })
                    .unwrap_or(crate::types::Value::Null),
                ColumnarSegment::Spatial(cols) => cols
                    .get(idx)
                    .cloned()
                    .flatten()
                    .map(|g| crate::types::Value::Spatial(std::boxed::Box::new(g)))
                    .unwrap_or(crate::types::Value::Null),
                ColumnarSegment::AllNull => crate::types::Value::Null,
            };
            row.push(val);
        }
        row
    }
}

/// Unlike `TableRawStreamingIterator` (which copies `bytes.to_vec()` per row),
/// this iterator borrows the shared block Arc data, eliminating the per-row memcpy.
pub struct TableDecodeStreamingIterator {
    lsm_iter: crate::storage::lsm::MergingIterator,
    decode_ctx: crate::storage::row_format::SchemaDecodeContext,
    use_raw: bool,
}

impl TableDecodeStreamingIterator {
    /// Decode the next row directly into `out`. Returns `Some(Ok(row_id))` on success.
    /// The caller is responsible for clearing `out` before each call (or it appends).
    pub fn decode_next_into(
        &mut self,
        out: &mut Vec<crate::types::Value>,
    ) -> Option<Result<RowId>> {
        if self.use_raw {
            loop {
                match self.lsm_iter.next_raw() {
                    Some(Ok((composite_key, _ts, deleted, vb))) => {
                        if deleted {
                            continue;
                        }
                        if vb.len == 0 {
                            continue;
                        }
                        let row_id = (composite_key & 0xFFFFFFFF) as RowId;
                        match self.decode_ctx.decode_row_into(out, vb.as_slice()) {
                            Ok(()) => return Some(Ok(row_id)),
                            Err(e) => return Some(Err(e)),
                        }
                    }
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                }
            }
        }
        // Standard path (no raw_sst)
        loop {
            match self.lsm_iter.next() {
                Some(Ok((composite_key, value))) => {
                    if value.deleted {
                        continue;
                    }
                    let row_id = (composite_key & 0xFFFFFFFF) as RowId;
                    let data = match &value.data {
                        crate::storage::lsm::ValueData::Inline(bytes) => bytes.as_slice(),
                        crate::storage::lsm::ValueData::Blob(_) => {
                            return Some(Err(StorageError::InvalidData(
                                "Blob references should be resolved by LSM engine".into(),
                            )));
                        }
                    };
                    match self.decode_ctx.decode_row_into(out, data) {
                        Ok(()) => return Some(Ok(row_id)),
                        Err(e) => return Some(Err(e)),
                    }
                }
                Some(Err(e)) => return Some(Err(e)),
                None => return None,
            }
        }
    }
}

/// Streaming iterator that only decodes specified columns.
/// Owns a reusable decode buffer — no lifetime constraints on the iterator.
pub struct TableRowPartialIterator {
    lsm_iter: crate::storage::lsm::MergingIterator,
    col_types: Vec<crate::types::ColumnType>,
    fixed_count: usize,
    col_positions: Vec<usize>,
    out_buf: Vec<Value>,
}

impl Iterator for TableRowPartialIterator {
    type Item = Result<(RowId, Vec<Value>)>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.lsm_iter.next() {
            Some(Ok((composite_key, value))) => {
                let row_id = (composite_key & 0xFFFFFFFF) as RowId;
                let data = match &value.data {
                    crate::storage::lsm::ValueData::Inline(bytes) => bytes.as_slice(),
                    crate::storage::lsm::ValueData::Blob(_) => {
                        return Some(Err(StorageError::InvalidData(
                            "Blob references should be resolved by LSM engine".into(),
                        )));
                    }
                };
                match crate::storage::row_format::decode_fast_partial_into(
                    data,
                    &self.col_types,
                    self.fixed_count,
                    &self.col_positions,
                    &mut self.out_buf,
                ) {
                    Ok(_) => {
                        // Take the buffer contents — avoids cloning values.
                        // out_buf becomes empty Vec (preserving allocation for next row).
                        let projected = std::mem::take(&mut self.out_buf);
                        Some(Ok((row_id, projected)))
                    }
                    Err(e) => Some(Err(e)),
                }
            }
            Some(Err(e)) => Some(Err(e)),
            None => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::types::Value;
    use crate::Database;
    use tempfile::TempDir;

    fn setup() -> (Database, TempDir) {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, val INT)")
            .unwrap();
        (db, dir)
    }

    fn select_rows(db: &Database, sql: &str) -> Vec<Vec<Value>> {
        use crate::sql::QueryResult;
        match db.execute(sql).unwrap().materialize().unwrap() {
            QueryResult::Select { rows, .. } => rows,
            other => panic!("Expected Select, got {:?}", other),
        }
    }

    #[test]
    fn test_insert_and_select_pk() {
        let (db, _dir) = setup();
        db.execute("INSERT INTO t VALUES (1, 'alice', 100)")
            .unwrap();
        let rows = select_rows(&db, "SELECT * FROM t WHERE id = 1");
        assert_eq!(rows[0][0], Value::Integer(1));
        assert_eq!(
            rows[0][1],
            Value::Text(crate::types::ArcString::from("alice"))
        );
        assert_eq!(rows[0][2], Value::Integer(100));
    }

    #[test]
    fn test_insert_many_count() {
        let (db, _dir) = setup();
        for i in 0..100i64 {
            db.execute(&format!(
                "INSERT INTO t VALUES ({}, 'n{}', {})",
                i,
                i,
                i * 10
            ))
            .unwrap();
        }
        assert_eq!(
            select_rows(&db, "SELECT COUNT(*) FROM t")[0][0],
            Value::Integer(100)
        );
    }

    #[test]
    fn test_update_value() {
        let (db, _dir) = setup();
        db.execute("INSERT INTO t VALUES (1, 'alice', 100)")
            .unwrap();
        db.execute("UPDATE t SET name = 'bob', val = 200 WHERE id = 1")
            .unwrap();
        let rows = select_rows(&db, "SELECT name, val FROM t WHERE id = 1");
        assert_eq!(
            rows[0][0],
            Value::Text(crate::types::ArcString::from("bob"))
        );
        assert_eq!(rows[0][1], Value::Integer(200));
    }

    #[test]
    fn test_delete_removes_row() {
        let (db, _dir) = setup();
        db.execute("INSERT INTO t VALUES (1, 'a', 1)").unwrap();
        db.execute("INSERT INTO t VALUES (2, 'b', 2)").unwrap();
        db.execute("DELETE FROM t WHERE id = 1").unwrap();
        assert_eq!(
            select_rows(&db, "SELECT COUNT(*) FROM t")[0][0],
            Value::Integer(1)
        );
        assert_eq!(select_rows(&db, "SELECT * FROM t WHERE id = 2").len(), 1);
    }

    #[test]
    fn test_insert_null_columns() {
        let (db, _dir) = setup();
        db.execute("INSERT INTO t VALUES (1, NULL, NULL)").unwrap();
        let rows = select_rows(&db, "SELECT * FROM t WHERE id = 1");
        assert_eq!(rows[0][1], Value::Null);
        assert_eq!(rows[0][2], Value::Null);
    }

    #[test]
    fn test_order_by_asc() {
        let (db, _dir) = setup();
        for i in 0..10i64 {
            db.execute(&format!("INSERT INTO t VALUES ({}, '', {})", i, i * 10))
                .unwrap();
        }
        let rows = select_rows(&db, "SELECT id FROM t ORDER BY id ASC");
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row[0], Value::Integer(i as i64));
        }
    }

    #[test]
    fn test_partial_column_scan_select() {
        let (db, _dir) = setup();
        db.execute("INSERT INTO t VALUES (1, 'x', 10)").unwrap();
        db.execute("INSERT INTO t VALUES (2, 'y', 20)").unwrap();
        let rows = select_rows(&db, "SELECT id, val FROM t ORDER BY id ASC");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], vec![Value::Integer(1), Value::Integer(10)]);
        assert_eq!(rows[1], vec![Value::Integer(2), Value::Integer(20)]);
    }
}

#[cfg(test)]
mod key_space_tests {
    use crate::types::Value;
    use crate::Database;
    use std::sync::atomic::Ordering;
    use tempfile::TempDir;

    fn exec(db: &Database, sql: &str) {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    fn said(db: &Database, sql: &str) -> String {
        match db.execute(sql) {
            Ok(_) => "Ok".to_string(),
            Err(e) => e.to_string(),
        }
    }

    /// The first column of every row.
    fn column(db: &Database, sql: &str) -> Vec<i64> {
        db.query(sql)
            .unwrap()
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(i) => *i,
                other => panic!("{other:?}"),
            })
            .collect()
    }

    /// A table without an integer primary key keeps its rows under ids the
    /// database hands out — 32 bits wide, like every key (see `pk_key`). Past
    /// the last one the insert is refused; until 0.18.8 the row took the key of
    /// another.
    #[test]
    fn a_table_without_a_primary_key_stops_at_its_last_row_id() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let db = Database::create(root).unwrap();
        exec(&db, "CREATE TABLE t (a INT)");
        let last = crate::database::pk_key::KEY_COUNT as u64 - 2;
        db.engine().next_row_id.store(last, Ordering::SeqCst);
        exec(&db, "INSERT INTO t VALUES (0)");
        exec(&db, "INSERT INTO t VALUES (1)");
        let err = said(&db, "INSERT INTO t VALUES (2)");
        assert!(
            err.contains("row ids exhausted at 4294967296") && err.contains("32 bits"),
            "{err}"
        );
        assert_eq!(column(&db, "SELECT COUNT(*) FROM t"), vec![2]);
        db.checkpoint().unwrap();
        db.close().unwrap();
        // The two rows are where their ids say, at the top of the key space.
        let db = Database::open(root).unwrap();
        assert_eq!(column(&db, "SELECT a FROM t ORDER BY a"), vec![0, 1]);
        db.close().unwrap();
    }

    /// A counter that is behind anyway — the one a database written by an
    /// earlier release comes with — skips the keys in use on every path that
    /// hands ids out: one row, a few rows, a bulk batch.
    #[test]
    fn a_counter_that_is_behind_skips_the_keys_in_use() {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        exec(
            &db,
            "CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
        );
        for v in 0..5 {
            exec(&db, &format!("INSERT INTO g (v) VALUES ({v})"));
        }
        let counter =
            std::sync::Arc::clone(db.engine().table_auto_increment.get("g").unwrap().value());

        counter.store(2, Ordering::SeqCst);
        exec(&db, "INSERT INTO g (v) VALUES (10)");
        assert_eq!(column(&db, "SELECT id FROM g WHERE v = 10"), vec![6]);

        counter.store(3, Ordering::SeqCst);
        exec(&db, "INSERT INTO g (v) VALUES (11), (12), (13)");
        assert_eq!(
            column(&db, "SELECT id FROM g WHERE v BETWEEN 11 AND 13 ORDER BY v"),
            vec![7, 8, 9]
        );

        counter.store(4, Ordering::SeqCst);
        let batch: Vec<String> = (0..100).map(|i| format!("({})", 1000 + i)).collect();
        exec(
            &db,
            &format!("INSERT INTO g (v) VALUES {}", batch.join(", ")),
        );
        let bulk = db
            .query("SELECT MIN(id), MAX(id), COUNT(*) FROM g WHERE v >= 1000")
            .unwrap();
        assert_eq!(
            bulk[0],
            vec![Value::Integer(10), Value::Integer(109), Value::Integer(100)]
        );
        // No id was taken that no row got: the next one is the one after.
        exec(&db, "INSERT INTO g (v) VALUES (20)");
        assert_eq!(column(&db, "SELECT id FROM g WHERE v = 20"), vec![110]);

        // Every row that was there is still there, under its own key.
        assert_eq!(
            column(&db, "SELECT v FROM g WHERE id <= 5 ORDER BY id"),
            vec![0, 1, 2, 3, 4]
        );
        assert_eq!(column(&db, "SELECT COUNT(*) FROM g"), vec![110]);
        db.close().unwrap();
    }

    /// `doctor` finds a row no lookup by primary key finds: one stored under
    /// a key that is not its primary key's — what 0.18.7's UPDATE of an
    /// AUTO_INCREMENT id left — or under the low bits of a key beyond 32 bits.
    /// A healthy table has no such check at all.
    #[test]
    fn doctor_reports_rows_no_lookup_by_primary_key_finds() {
        use crate::database::doctor::DoctorOptions;
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        exec(
            &db,
            "CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
        );
        exec(&db, "CREATE TABLE h (id INT PRIMARY KEY, v INT)");
        exec(&db, "INSERT INTO h VALUES (1, 1)");
        exec(&db, "INSERT INTO g (v) VALUES (0)");
        db.checkpoint().unwrap();
        let deep = DoctorOptions {
            verify_segment_files: true,
        };
        let names = |db: &Database| -> Vec<String> {
            db.doctor_with_options(&deep)
                .checks
                .iter()
                .filter(|c| c.name.ends_with(".keys"))
                .map(|c| format!("{} [{}] {}", c.name, c.status.label(), c.detail))
                .collect()
        };
        assert!(names(&db).is_empty(), "{:?}", names(&db));

        // What 0.18.7 left: the row under key 1, with id 100 inside.
        let engine = db.engine();
        let store = engine.get_or_create_col_segment_store("g", &[]).unwrap();
        let table_id = engine.table_registry.get_table_id("g").unwrap() as u64;
        store
            .append_row_ref(
                (table_id << 32) | 1,
                0,
                &[Value::Integer(100), Value::Integer(0)],
            )
            .unwrap();
        store
            .append_row_ref(
                (table_id << 32) | 2,
                0,
                &[Value::Integer(4294967298), Value::Integer(1)],
            )
            .unwrap();
        db.checkpoint().unwrap();
        let found = names(&db);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].starts_with("table.g.keys [FAIL]"), "{found:?}");
        assert!(
            found[0].contains("row stored under 1 has primary key 100")
                && found[0].contains("row stored under 2 has primary key 4294967298")
                && found[0].contains("1 row(s) have an integer primary key beyond 32 bits")
                && found[0]
                    .contains("1 row(s) are stored under a key that is not their primary key's"),
            "{found:?}"
        );
        // The shallow report does not read the tables.
        assert!(db
            .doctor()
            .checks
            .iter()
            .all(|c| !c.name.ends_with(".keys")));
        db.close().unwrap();
    }

    /// `doctor` finds a primary key that is on more than one row of a table
    /// that is not stored under its key — what a duplicate went in as before
    /// 0.18.8, when such a table did not check its key after a reopen.
    #[test]
    fn doctor_reports_a_key_that_is_on_more_than_one_row() {
        use crate::database::doctor::DoctorOptions;
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        exec(&db, "CREATE TABLE s (k TEXT PRIMARY KEY, v INT)");
        exec(&db, "INSERT INTO s VALUES ('a', 1)");
        exec(&db, "INSERT INTO s VALUES ('b', 2)");
        // What an earlier release left: a second row under the key 'a', at
        // another row id.
        let engine = db.engine();
        let store = engine.get_or_create_col_segment_store("s", &[]).unwrap();
        let table_id = engine.table_registry.get_table_id("s").unwrap() as u64;
        store
            .append_row_ref(
                (table_id << 32) | 50,
                0,
                &[Value::Text("a".into()), Value::Integer(7)],
            )
            .unwrap();
        db.checkpoint().unwrap();
        let deep = DoctorOptions {
            verify_segment_files: true,
        };
        let found: Vec<String> = db
            .doctor_with_options(&deep)
            .checks
            .iter()
            .filter(|c| c.name.ends_with(".keys"))
            .map(|c| format!("{} [{}] {}", c.name, c.status.label(), c.detail))
            .collect();
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(
            found[0]
                .starts_with("table.s.keys [FAIL] 1 primary key value(s) are on more than one row")
                && found[0].contains("Text(ArcString(\"a\"))"),
            "{found:?}"
        );
        db.close().unwrap();
    }

    /// A table from an earlier release has no index on its primary key column;
    /// `open()` builds one, and from then on the key is refused a second time.
    #[test]
    fn open_builds_the_index_of_a_key_that_has_none() {
        use crate::database::index_metadata::IndexType;
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        {
            let db = Database::create(root).unwrap();
            exec(&db, "CREATE TABLE t (k TEXT PRIMARY KEY, v INT)");
            exec(&db, "INSERT INTO t VALUES ('a', 1)");
            exec(&db, "INSERT INTO t VALUES ('b', 2)");
            // What an earlier release left: the table, its rows, no index.
            let engine = db.engine();
            let path = engine.column_index_path("t.k");
            engine.index_registry.remove("t.k").unwrap();
            engine.column_indexes.remove("t.k");
            db.checkpoint().unwrap();
            db.close().unwrap();
            std::fs::remove_file(path).unwrap();
        }
        let db = Database::open(root).unwrap();
        assert!(db
            .engine()
            .index_registry
            .find_by_column("t", "k", IndexType::Column)
            .is_some());
        let err = said(&db, "INSERT INTO t VALUES ('a', 9)");
        assert!(err.contains("Duplicate primary key"), "{err}");
        let err = said(&db, "INSERT INTO t VALUES ('c', 3), ('b', 9)");
        assert!(err.contains("duplicate primary key"), "{err}");
        exec(&db, "INSERT INTO t VALUES ('c', 3)");
        assert_eq!(
            db.query("SELECT v FROM t WHERE k = 'c'").unwrap(),
            vec![vec![Value::Integer(3)]]
        );
        assert_eq!(column(&db, "SELECT COUNT(*) FROM t"), vec![3]);
        db.close().unwrap();
    }
}
