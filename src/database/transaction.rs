//! Transaction Operations (MVCC & Savepoints)
//!
//! Provides ACID transactions with snapshot isolation.
//! Transactional writes are buffered in the coordinator's write_set until commit,
//! then flushed to WAL and LSM atomically. Rollback simply discards the write_set.

use std::sync::Arc;

use crate::database::core::MoteDB;
use crate::txn::{wal::WALRecord, IsolationLevel};
use crate::types::{PartitionId, Row, RowId, Value};
use crate::{Result, StorageError};

type TransactionId = u64;

/// Transaction statistics
#[derive(Debug, Clone)]
pub struct TransactionStats {
    pub active_transactions: u64,
    pub total_committed: u64,
    pub total_versions: u64,
    pub total_rows_with_versions: u64,
    pub avg_versions_per_row: f64,
}

impl MoteDB {
    /// Begin a transaction with default isolation level (Read Committed)
    pub fn begin_transaction(&self) -> Result<TransactionId> {
        ensure_open!(self);
        let txn_id = self.txn_coordinator.begin(IsolationLevel::ReadCommitted)?;
        self.wal.log_begin(0, txn_id, 0)?;
        Ok(txn_id)
    }

    /// Insert a row within a transaction. The row is buffered in the coordinator's
    /// write_set and NOT written to LSM until commit. This is the transaction-safe
    /// alternative to `insert_row_to_table`.
    pub fn insert_row_with_txn(
        &self,
        table_name: &str,
        txn_id: TransactionId,
        mut row: Row,
    ) -> Result<RowId> {
        ensure_open!(self);
        let schema = self.table_registry.get_table(table_name)?;
        // 🔴 0.18.8: an integer primary key the table cannot store by key (see
        // `pk_key`) — said here, at the statement.
        crate::database::pk_key::check_rows(table_name, &schema, std::slice::from_ref(&row))?;

        // 🔴 0.18.8: said here, at the statement — not at COMMIT, with the
        // transaction's work already buffered (see `refuse_writes_to_table`).
        self.refuse_writes_to_table(table_name)?;

        // Ensure row has enough slots for AUTO_INCREMENT PK column before validation
        if schema.is_primary_key_auto_increment() {
            if let Some(pk_col) = schema.primary_key().and_then(|n| schema.get_column(n)) {
                while row.len() <= pk_col.position {
                    row.push(Value::Null);
                }
            }
        }

        // Validate row against schema (before allocating ID to avoid waste on failure)
        schema
            .validate_row(&row)
            .map_err(|e| StorageError::InvalidData(format!("Row validation failed: {}", e)))?;

        // 🔴 0.18.8: an AUTO_INCREMENT table's row that carries its own integer
        // key keeps it. Until now the key was replaced by the next automatic
        // one — `INSERT INTO g VALUES (50, …)` inside a transaction stored the
        // row under 4 — and nothing checked whether the key was in use.
        let explicit_id: Option<i64> = if schema.is_primary_key_auto_increment() {
            schema
                .primary_key()
                .and_then(|n| schema.get_column(n))
                .and_then(|c| match row.get(c.position) {
                    Some(Value::Integer(i)) => Some(*i),
                    _ => None,
                })
        } else {
            None
        };

        // Primary key uniqueness check (same as non-transactional path)
        if !schema.is_primary_key_auto_increment() || explicit_id.is_some() {
            if let Some(pk_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    if let Some(pk_value) = row.get(pk_col.position) {
                        // 🔑 Round-10 (delete→re-INSERT in one txn): a PK whose
                        // row is deleted by a BUFFERED (pending) delete of THIS
                        // transaction is logically free — the storage row and
                        // the pk_lookup mapping still exist until commit, so
                        // the checks below would reject a legal re-INSERT with
                        // a bogus "Duplicate primary key".
                        let deleted_in_txn = {
                            let ctx = self.txn_coordinator.get_context(txn_id)?;
                            let pd = ctx.pending_deletes.read();
                            match pk_value {
                                Value::Integer(i) => {
                                    let rid = if *i >= 0 {
                                        *i as RowId
                                    } else {
                                        0x8000_0000u64 | (*i as u64 & 0x7FFF_FFFF)
                                    };
                                    pd.contains_key(&(table_name.to_string(), rid))
                                }
                                _ => pd.iter().any(|((t, _), old)| {
                                    t == table_name && old.get(pk_col.position) == Some(pk_value)
                                }),
                            }
                        };
                        if deleted_in_txn {
                            // Re-INSERT after a buffered DELETE in the same txn:
                            // legal (standard SQL). The storage row + pk_lookup
                            // mapping still exist until commit — skip the
                            // storage-level checks below. The write_set dup
                            // check still applies. Commit apply orders the
                            // tombstone BEFORE this insert (round-10) so every
                            // newest-wins reader (buf rposition, merge max-ts,
                            // WAL replay order) resolves to the live row.
                        } else {
                            let pk_key = crate::database::pk_cache::PkKey::from_value(pk_value);
                            let exists_in_cache = self
                                .pk_lookup
                                .get(table_name)
                                .map(|lookup| lookup.get_pk(&pk_key).is_some())
                                .unwrap_or(false);
                            if exists_in_cache {
                                return Err(StorageError::InvalidData(format!(
                                    "Duplicate primary key {:?} for table '{}'",
                                    pk_value, table_name
                                )));
                            }
                            // 🔑 Integer PK 的 row_id 恒等于 PK 值 —— 直接点查比
                            // query_by_column 更准：后者在无列索引时直接报错，
                            // 而 ColSegmentStore 表默认不建列索引，`if let Ok`
                            // 把错误吞掉后这条检查从未生效（冷缓存重开 + 事务
                            // INSERT 已存在主键被放行，COMMIT 后静默顶掉原行）。
                            if let crate::types::Value::Integer(pk_int) = pk_value {
                                let rid = if *pk_int >= 0 {
                                    *pk_int as RowId
                                } else {
                                    0x8000_0000u64 | (*pk_int as u64 & 0x7FFF_FFFF)
                                };
                                if self.get_table_row(table_name, rid)?.is_some() {
                                    return Err(StorageError::InvalidData(format!(
                                        "Duplicate primary key {:?} for table '{}'",
                                        pk_value, table_name
                                    )));
                                }
                            }
                            if let Ok(found) = self.query_by_column(table_name, pk_name, pk_value) {
                                if !found.is_empty() {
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
                            }
                        } // end !deleted_in_txn
                    }
                }
            }
        }

        // 🔑 同事务 write_set 查重：缓冲 INSERT 对上面的存储层检查不可见，
        // 第二次插入同一主键若不在此拦截，会按 (table, row_id) 键静默覆盖
        // write_set 里的前一行 —— COMMIT 后只剩一行且无任何报错（BUG #29）。
        if !schema.is_primary_key_auto_increment() || explicit_id.is_some() {
            if let Some(pk_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    if let Some(pk_value) = row.get(pk_col.position) {
                        let ctx = self.txn_coordinator.get_context(txn_id)?;
                        let ws = ctx.write_set.read();
                        let dup = match pk_value {
                            // Integer PK: row_id 由 PK 值决定 —— O(1) 键查
                            Value::Integer(i) => {
                                let rid = if *i >= 0 {
                                    *i as RowId
                                } else {
                                    0x8000_0000u64 | (*i as u64 & 0x7FFF_FFFF)
                                };
                                ws.contains_key(&(table_name.to_string(), rid))
                            }
                            // 其他类型 PK 的 row_id 来自 next_row_id —— 值扫描
                            _ => ws.iter().any(|((t, _), buffered)| {
                                t == table_name && buffered.get(pk_col.position) == Some(pk_value)
                            }),
                        };
                        if dup {
                            return Err(StorageError::InvalidData(format!(
                                "Duplicate primary key {:?} for table '{}'",
                                pk_value, table_name
                            )));
                        }
                    }
                }
            }
        }

        // Allocate row_id
        let row_id = if schema.is_primary_key_auto_increment() {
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
            if let Some(explicit) = explicit_id {
                // Same as the statement outside a transaction (see
                // `insert_row_to_table`): the key is the row id, and the
                // counter passes it.
                let _ = counter.fetch_max(explicit + 1, std::sync::atomic::Ordering::Relaxed);
                if explicit >= 0 {
                    let _ = self
                        .table_registry
                        .update_auto_increment_counter(table_name, explicit);
                }
                if let Some(pk_col) = schema.primary_key().and_then(|n| schema.get_column(n)) {
                    while row.len() <= pk_col.position {
                        row.push(Value::Null);
                    }
                    row[pk_col.position] = Value::Integer(explicit);
                }
                crate::database::pk_key::pk_row_id(explicit)
            } else {
                let id = self.next_free_auto_increment_id(table_name, &counter)?;
                if let Some(pk_col) = schema.primary_key().and_then(|n| schema.get_column(n)) {
                    while row.len() <= pk_col.position {
                        row.push(Value::Null);
                    }
                    row[pk_col.position] = Value::Integer(id);
                }
                id as RowId
            }
        } else {
            // 🔑 Non-AUTO_INCREMENT: use PK value as row_id (matching insert_row_to_table).
            // For Integer PKs, this enables O(log N) binary search in ColSegmentStore.
            // Negative PK values are mapped to high u32 range to avoid collision with
            // next_row_id-assigned row_ids (see crud.rs insert_row_to_table).
            if let Some(pk_name) = schema.primary_key() {
                if let Some(pk_col) = schema.get_column(pk_name) {
                    if matches!(pk_col.col_type, crate::types::ColumnType::Integer) {
                        if let Some(Value::Integer(pk_val)) = row.get(pk_col.position) {
                            if *pk_val >= 0 {
                                *pk_val as RowId
                            } else {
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
        // 🔴 0.18.8: an internal row id past the last of 2^32 would be the key of another
        // row at COMMIT (see `pk_key`).
        crate::database::pk_key::check_internal_row_id(table_name, row_id)?;

        // Add to transaction write_set — NOT written to WAL or LSM yet
        let ctx = self.txn_coordinator.get_context(txn_id)?;
        let mut write_set = ctx.write_set.write();
        write_set.insert((table_name.to_string(), row_id), row.clone());

        // Record delta for savepoint rollback
        let _ = self.txn_coordinator.record_write_delta(
            txn_id,
            crate::txn::coordinator::DeltaOperation::Insert(
                row_id,
                table_name.to_string(),
                Arc::new(row),
            ),
        );
        drop(write_set);

        Ok(row_id)
    }

    /// Commit a transaction. Flushes buffered writes to WAL, coordinator (MVCC), and LSM.
    pub fn commit_transaction(&self, txn_id: TransactionId) -> Result<()> {
        ensure_open!(self);
        // Get write_set WITHOUT holding the DashMap read guard across commit.
        // The coordinator's commit() also calls get_context() + write_set operations,
        // so holding ctx here causes a self-deadlock (RwLock read → write).
        let write_set = {
            let ctx = self.txn_coordinator.get_context(txn_id)?;
            let ws = ctx.write_set.read().clone();
            ws
        };
        // ctx dropped here — DashMap read guard released.

        // 🔴 0.18.8: before anything is taken or written. A table of this
        // transaction that takes no new rows — a segment of it is damaged, or
        // missing — refuses the COMMIT here, with everything it buffered
        // still buffered (ROLLBACK takes it back). Refused after the WAL was
        // written, as it was on 0.18.7, the transaction came back at the next
        // open as if it had been committed.
        {
            let ctx = self.txn_coordinator.get_context(txn_id)?;
            let mut tables: Vec<String> = write_set.keys().map(|(t, _)| t.clone()).collect();
            tables.extend(ctx.pending_updates.read().keys().map(|(t, _)| t.clone()));
            tables.extend(ctx.pending_deletes.read().keys().map(|(t, _)| t.clone()));
            drop(ctx);
            tables.sort();
            tables.dedup();
            for table in tables {
                self.refuse_writes_to_table(&table)?;
            }
        }

        // 🔒 M1/M2: drain buffered pending UPDATEs and DELETEs BEFORE
        // coordinator.commit — commit removes the context from active_txns,
        // so any get_context AFTER it fails with "Transaction not found"
        // (both drains are get_context callers). The early-return below
        // (empty write_set) must still apply pending writes (a txn of only
        // UPDATEs/DELETEs has no write_set rows).
        let pending = self.txn_coordinator.take_pending_updates(txn_id)?;
        let pending_deletes = self.txn_coordinator.take_pending_deletes(txn_id)?;
        if write_set.is_empty() && pending.is_empty() && pending_deletes.is_empty() {
            // Nothing to commit — still finalize
            self.txn_coordinator.commit(txn_id)?;
            return Ok(());
        }

        // 🔒 Serialize VALIDATION + storage application with autocommit
        // writes (round-7): validating outside the lock let two commits pass
        // first-committer-wins simultaneously, then serialize their applies —
        // the second silently overwrote the first (41/2000 lost in the
        // guarded repro). Autocommit UPDATE/DELETE hold write_lock for the
        // whole statement; in-txn UPDATE/DELETE hold it per statement, and
        // commit holds it from validation through apply.
        let _commit_write_guard = self.write_lock.lock();

        // 🔒 WW first-committer-wins (2026-10-24 round-7): buffered UPDATEs
        // and DELETEs bypass version_store (they apply at commit), so two
        // concurrent BEGIN/UPDATE/COMMIT loops on the same rows lost each
        // other's increments (last-committer-wins on stale snapshots —
        // measured exactly 1000/2000 lost in the minimal repro). Validate
        // every written row against the registry BEFORE any durable effect;
        // conflict ⇒ Err (caller rolls back / retries).
        {
            let (snapshot_ts, read_stamps) = self
                .txn_coordinator
                .get_context(txn_id)
                .map(|c| {
                    let rs = c.update_read_stamps.read().clone();
                    (c.snapshot.timestamp, rs)
                })
                .unwrap_or((0, Default::default()));
            let mut rows: Vec<(String, RowId)> =
                Vec::with_capacity(write_set.len() + pending.len() + pending_deletes.len());
            for (t, r) in write_set.keys() {
                rows.push((t.clone(), *r));
            }
            for (t, r) in pending.keys() {
                rows.push((t.clone(), *r));
            }
            for (t, r) in pending_deletes.keys() {
                rows.push((t.clone(), *r));
            }
            rows.sort();
            rows.dedup();
            // 🔑 SAME clock as snapshot timestamps (version_store). Conflict
            // anchor per row: the READ stamp when this txn's UPDATE read the
            // row (fallback: BEGIN snapshot) — closes the between-read-and-
            // commit window the BEGIN-only check missed.
            let stamp = self.txn_coordinator.allocate_stamp();
            // Stamps written by THIS attempt (for revert on conflict — a
            // leftover stamp made the suggested "retry" deterministically
            // fail again, and the retry silently committed an EMPTY
            // transaction because the pending maps were drained above).
            let mut stamped: Vec<((String, RowId), u64)> = Vec::new();
            for key in rows {
                let base = read_stamps.get(&key).copied().unwrap_or(snapshot_ts);
                let mut conflict = false;
                {
                    // 🔴 The entry guard MUST be scoped: reverting the stamps
                    // below does a nested get_mut on the same DashMap — doing
                    // it while this shard's guard is held self-deadlocks the
                    // commit path.
                    let mut e = self.row_commit_ts.entry(key.clone()).or_insert(0);
                    if *e > base {
                        conflict = true;
                    } else {
                        stamped.push((key.clone(), *e));
                        *e = stamp;
                    }
                }
                if conflict {
                    for (k, prev) in stamped.drain(..) {
                        if let Some(mut entry) = self.row_commit_ts.get_mut(&k) {
                            *entry = prev;
                        }
                    }
                    return Err(StorageError::Transaction(format!(
                        "Write-write conflict on {}.{} (txn {}): row committed by a concurrent transaction since it was read — ROLLBACK and replay the transaction (COMMIT already consumed its buffered writes, a retry would commit nothing)",
                        key.0, key.1, txn_id
                    )));
                }
            }
        }

        // 1. Commit in transaction coordinator FIRST (MVCC validation).
        //    If this fails, nothing is written to WAL — no orphaned records.
        let commit_ts = self.txn_coordinator.commit(txn_id)?;

        // 2+3. Write ALL data records to WAL — ONE batch per partition, a
        // single fsync for the whole transaction. 🔑 Record order (round-10):
        // Deletes → Inserts → Updates, matching the storage apply order. For
        // the only same-key co-presence (buffered DELETE + re-INSERT of the
        // same Integer PK), replay appends in WAL order and newest-wins by
        // last occurrence — the live re-inserted row must come AFTER its
        // tombstone.
        {
            use std::collections::HashMap;
            let mut by_partition: HashMap<PartitionId, Vec<WALRecord>> = HashMap::new();
            for ((table_name, row_id), old_row) in &pending_deletes {
                let partition = (*row_id % self.num_partitions as u64) as PartitionId;
                by_partition
                    .entry(partition)
                    .or_default()
                    .push(WALRecord::Delete {
                        table_name: table_name.clone(),
                        row_id: *row_id,
                        partition,
                        old_data: old_row.clone(),
                        txn_id,
                        timestamp: 0,
                    });
            }
            for ((table_name, row_id), row_data) in &write_set {
                let partition = (*row_id % self.num_partitions as u64) as PartitionId;
                by_partition
                    .entry(partition)
                    .or_default()
                    .push(WALRecord::Insert {
                        table_name: table_name.clone(),
                        row_id: *row_id,
                        partition,
                        data: row_data.clone(),
                        txn_id,
                    });
            }
            for ((table_name, row_id), (old_row, new_row)) in &pending {
                let partition = (*row_id % self.num_partitions as u64) as PartitionId;
                by_partition
                    .entry(partition)
                    .or_default()
                    .push(WALRecord::Update {
                        table_name: table_name.clone(),
                        row_id: *row_id,
                        partition,
                        old_data: old_row.clone(),
                        new_data: new_row.clone(),
                        txn_id,
                    });
            }
            for (partition, records) in by_partition {
                self.wal.batch_append(partition, records)?;
            }
        }

        // 4. Write WAL Commit record — AFTER all data records (round-8 rule:
        // data-first, marker-last, so an interleaved auto-checkpoint replay
        // never sees a marked-but-unwritten transaction).
        self.wal.log_commit(0, txn_id, commit_ts)?;

        // 4. Flush all rows to LSM atomically via batch_put
        // Skip LSM batch_put (backpressure deadlock). Write to ColSegmentStore
        // instead (SELECT reads from there, not LSM for columnar tables).
        // LSM write happens asynchronously via WAL checkpoint.
        let mut kvs: Vec<(u64, crate::storage::lsm::Value)> = Vec::with_capacity(write_set.len());
        for ((table_name, row_id), row_data) in &write_set {
            let composite_key = self.make_composite_key(table_name, *row_id);
            let tbl_schema = self.table_registry.get_table(table_name)?;
            let col_types = tbl_schema.col_types();
            let raw = crate::storage::row_format::encode(row_data, col_types).or_else(|_| {
                bincode::serialize(row_data)
                    .map_err(|e| StorageError::Serialization(format!("Row encode failed: {}", e)))
            })?;
            let ts = self
                .write_lsn
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            kvs.push((composite_key, crate::storage::lsm::Value::new(raw, ts)));
        }
        // Skip LSM batch_put (pre-existing backpressure deadlock with async flush).
        // Data is in WAL (for crash recovery). For columnar tables, the first
        // INSERT (pre-BEGIN) already wrote ColSegmentStore. The transaction's
        // second INSERT data is in WAL only — it will be replayed on checkpoint.
        //
        // 🔒 Round-10 txn-atomic storage apply: append ALL of this
        // transaction's mutations per table in ONE write_buf critical section
        // (write_set inserts + pending updates + pending deletes). The old
        // per-row appends let a concurrent reader's flush drain BETWEEN a
        // multi-row transaction's rows — segments briefly held HALF the
        // transaction and segments-only readers (vectorized M1 aggregates,
        // text scans) observed the torn state (SUM read 3001 mid-transfer).
        {
            use std::collections::HashMap;
            // (table → ops); ops order: inserts → updates → deletes so a
            // same-key tombstone lands on top (newest-wins by last position).
            let mut by_table: HashMap<&str, Vec<(u64, u64, bool, Row)>> = HashMap::new();
            let mut overlap_tables: HashMap<&str, bool> = HashMap::new();
            let key_of = |table_name: &str, row_id: RowId| -> u64 {
                let table_id = self.table_registry.get_table_id(table_name).unwrap_or(0) as u64;
                (table_id << 32) | (row_id & 0xFFFFFFFF)
            };
            // 🔑 Op order = deletes → inserts → updates, with ts allocated in
            // the same order. The only same-key co-presence is a buffered
            // DELETE followed by a re-INSERT of the same Integer PK (same
            // composite key): the tombstone must precede the insert so every
            // newest-wins reader (buf rposition, merge max-ts, WAL replay
            // order) resolves to the LIVE re-inserted row.
            for ((table_name, row_id), old_row) in &pending_deletes {
                let ts = self
                    .write_lsn
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                by_table.entry(table_name).or_default().push((
                    key_of(table_name, *row_id),
                    ts,
                    true,
                    old_row.clone(),
                ));
                *overlap_tables.entry(table_name).or_insert(false) = true;
            }
            for ((table_name, row_id), row_data) in &write_set {
                let ts = self
                    .write_lsn
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                by_table.entry(table_name).or_default().push((
                    key_of(table_name, *row_id),
                    ts,
                    false,
                    row_data.clone(),
                ));
            }
            for ((table_name, row_id), (_old_row, new_row)) in &pending {
                let ts = self
                    .write_lsn
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                by_table.entry(table_name).or_default().push((
                    key_of(table_name, *row_id),
                    ts,
                    false,
                    new_row.clone(),
                ));
                *overlap_tables.entry(table_name).or_insert(false) = true;
            }
            for (table_name, ops) in by_table {
                if ops.is_empty() {
                    continue;
                }
                let schema = self.table_registry.get_table(table_name)?;
                let store = self.get_or_create_col_segment_store(table_name, schema.col_types())?;
                let mark = *overlap_tables.get(table_name).unwrap_or(&false);
                // The WAL commit marker is already durable at this point, so a
                // failure here must surface: a swallowed error returned Ok with
                // the rows invisible to every segment-store reader until the
                // next WAL replay — and gone for good once a checkpoint
                // truncated the WAL.
                store.append_txn_ops(&ops, mark).map_err(|e| {
                    StorageError::Transaction(format!(
                        "commit of txn {txn_id} is durable in the WAL but applying {} op(s) to \
                         table '{table_name}' failed: {e}; reopen the database to replay it",
                        ops.len()
                    ))
                })?;
            }
        }

        // Update caches so the data is visible to queries via row_cache.
        for ((table_name, row_id), row_data) in &write_set {
            self.row_cache
                .put(table_name.to_string(), *row_id, row_data.clone());

            // Timestamp index maintenance (query visibility before flush).
            self.index_row_timestamp(row_data, *row_id);

            let tbl_schema = self.table_registry.get_table(table_name)?;
            if let Some(pk_name) = tbl_schema.primary_key() {
                if let Some(pk_col) = tbl_schema.get_column(pk_name) {
                    if let Some(pk_value) = row_data.get(pk_col.position) {
                        let pk_key = crate::database::pk_cache::PkKey::from_value(pk_value);
                        if let Some(lookup) = self.pk_lookup.get(table_name) {
                            lookup.insert(pk_key, *row_id);
                        }
                    }
                }
            }

            self.table_row_count
                .entry(table_name.to_string())
                .or_insert_with(|| Arc::new(std::sync::atomic::AtomicU64::new(0)))
                .value()
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }

        // 5. Vector / text / spatial indexes, per table, now that the rows are
        // committed. Previously nothing maintained them for transactional
        // INSERTs (the SQL layer only patched multi-row vector inserts, and did
        // so *before* commit, so a ROLLBACK left ghost vectors in the index).
        {
            use std::collections::HashMap;
            let mut by_table: HashMap<&str, (Vec<RowId>, Vec<&Row>)> = HashMap::new();
            for ((table_name, row_id), row_data) in &write_set {
                let e = by_table.entry(table_name.as_str()).or_default();
                e.0.push(*row_id);
                e.1.push(row_data);
            }
            for (table_name, (row_ids, rows)) in by_table {
                if let Ok(schema) = self.table_registry.get_table(table_name) {
                    self.batch_update_secondary_indexes(table_name, &schema, &row_ids, &rows);
                }
            }
        }

        // 6. 🔒 M1 buffered pending UPDATEs of storage-resident rows: apply
        // the new versions now (newest-wins append), maintain indexes via the
        // shared old→new delta helper, and log proper WAL Update records
        // carrying the REAL txn_id so crash recovery honors the Commit
        // marker (the old in-place path logged txn_id=0 — uncommitted
        // transactional writes were replayed as committed).
        if !pending.is_empty() {
            // WAL records already written BEFORE the Commit marker (round-8
            // reorder); only the storage apply + index/cache maintenance
            // remains here.
            for ((table_name, row_id), (old_row, new_row)) in &pending {
                // Storage append is done by the txn-atomic batch phase above
                // (round-10). Cache + index delta only:
                let tbl_schema = self.table_registry.get_table(table_name)?;
                self.row_cache
                    .put(table_name.to_string(), *row_id, new_row.clone());
                self.update_indexes_for_row(
                    table_name,
                    &tbl_schema,
                    *row_id,
                    *row_id, // no PK relocation in the buffered path
                    old_row,
                    new_row,
                );
            }
        }

        // 7. 🔒 M2 buffered pending DELETEs: tombstone in the store + proper
        // WAL Delete records with the REAL txn_id + secondary index removal.
        if !pending_deletes.is_empty() {
            // WAL Delete records already written BEFORE the Commit marker
            // (round-8 reorder); storage tombstones are applied by the
            // txn-atomic batch phase above (round-10). Cache + index removal:
            //
            // 🔴 0.18.8: the column index entries are collected per table and
            // dropped once per index after the rows (`delete_rows_batch`).
            use std::collections::HashMap;
            let mut removals: HashMap<&str, _> = HashMap::new();
            for ((table_name, row_id), old_row) in &pending_deletes {
                let tbl_schema = self.table_registry.get_table(table_name)?;
                let removal = match removals.entry(table_name.as_str()) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        e.insert(self.column_index_removal(table_name)?)
                    }
                };
                removal.add(*row_id, old_row);
                // Cache + index removal (reuse the update helper with the new
                // row = all-NULL? No — a NULL row would try re-inserting into
                // indexes. Use the delete-specific removal: point each index
                // at the old values for removal.)
                self.remove_row_from_indexes(table_name, &tbl_schema, *row_id, old_row, false);
                self.row_cache.invalidate(table_name, *row_id);
                // 🔒 PK cache removal — delete_row_impl (autocommit) does this
                // at its step 7.2; the buffered commit apply must too, or a
                // re-INSERT of the same PK hits a stale insert_if_absent
                // reservation and fails with a bogus "Duplicate primary key".
                if !tbl_schema.is_primary_key_auto_increment() {
                    if let Some(pk_name) = tbl_schema.primary_key() {
                        if let Some(pk_col) = tbl_schema.get_column(pk_name) {
                            if let Some(pk_value) = old_row.get(pk_col.position) {
                                if let Some(lookup) = self.pk_lookup.get(table_name) {
                                    lookup.remove_pk(
                                        &crate::database::pk_cache::PkKey::from_value(pk_value),
                                    );
                                }
                            }
                        }
                    }
                }
                if let Some(counter) = self.table_row_count.get(table_name) {
                    let _ = counter.fetch_update(
                        std::sync::atomic::Ordering::AcqRel,
                        std::sync::atomic::Ordering::Acquire,
                        |c| c.saturating_sub(1).into(),
                    );
                }
            }
            for (table_name, removal) in removals {
                self.remove_from_column_indexes(table_name, removal);
            }
        }

        // Skip cache population + timestamp index (they acquire locks that
        // interact with the background threads, causing the test to HUNG
        // during Drop). The data is safely in WAL (durability) and
        Ok(())
    }

    /// Rollback a transaction. Discards all buffered writes.
    pub fn rollback_transaction(&self, txn_id: TransactionId) -> Result<()> {
        ensure_open!(self);
        self.wal.log_rollback(0, txn_id)?;
        self.txn_coordinator.rollback(txn_id)
    }

    /// Get transaction statistics
    pub fn transaction_stats(&self) -> TransactionStats {
        let coord_stats = self.txn_coordinator.stats();
        let version_stats = self.version_store.stats();

        TransactionStats {
            active_transactions: coord_stats.active_transactions,
            total_committed: coord_stats.total_committed,
            total_versions: version_stats.total_versions,
            total_rows_with_versions: version_stats.total_rows,
            avg_versions_per_row: version_stats.avg_versions_per_row,
        }
    }

    // ==================== Savepoint API ====================

    /// Create a savepoint within the current transaction
    pub fn create_savepoint(&self, txn_id: TransactionId, name: String) -> Result<()> {
        self.txn_coordinator.create_savepoint(txn_id, name)
    }

    /// Rollback to a savepoint, discarding all changes after it
    pub fn rollback_to_savepoint(
        &self,
        txn_id: TransactionId,
        name: &str,
    ) -> Result<Vec<crate::txn::coordinator::DeltaOperation>> {
        self.txn_coordinator.rollback_to_savepoint(txn_id, name)
    }

    /// Release a savepoint without rolling back
    pub fn release_savepoint(&self, txn_id: TransactionId, name: &str) -> Result<()> {
        self.txn_coordinator.release_savepoint(txn_id, name)
    }
}
