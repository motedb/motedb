//! Column Value Index - Generic index for column equality/range queries
//!
//! Provides fast lookups for WHERE conditions like:
//! - WHERE col = value (point query)
//! - WHERE col >= start AND col <= end (range query)
//!
//! Uses B-Tree for persistent storage with efficient range queries.
//! Uses IndexMemBuffer for lock-free reads: writes go to an in-memory
//! BTreeMap, reads check the buffer first (no btree lock needed).
//!
//! Concurrency safety:
//! - `drain_lock`: serializes drain_immutable_to_btree to prevent thundering herd
//! - `tombstones`: tracks deleted keys to prevent resurrection from immutable buffers
//! - Reads collect from buffer + btree, then filter tombstones (no deadlock)
//!
//! Tombstone key normalization:
//! - BTreeKey serialization truncates value_bytes to 64 bytes (VALUE_DATA_SIZE)
//! - Tombstone keys are normalized to the same 64-byte prefix so that
//!   deserialized btree results match their tombstones correctly for long text

use crate::database::mem_buffer::IndexMemBuffer;
use crate::index::btree_generic::{BTreeKey, GenericBTree, GenericBTreeConfig};
use crate::index::cached_index::CachedIndex;
use crate::types::{RowId, Value};
use crate::{Result, StorageError};
use parking_lot::{Mutex, RwLock};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(feature = "rayon")]
use rayon::prelude::*;

/// Column Value Index configuration
#[derive(Debug, Clone)]
pub struct ColumnValueIndexConfig {
    /// Maximum page size in bytes
    pub max_page_size: usize,
    /// Cache size in pages
    pub cache_size: usize,
    /// In-memory buffer size for writes before draining to B+Tree (bytes)
    pub mem_buffer_size: usize,
    /// Minimum number of immutable buffers before draining to B+Tree.
    /// Higher values reduce B+Tree write amplification at the cost of memory.
    /// Default: 2 (drain only when 2+ immutable buffers accumulated).
    pub drain_threshold: usize,
}

impl Default for ColumnValueIndexConfig {
    fn default() -> Self {
        Self {
            max_page_size: 4096,
            cache_size: 1024,
            mem_buffer_size: 1024 * 1024, // 1MB
            drain_threshold: 2,
        }
    }
}

/// Compact key layout: [value_data: 64B zero-padded][row_id: 8B BE][value_len: 2B BE] = 74 bytes
/// - Integer/Float/Timestamp: value_data = 8 bytes BE + 56 bytes zero pad
/// - Text: value_data = up to 64 bytes UTF-8 + zero pad
/// - Bool: value_data = 1 byte + 63 bytes zero pad
const VALUE_DATA_SIZE: usize = 64;
const ROW_ID_SIZE: usize = 8;
const VALUE_LEN_SIZE: usize = 2;

/// Key for the B-Tree: (column_value, row_id)
/// value_bytes is a fixed 64-byte stack array — zero heap allocation on clone.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct IndexKey {
    value_bytes: [u8; VALUE_DATA_SIZE],
    row_id: RowId,
}

impl std::hash::Hash for IndexKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.value_bytes.hash(state);
        self.row_id.hash(state);
    }
}

/// Normalize an IndexKey for tombstone operations. With fixed-size value_bytes,
/// this is a simple stack copy — no heap allocation.
fn tombstone_key(key: &IndexKey) -> IndexKey {
    IndexKey {
        value_bytes: key.value_bytes,
        row_id: key.row_id,
    }
}

impl BTreeKey for IndexKey {
    fn serialize(&self) -> Vec<u8> {
        let key_size = Self::key_size();
        let mut result = vec![0u8; key_size];

        // Value data: copy VALUE_DATA_SIZE bytes as-is
        result[..VALUE_DATA_SIZE].copy_from_slice(&self.value_bytes[..]);

        // Row ID (big-endian for proper ordering)
        result[VALUE_DATA_SIZE..VALUE_DATA_SIZE + ROW_ID_SIZE]
            .copy_from_slice(&self.row_id.to_be_bytes());

        // Value length = VALUE_DATA_SIZE (always 64 for fixed-size)
        let vlen = VALUE_DATA_SIZE as u16;
        result[VALUE_DATA_SIZE + ROW_ID_SIZE..VALUE_DATA_SIZE + ROW_ID_SIZE + VALUE_LEN_SIZE]
            .copy_from_slice(&vlen.to_be_bytes());

        result
    }

    fn deserialize(bytes: &[u8]) -> Result<Self> {
        let key_size = Self::key_size();
        if bytes.len() < key_size {
            return Err(StorageError::Serialization(
                "Invalid key: too short".to_string(),
            ));
        }

        // Reconstruct fixed-size value_bytes
        let mut value_bytes = [0u8; VALUE_DATA_SIZE];
        value_bytes.copy_from_slice(&bytes[..VALUE_DATA_SIZE]);

        // Row ID
        let row_id = u64::from_be_bytes(
            bytes[VALUE_DATA_SIZE..VALUE_DATA_SIZE + ROW_ID_SIZE]
                .try_into()
                .map_err(|_| StorageError::Serialization("Invalid row_id".to_string()))?,
        );

        Ok(IndexKey {
            value_bytes,
            row_id,
        })
    }

    fn key_size() -> usize {
        VALUE_DATA_SIZE + ROW_ID_SIZE + VALUE_LEN_SIZE // 74 bytes
    }
}

/// Column Value Index
///
/// Maps column values to row IDs for fast WHERE lookups.
/// Uses a two-layer architecture for lock-free reads:
/// 1. IndexMemBuffer (active + immutable) for recent writes — cheap RwLock on BTreeMap
/// 2. GenericBTree for flushed data — RwLock only taken during flush (background)
///
/// Concurrency safety:
/// - `drain_lock` serializes immutable-to-btree drains, preventing thundering herd
/// - `tombstones` track deleted keys so they don't resurrect from immutable buffers
/// - Reads never hold both btree lock and tombstone lock simultaneously (no deadlock)
pub struct ColumnValueIndex {
    /// Table name
    table_name: String,
    /// Column name
    column_name: String,
    /// Storage path
    _storage_path: PathBuf,
    /// B-Tree index (value_bytes+row_id → empty) — only written during flush
    btree: Arc<RwLock<GenericBTree<IndexKey>>>,
    /// LRU cache for hot values
    lru_cache: Arc<CachedIndex>,
    /// In-memory buffer for recent writes (RocksDB-style active/immutable)
    mem_buffer: IndexMemBuffer<IndexKey, ()>,
    /// Deleted keys not yet purged from immutable buffers.
    /// Keys are normalized via `tombstone_key()` to match btree's truncated format.
    tombstones: Mutex<HashSet<IndexKey>>,
    /// Keys to delete from B+Tree during next drain (deferred from update path).
    pending_deletes: Mutex<Vec<IndexKey>>,
    /// Serializes drain_immutable_to_btree to prevent thundering herd.
    drain_lock: Mutex<()>,
    /// Minimum immutable buffers before triggering drain (default 2).
    drain_threshold: usize,
    /// Set to true when the index is first created or has been stale.
    /// The async pipeline checks this flag; if false, the index is already
    /// up-to-date from synchronous INSERT/UPDATE/DELETE paths.
    needs_rebuild: std::sync::atomic::AtomicBool,
    /// A write has failed since the index was opened or rebuilt: the tree is
    /// missing a change the table has. See [`ColumnValueIndex::is_complete`].
    incomplete: std::sync::atomic::AtomicBool,
    /// What the indexed column holds, once its owner has said so
    /// ([`Self::set_column_type`]). Keys come from the value *as the column
    /// stores it*, so the backfill, later writes and a query's literal all
    /// derive the same key for the same stored value.
    column_type: std::sync::OnceLock<crate::types::ColumnType>,
}

impl ColumnValueIndex {
    /// Create a new column value index
    pub fn create<P: AsRef<Path>>(
        path: P,
        table_name: String,
        column_name: String,
        config: ColumnValueIndexConfig,
    ) -> Result<Self> {
        let storage_path = path.as_ref().to_path_buf();

        let btree_config = GenericBTreeConfig {
            cache_size: config.cache_size,
            unique_keys: false,
            allow_updates: true,
            immediate_sync: false,
        };

        let btree = GenericBTree::with_config(storage_path.clone(), btree_config)?;

        Ok(Self {
            table_name,
            column_name,
            _storage_path: storage_path,
            btree: Arc::new(RwLock::new(btree)),
            lru_cache: Arc::new(CachedIndex::new(500)),
            mem_buffer: IndexMemBuffer::new(config.mem_buffer_size),
            tombstones: Mutex::new(HashSet::new()),
            pending_deletes: Mutex::new(Vec::new()),
            drain_lock: Mutex::new(()),
            drain_threshold: config.drain_threshold,
            needs_rebuild: std::sync::atomic::AtomicBool::new(true),
            incomplete: std::sync::atomic::AtomicBool::new(false),
            column_type: std::sync::OnceLock::new(),
        })
    }

    /// The table whose column is indexed.
    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    /// The indexed column.
    pub fn column_name(&self) -> &str {
        &self.column_name
    }

    /// Say what the indexed column holds. Call once, right after `create` /
    /// `open`; the first call is the one that counts.
    ///
    /// Keys are then derived from the value as the column stores it. The
    /// spellings a write coerces — `5` for a FLOAT, `1767225605000000`,
    /// `'2026-01-01'` or `'2026-01-01T00:00:05+08:00'` for a TIMESTAMP, a
    /// timestamp for a DATE — coerce the same way here, so one key means one
    /// stored value however a query spells it. A value the column cannot hold
    /// is an error, not a key nobody would look for. Without a column type the
    /// value's own type decides, as before.
    pub fn set_column_type(&self, column_type: crate::types::ColumnType) {
        let _ = self.column_type.set(column_type);
    }

    /// The indexed column's type, if `set_column_type` was called.
    pub fn column_type(&self) -> Option<crate::types::ColumnType> {
        self.column_type.get().cloned()
    }

    /// Leaf keys in the image the file describes, as the file itself says —
    /// `None` for a file written before it counted, or one whose page table
    /// was synced in place. A full `flush` always leaves a count behind.
    pub fn stored_entry_count(&self) -> Option<u64> {
        self.btree.read().stored_entry_count()
    }

    /// Whether anything of this index lives only in memory: a buffered
    /// write, a delete still to apply, or a page written since the last full
    /// flush. False means the file on disk is the whole index.
    pub fn has_unflushed_changes(&self) -> bool {
        !self.mem_buffer.is_empty()
            || !self.pending_deletes.lock().is_empty()
            || self.btree.read().is_dirty()
    }

    /// Open an existing index from disk.
    ///
    /// Unlike `create()`, this marks `needs_rebuild = false` because the on-disk
    /// B+Tree already contains all data from prior sessions. The sync INSERT/UPDATE
    /// path keeps the index up-to-date; the async pipeline can safely skip it.
    pub fn open<P: AsRef<Path>>(
        path: P,
        table_name: String,
        column_name: String,
        config: ColumnValueIndexConfig,
    ) -> Result<Self> {
        let index = Self::create(path, table_name, column_name, config)?;
        index
            .needs_rebuild
            .store(false, std::sync::atomic::Ordering::Relaxed);
        Ok(index)
    }

    /// Insert a value → row_id mapping. A NULL has no key — nothing to look
    /// up — so the row is simply not in the index.
    pub fn insert(&self, value: &Value, row_id: RowId) -> Result<()> {
        self.tracked(self.insert_impl(value, row_id))
    }

    fn insert_impl(&self, value: &Value, row_id: RowId) -> Result<()> {
        if matches!(value, Value::Null) {
            return Ok(());
        }
        let value = &self.normalize(value)?;
        let value_bytes = self.value_to_bytes(value)?;
        let key = IndexKey {
            value_bytes,
            row_id,
        };

        // Write to mem buffer (primary write path)
        let full = self
            .mem_buffer
            .insert(key.clone(), ())
            .map_err(StorageError::InvalidData)?;

        // Re-insert cancels any pending tombstone — must succeed (blocking).
        // A skipped tombstone removal would leave the re-inserted key invisible.
        self.tombstones.lock().remove(&tombstone_key(&key));

        // If buffer is full, drain immutable buffers to btree (non-blocking)
        if full {
            if let Some(_guard) = self.drain_lock.try_lock() {
                self.drain_immutable_to_btree()?;
            }
        }

        // Invalidate LRU cache — skip if cache is empty or lock is contended
        self.lru_cache.try_invalidate(value);

        Ok(())
    }

    /// Every mutation goes through here. One that fails has left the index
    /// behind the table — a row the table has and the index does not, or the
    /// other way round — which no later write repairs: the index is marked
    /// incomplete, stops being flushed, and has to be rebuilt from the table
    /// before it answers anything.
    fn tracked(&self, result: Result<()>) -> Result<()> {
        if result.is_err() {
            self.mark_incomplete();
        }
        result
    }

    /// 🚀 Bulk insert for CREATE INDEX. If the B+Tree is fresh, collects ALL
    /// entries and uses bulk_load (O(N/B) sequential page writes). Otherwise
    /// falls back to per-row insert with tombstone/LRU skip. NULLs are skipped.
    pub fn bulk_insert_entry(&self, entries: &[(Value, RowId)]) -> Result<()> {
        let entries: Vec<(Value, RowId)> = entries
            .iter()
            .filter(|(value, _)| !matches!(value, Value::Null))
            .cloned()
            .collect();
        if entries.is_empty() {
            return Ok(());
        }

        // Pre-serialize all values to IndexKey bytes. A value with no key is
        // an error: mapped to zero bytes it would answer queries for 0 / "" / false.
        self.tracked(
            entries
                .iter()
                .map(|(value, row_id)| {
                    Ok(IndexKey {
                        value_bytes: self.value_to_bytes(value)?,
                        row_id: *row_id,
                    })
                })
                .collect::<Result<Vec<_>>>()
                .and_then(|keys| self.bulk_load_or_insert(keys)),
        )
    }

    /// 🚀 Fastest CREATE INDEX path: takes pre-serialized [u8;64] bytes
    /// directly, skipping Value construction entirely. ~2x faster than
    /// bulk_insert_entry for text columns.
    pub fn bulk_insert_raw(&self, entries: Vec<([u8; 64], RowId)>) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let keys: Vec<IndexKey> = entries
            .into_iter()
            .map(|(value_bytes, row_id)| IndexKey {
                value_bytes,
                row_id,
            })
            .collect();
        self.tracked(self.bulk_load_or_insert(keys))
    }

    fn bulk_load_or_insert(&self, mut keys: Vec<IndexKey>) -> Result<()> {
        // Sort + dedup, then bulk_load into the B+Tree. bulk_load builds pages
        // bottom-up in a single sequential pass — far faster than per-key insert
        // for CREATE INDEX (110ms vs 2800ms for 300K entries).
        #[cfg(feature = "rayon")]
        {
            keys.par_sort_unstable();
        }
        #[cfg(not(feature = "rayon"))]
        {
            keys.sort_unstable();
        }
        keys.dedup();
        let mut btree = self.btree.write();
        btree.bulk_load(keys)?;
        Ok(())
    }

    /// Atomic update: delete old_value→row_id and insert new_value→row_id.
    /// Acquires locks once instead of twice, and drains at most once.
    /// A NULL on either side is "not indexed", as everywhere else.
    pub fn update(&self, old_value: &Value, new_value: &Value, row_id: RowId) -> Result<()> {
        self.tracked(self.update_impl(old_value, new_value, row_id))
    }

    fn update_impl(&self, old_value: &Value, new_value: &Value, row_id: RowId) -> Result<()> {
        match (old_value, new_value) {
            (Value::Null, Value::Null) => return Ok(()),
            (Value::Null, _) => return self.insert_impl(new_value, row_id),
            (_, Value::Null) => return self.delete_impl(old_value, row_id),
            _ => {}
        }
        let old_value = &self.normalize(old_value)?;
        let old_value_bytes = self.value_to_bytes(old_value)?;
        let new_value = &self.normalize(new_value)?;
        let new_value_bytes = self.value_to_bytes(new_value)?;
        let old_key = IndexKey {
            value_bytes: old_value_bytes,
            row_id,
        };
        let new_key = IndexKey {
            value_bytes: new_value_bytes,
            row_id,
        };

        // 1. Remove old key from active mem_buffer
        self.mem_buffer.delete(&old_key);

        // 2. Defer B+Tree delete to drain (avoid write lock on hot path)
        //    Skip if value unchanged (no-op update would delete the entry we just re-inserted).
        let pending_len = if old_key != new_key {
            let mut pending = self.pending_deletes.lock();
            pending.push(old_key.clone());
            pending.len()
        } else {
            0
        };

        // 3. Tombstone old key (prevents resurrection from immutable buffers during drain).
        //    Remove any prior tombstone on the new key so it becomes visible.
        {
            let mut tombstones = self.tombstones.lock();
            tombstones.remove(&tombstone_key(&new_key)); // cancel prior tombstone
            if old_key != new_key {
                tombstones.insert(tombstone_key(&old_key)); // mark old entry for removal
            }
        }

        // 4. Write new key to mem_buffer
        let full = self
            .mem_buffer
            .insert(new_key.clone(), ())
            .map_err(StorageError::InvalidData)?;

        // 5. Drain if buffer is full OR pending_deletes accumulated too many
        if full || pending_len > 10_000 {
            if let Some(_guard) = self.drain_lock.try_lock() {
                self.drain_immutable_to_btree()?;
            }
        }

        // 6. Invalidate LRU cache — non-blocking
        self.lru_cache.try_invalidate(old_value);
        self.lru_cache.try_invalidate(new_value);

        Ok(())
    }

    /// Batch insert for improved performance. NULLs are skipped — one NULL
    /// used to fail the key derivation and with it the whole batch, leaving
    /// every row of an `insert_rows` call out of the index.
    pub fn batch_insert(&self, items: Vec<(Value, RowId)>) -> Result<()> {
        self.tracked(self.batch_insert_impl(items))
    }

    fn batch_insert_impl(&self, items: Vec<(Value, RowId)>) -> Result<()> {
        let items: Vec<(Value, RowId)> = items
            .into_iter()
            .filter(|(value, _)| !matches!(value, Value::Null))
            .collect();
        if items.is_empty() {
            return Ok(());
        }

        // Sort keys by value for sequential access
        let mut keys: Vec<(IndexKey, Value)> = items
            .into_iter()
            .map(|(value, row_id)| {
                let value = self.normalize(&value)?;
                let value_bytes = self.value_to_bytes(&value)?;
                let key = IndexKey {
                    value_bytes,
                    row_id,
                };
                Ok((key, value))
            })
            .collect::<Result<Vec<_>>>()?;

        keys.sort_by(|a, b| a.0.value_bytes.cmp(&b.0.value_bytes));

        // Cancel tombstones for all keys in one lock acquisition (normalized keys)
        {
            let mut tombstones = self.tombstones.lock();
            for (key, _) in &keys {
                tombstones.remove(&tombstone_key(key));
            }
        }

        // Batch insert into mem_buffer — single RwLock acquisition for all keys
        let buffer_entries: Vec<(IndexKey, ())> =
            keys.iter().map(|(k, _)| (k.clone(), ())).collect();
        let full = self
            .mem_buffer
            .batch_insert(buffer_entries)
            .map_err(StorageError::InvalidData)?;
        if full {
            if let Some(_guard) = self.drain_lock.try_lock() {
                self.drain_immutable_to_btree()?;
            }
        }

        // Invalidate cache entries (non-locking)
        for (_, value) in &keys {
            self.lru_cache.invalidate(value);
        }

        Ok(())
    }

    /// Point query: get all row_ids with exact value
    /// Get row IDs for a value — returns Arc to avoid cloning the Vec on cache hits.
    pub fn get_arc(&self, value: &Value) -> Result<Arc<Vec<RowId>>> {
        // Try LRU cache first (no locks needed)
        let value = &self.normalize(value)?;
        if let Some(cached_ids) = self.lru_cache.get(value) {
            return Ok(cached_ids);
        }

        self.lru_cache.record_miss();

        let value = &self.normalize(value)?;

        let value_bytes = self.value_to_bytes(value)?;
        let start_key = IndexKey {
            value_bytes,
            row_id: 0,
        };
        let end_key = IndexKey {
            value_bytes,
            row_id: RowId::MAX,
        };

        // 🔒 Acquire tombstones BEFORE btree to prevent deadlock with flush_buffer.
        // All write paths (flush_buffer, delete, delete_range, update) follow the
        // order tombstones → btree. Readers must follow the same order.
        let tombstones = self.tombstones.lock();
        let mut results: Vec<IndexKey> = Vec::new();
        let mut seen = HashSet::new();

        // Collect from mem_buffer (filter tombstones inline)
        let buffer_results = self.mem_buffer.range(&start_key, &end_key);
        for (key, _) in buffer_results {
            if key.value_bytes == value_bytes
                && !tombstones.contains(&tombstone_key(&key))
                && seen.insert(key.row_id)
            {
                results.push(key);
            }
        }

        // Collect from persistent btree (filter tombstones inline)
        {
            let btree = self.btree.read();
            let btree_results = btree.range(&start_key, &end_key)?;
            for (key, _) in btree_results {
                if key.value_bytes == value_bytes
                    && !tombstones.contains(&tombstone_key(&key))
                    && seen.insert(key.row_id)
                {
                    results.push(key);
                }
            }
        }

        // Cache atomically while still holding tombstone lock.
        // This prevents TOCTOU: a concurrent delete could add a tombstone
        // between our filter and cache, making the cache stale.
        let row_ids: Vec<RowId> = results.into_iter().map(|key| key.row_id).collect();
        let arc = Arc::new(row_ids);
        if !arc.is_empty() {
            self.lru_cache.put(value.clone(), (*arc).clone());
        }
        drop(tombstones);
        Ok(arc)
    }

    pub fn get(&self, value: &Value) -> Result<Vec<RowId>> {
        // Try LRU cache first (no locks needed)
        let value = &self.normalize(value)?;
        if let Some(cached_ids) = self.lru_cache.get(value) {
            return Ok((*cached_ids).clone());
        }

        self.lru_cache.record_miss();

        let value = &self.normalize(value)?;

        let value_bytes = self.value_to_bytes(value)?;
        let start_key = IndexKey {
            value_bytes,
            row_id: 0,
        };
        let end_key = IndexKey {
            value_bytes,
            row_id: RowId::MAX,
        };

        // 🔒 tombstones before btree — consistent with flush_buffer/deletion lock order
        let tombstones = self.tombstones.lock();
        let mut results: Vec<IndexKey> = Vec::new();
        let mut seen = HashSet::new();

        // 1. Check mem buffer (filter tombstones inline)
        let buffer_results = self.mem_buffer.range(&start_key, &end_key);
        for (key, _) in buffer_results {
            if key.value_bytes == value_bytes
                && !tombstones.contains(&tombstone_key(&key))
                && seen.insert(key.row_id)
            {
                results.push(key);
            }
        }

        // 2. Check persistent btree (filter tombstones inline)
        {
            let btree = self.btree.read();
            let btree_results = btree.range(&start_key, &end_key)?;
            for (key, _) in btree_results {
                if key.value_bytes == value_bytes
                    && !tombstones.contains(&tombstone_key(&key))
                    && seen.insert(key.row_id)
                {
                    results.push(key);
                }
            }
        }

        // 3. Cache atomically while holding tombstone lock (TOCTOU prevention)
        let filtered: Vec<RowId> = results.into_iter().map(|key| key.row_id).collect();
        if !filtered.is_empty() {
            self.lru_cache.put(value.clone(), filtered.clone());
        }
        drop(tombstones);
        Ok(filtered)
    }

    /// Range query: get all row_ids where start <= value <= end
    pub fn range(&self, start: &Value, end: &Value) -> Result<Vec<RowId>> {
        let start = &self.normalize(start)?;
        let start_bytes = self.value_to_bytes(start)?;
        let end = &self.normalize(end)?;
        let end_bytes = self.value_to_bytes(end)?;

        let start_key = IndexKey {
            value_bytes: start_bytes,
            row_id: 0,
        };
        let end_key = IndexKey {
            value_bytes: end_bytes,
            row_id: RowId::MAX,
        };

        // 🔒 tombstones before btree — consistent lock order
        let tombstones = self.tombstones.lock();
        let mut results: Vec<IndexKey> = Vec::with_capacity(64);
        let mut seen: HashSet<u64> = HashSet::with_capacity(64);

        // 1. Mem buffer (filter tombstones inline)
        let buffer_results = self.mem_buffer.range(&start_key, &end_key);
        for (key, _) in buffer_results {
            if !tombstones.contains(&tombstone_key(&key)) && seen.insert(key.row_id) {
                results.push(key);
            }
        }

        // 2. Btree (filter tombstones inline)
        {
            let btree = self.btree.read();
            let btree_results = btree.range(&start_key, &end_key)?;
            for (key, _) in btree_results {
                if !tombstones.contains(&tombstone_key(&key)) && seen.insert(key.row_id) {
                    results.push(key);
                }
            }
        }
        drop(tombstones);

        let row_ids: Vec<RowId> = results.into_iter().map(|key| key.row_id).collect();
        Ok(row_ids)
    }

    /// Scan entries with optional limit
    pub fn scan_row_ids_with_limit(&self, limit: Option<usize>) -> Result<Vec<RowId>> {
        let min_key = IndexKey {
            value_bytes: [0u8; VALUE_DATA_SIZE],
            row_id: 0,
        };
        let max_key = IndexKey {
            value_bytes: [0xFFu8; VALUE_DATA_SIZE],
            row_id: RowId::MAX,
        };

        // 🔒 tombstones before btree — consistent lock order
        let tombstones = self.tombstones.lock();
        let mut results: Vec<IndexKey> = Vec::new();
        let mut seen = HashSet::new();

        // 1. Mem buffer (filter tombstones inline)
        let buffer_results = self.mem_buffer.range(&min_key, &max_key);
        for (key, _) in buffer_results {
            if !tombstones.contains(&tombstone_key(&key)) && seen.insert(key.row_id) {
                results.push(key);
            }
        }

        // 2. Btree (filter tombstones inline)
        {
            let btree = self.btree.read();
            let all_entries = if let Some(limit_count) = limit {
                btree.range_with_limit(&min_key, &max_key, limit_count)?
            } else {
                btree.range(&min_key, &max_key)?
            };
            for (key, _) in all_entries {
                if !tombstones.contains(&tombstone_key(&key)) && seen.insert(key.row_id) {
                    results.push(key);
                }
            }
        }
        drop(tombstones);

        let row_ids: Vec<RowId> = results.into_iter().map(|key| key.row_id).collect();
        Ok(row_ids)
    }

    /// Range query: value < upper_bound
    pub fn query_less_than(&self, upper_bound: &Value) -> Result<Vec<RowId>> {
        let upper_bound = &self.normalize(upper_bound)?;
        let upper_bytes = self.value_to_bytes(upper_bound)?;

        let start_key = IndexKey {
            value_bytes: [0u8; VALUE_DATA_SIZE],
            row_id: 0,
        };
        let end_key = IndexKey {
            value_bytes: upper_bytes,
            row_id: RowId::MAX,
        };

        // 🔒 tombstones before btree — consistent lock order
        let tombstones = self.tombstones.lock();
        let mut results: Vec<IndexKey> = Vec::new();
        let mut seen = HashSet::new();

        // 1. Mem buffer (filter tombstones inline)
        let buffer_results = self.mem_buffer.range(&start_key, &end_key);
        for (key, _) in buffer_results {
            if key.value_bytes != upper_bytes
                && !tombstones.contains(&tombstone_key(&key))
                && seen.insert(key.row_id)
            {
                results.push(key);
            }
        }

        // 2. Btree (filter tombstones inline)
        {
            let btree = self.btree.read();
            let btree_results = btree.range(&start_key, &end_key)?;
            for (key, _) in btree_results {
                if key.value_bytes != upper_bytes
                    && !tombstones.contains(&tombstone_key(&key))
                    && seen.insert(key.row_id)
                {
                    results.push(key);
                }
            }
        }
        drop(tombstones);

        let row_ids: Vec<RowId> = results.into_iter().map(|key| key.row_id).collect();
        Ok(row_ids)
    }

    /// Range query: value > lower_bound
    pub fn query_greater_than(&self, lower_bound: &Value) -> Result<Vec<RowId>> {
        let lower_bound = &self.normalize(lower_bound)?;
        let lower_bytes = self.value_to_bytes(lower_bound)?;

        let start_key = IndexKey {
            value_bytes: lower_bytes,
            row_id: 0,
        };
        let end_key = IndexKey {
            value_bytes: [0xFFu8; VALUE_DATA_SIZE],
            row_id: RowId::MAX,
        };

        // 🔒 tombstones before btree — consistent lock order
        let tombstones = self.tombstones.lock();
        let mut results: Vec<IndexKey> = Vec::new();
        let mut seen = HashSet::new();

        // 1. Mem buffer (filter inline)
        let buffer_results = self.mem_buffer.range(&start_key, &end_key);
        for (key, _) in buffer_results {
            if key.value_bytes != lower_bytes
                && !tombstones.contains(&tombstone_key(&key))
                && seen.insert(key.row_id)
            {
                results.push(key);
            }
        }

        // 2. Btree (filter inline)
        {
            let btree = self.btree.read();
            let btree_results = btree.range(&start_key, &end_key)?;
            for (key, _) in btree_results {
                if key.value_bytes != lower_bytes
                    && !tombstones.contains(&tombstone_key(&key))
                    && seen.insert(key.row_id)
                {
                    results.push(key);
                }
            }
        }
        drop(tombstones);

        let row_ids: Vec<RowId> = results.into_iter().map(|key| key.row_id).collect();
        Ok(row_ids)
    }

    /// Range query: value <= upper_bound (inclusive)
    pub fn query_less_than_or_equal(&self, upper_bound: &Value) -> Result<Vec<RowId>> {
        let upper_bound = &self.normalize(upper_bound)?;
        let upper_bytes = self.value_to_bytes(upper_bound)?;

        let start_key = IndexKey {
            value_bytes: [0u8; VALUE_DATA_SIZE],
            row_id: 0,
        };
        let end_key = IndexKey {
            value_bytes: upper_bytes,
            row_id: RowId::MAX,
        };

        // 🔒 tombstones before btree — consistent lock order
        let tombstones = self.tombstones.lock();
        let mut results: Vec<IndexKey> = Vec::new();
        let mut seen = HashSet::new();

        // 1. Mem buffer (filter inline)
        let buffer_results = self.mem_buffer.range(&start_key, &end_key);
        for (key, _) in buffer_results {
            if !tombstones.contains(&tombstone_key(&key)) && seen.insert(key.row_id) {
                results.push(key);
            }
        }

        // 2. Btree (filter inline)
        {
            let btree = self.btree.read();
            let btree_results = btree.range(&start_key, &end_key)?;
            for (key, _) in btree_results {
                if !tombstones.contains(&tombstone_key(&key)) && seen.insert(key.row_id) {
                    results.push(key);
                }
            }
        }
        drop(tombstones);

        let row_ids: Vec<RowId> = results.into_iter().map(|key| key.row_id).collect();
        Ok(row_ids)
    }

    /// Range query: value >= lower_bound (inclusive)
    pub fn query_greater_than_or_equal(&self, lower_bound: &Value) -> Result<Vec<RowId>> {
        let lower_bound = &self.normalize(lower_bound)?;
        let lower_bytes = self.value_to_bytes(lower_bound)?;

        let start_key = IndexKey {
            value_bytes: lower_bytes,
            row_id: 0,
        };
        let end_key = IndexKey {
            value_bytes: [0xFFu8; VALUE_DATA_SIZE],
            row_id: RowId::MAX,
        };

        // 🔒 tombstones before btree — consistent lock order
        let tombstones = self.tombstones.lock();
        let mut results: Vec<IndexKey> = Vec::new();
        let mut seen = HashSet::new();

        // 1. Mem buffer (filter inline)
        let buffer_results = self.mem_buffer.range(&start_key, &end_key);
        for (key, _) in buffer_results {
            if !tombstones.contains(&tombstone_key(&key)) && seen.insert(key.row_id) {
                results.push(key);
            }
        }

        // 2. Btree (filter inline)
        {
            let btree = self.btree.read();
            let btree_results = btree.range(&start_key, &end_key)?;
            for (key, _) in btree_results {
                if !tombstones.contains(&tombstone_key(&key)) && seen.insert(key.row_id) {
                    results.push(key);
                }
            }
        }
        drop(tombstones);

        let row_ids: Vec<RowId> = results.into_iter().map(|key| key.row_id).collect();
        Ok(row_ids)
    }

    /// Dual-bound range query with flexible boundaries
    pub fn query_between(
        &self,
        lower_bound: &Value,
        lower_inclusive: bool,
        upper_bound: &Value,
        upper_inclusive: bool,
    ) -> Result<Vec<RowId>> {
        self.query_between_impl(
            lower_bound,
            lower_inclusive,
            upper_bound,
            upper_inclusive,
            None,
        )
        .map(|(ids, _)| ids)
    }

    /// [`Self::query_between`] that gives up after `limit` row ids: the ids
    /// it has, and whether the range holds any more. A range that turns out
    /// wide is left there instead of being read to its end — the planner asks
    /// for one id more than it is willing to fetch rows for, and scans the
    /// table when the answer is "more".
    pub fn query_between_limited(
        &self,
        lower_bound: &Value,
        lower_inclusive: bool,
        upper_bound: &Value,
        upper_inclusive: bool,
        limit: usize,
    ) -> Result<(Vec<RowId>, bool)> {
        self.query_between_impl(
            lower_bound,
            lower_inclusive,
            upper_bound,
            upper_inclusive,
            Some(limit),
        )
    }

    /// `limit`: stop after that many ids (`true` in the second slot when the
    /// range was cut). `None`: the whole range.
    fn query_between_impl(
        &self,
        lower_bound: &Value,
        lower_inclusive: bool,
        upper_bound: &Value,
        upper_inclusive: bool,
        limit: Option<usize>,
    ) -> Result<(Vec<RowId>, bool)> {
        let lower_bound = &self.normalize(lower_bound)?;
        let lower_bytes = self.value_to_bytes(lower_bound)?;
        let upper_bound = &self.normalize(upper_bound)?;
        let upper_bytes = self.value_to_bytes(upper_bound)?;

        let start_key = IndexKey {
            value_bytes: lower_bytes,
            row_id: if lower_inclusive { 0 } else { RowId::MAX },
        };
        // For exclusive upper: scan one value past upper, then post-filter.
        // Using (upper_bytes, 0) would incorrectly include row_id=0 entries.
        let end_key = IndexKey {
            value_bytes: upper_bytes,
            row_id: RowId::MAX,
        };

        // 🔒 tombstones before btree — consistent lock order
        let tombstones = self.tombstones.lock();
        let mut results: Vec<IndexKey> = Vec::new();
        let mut seen = HashSet::new();

        let mut accept = |key: &IndexKey| -> bool {
            // Post-filter exclusive boundaries
            if !lower_inclusive && key.value_bytes == start_key.value_bytes {
                return false;
            }
            if !upper_inclusive && key.value_bytes == end_key.value_bytes {
                return false;
            }
            !tombstones.contains(&tombstone_key(key)) && seen.insert(key.row_id)
        };

        // 1. Mem buffer
        let buffer_results = self.mem_buffer.range(&start_key, &end_key);
        for (key, _) in buffer_results {
            if accept(&key) {
                results.push(key);
            }
        }

        // 2. Btree
        // With a limit, one id more than it is asked for: in hand, that
        // settles whether the range has more without reading it to the end.
        // The buffer alone may already have.
        let mut cut = results.len() > limit.unwrap_or(usize::MAX);
        if !cut {
            let btree = self.btree.read();
            let btree_results = match limit {
                None => btree.range(&start_key, &end_key)?,
                Some(limit) => {
                    let wanted = limit + 1 - results.len();
                    let found = btree.range_with_limit(&start_key, &end_key, wanted)?;
                    // A scan that stopped at `wanted` keys may have had more.
                    cut = found.len() == wanted;
                    found
                }
            };
            for (key, _) in btree_results {
                if accept(&key) {
                    results.push(key);
                }
            }
        }
        drop(tombstones);

        let more = cut || results.len() > limit.unwrap_or(usize::MAX);
        let row_ids: Vec<RowId> = results
            .into_iter()
            .take(limit.unwrap_or(usize::MAX))
            .map(|key| key.row_id)
            .collect();
        Ok((row_ids, more))
    }

    /// Delete a value → row_id mapping. A NULL was never indexed: nothing to do.
    pub fn delete(&self, value: &Value, row_id: RowId) -> Result<()> {
        self.tracked(self.delete_impl(value, row_id))
    }

    fn delete_impl(&self, value: &Value, row_id: RowId) -> Result<()> {
        if matches!(value, Value::Null) {
            return Ok(());
        }
        let value = &self.normalize(value)?;
        let value_bytes = self.value_to_bytes(value)?;
        let key = IndexKey {
            value_bytes,
            row_id,
        };

        // Remove from active buffer
        self.mem_buffer.delete(&key);

        // Mark as tombstoned (normalized key prevents resurrection from immutable buffers)
        self.tombstones.lock().insert(tombstone_key(&key));

        // Remove from persistent btree (may have been flushed already)
        let mut btree = self.btree.write();
        btree.delete(&key)?;
        drop(btree);

        self.lru_cache.invalidate(value);

        Ok(())
    }

    /// Delete many mappings at once: the rows one statement, or one run of
    /// the TTL purge, takes out of the table. Each key gets exactly what
    /// [`Self::delete`] gives it; the persistent tree is written once per
    /// leaf page instead of once per key. A NULL was never indexed: nothing
    /// to do for it.
    pub fn delete_many(&self, entries: Vec<(Value, RowId)>) -> Result<()> {
        self.tracked((|| {
            let mut keyed: Vec<(IndexKey, Value)> = Vec::with_capacity(entries.len());
            for (value, row_id) in &entries {
                if matches!(value, Value::Null) {
                    continue;
                }
                let value = self.normalize(value)?;
                keyed.push((
                    IndexKey {
                        value_bytes: self.value_to_bytes(&value)?,
                        row_id: *row_id,
                    },
                    value,
                ));
            }
            keyed.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            keyed.dedup_by(|a, b| a.0 == b.0);
            let keys: Vec<IndexKey> = keyed.iter().map(|(key, _)| key.clone()).collect();

            // Remove from active buffer
            for key in &keys {
                self.mem_buffer.delete(key);
            }

            // Tombstoned first, and held through the tree update: a scan
            // masks what it reads from the buffer and from the tree alike
            // (the lock order of `delete_range`).
            let mut tombstones = self.tombstones.lock();
            for key in &keys {
                tombstones.insert(tombstone_key(key));
            }
            self.btree.write().delete_batch_sorted(&keys)?;
            drop(tombstones);

            // One invalidation per distinct value: sorted by key, the keys
            // of a value are contiguous.
            for i in 0..keyed.len() {
                if i == 0 || keyed[i - 1].0.value_bytes != keyed[i].0.value_bytes {
                    self.lru_cache.invalidate(&keyed[i].1);
                }
            }

            Ok(())
        })())
    }

    /// Delete range with smart cache invalidation
    pub fn delete_range(&self, start: &Value, end: &Value) -> Result<usize> {
        let result = self.delete_range_impl(start, end);
        if result.is_err() {
            self.mark_incomplete();
        }
        result
    }

    fn delete_range_impl(&self, start: &Value, end: &Value) -> Result<usize> {
        let start = &self.normalize(start)?;
        let start_bytes = self.value_to_bytes(start)?;
        let end = &self.normalize(end)?;
        let end_bytes = self.value_to_bytes(end)?;

        let start_key = IndexKey {
            value_bytes: start_bytes,
            row_id: 0,
        };
        let end_key = IndexKey {
            value_bytes: end_bytes,
            row_id: RowId::MAX,
        };

        let mut deleted_count = 0;

        // Phase 1: Collect mem_buffer keys (takes active.read() briefly, no tombstones held)
        let buffer_keys: Vec<IndexKey> = self
            .mem_buffer
            .range(&start_key, &end_key)
            .into_iter()
            .map(|(k, _)| k)
            .collect();

        // Phase 2: BTree deletion (tombstones + btree, no mem_buffer access)
        let mut tombstones = self.tombstones.lock();
        let mut btree = self.btree.write();

        let btree_keys: Vec<IndexKey> = btree
            .range(&start_key, &end_key)?
            .into_iter()
            .map(|(key, _)| key)
            .collect();

        for key in &btree_keys {
            btree.delete(key)?;
            tombstones.insert(tombstone_key(key));
            deleted_count += 1;
        }
        drop(btree);

        // Tombstone mem_buffer keys while still holding tombstones lock
        let mem_tombstone_keys: Vec<IndexKey> = buffer_keys.iter().map(tombstone_key).collect();
        for tk in &mem_tombstone_keys {
            tombstones.insert(tk.clone());
            deleted_count += 1;
        }
        drop(tombstones);

        // Phase 3: Delete from mem_buffer (no locks held — avoids lock inversion
        // with flush_buffer which takes active.write() then tombstones)
        for key in &buffer_keys {
            self.mem_buffer.delete(key);
        }

        self.lru_cache.invalidate_range(start, end);

        Ok(deleted_count)
    }

    /// Flush mem buffer to persistent btree, then btree to disk. Costs
    /// nothing when the file already is the index.
    ///
    /// An incomplete index is not written: the file would claim an exact
    /// count for a tree that is missing changes. It has to be rebuilt from
    /// the table first.
    pub fn flush(&self) -> Result<()> {
        if !self.is_complete() {
            return Err(StorageError::Index(format!(
                "column index '{}' is incomplete — it has to be rebuilt from the table",
                self.column_name
            )));
        }
        self.tracked((|| {
            self.flush_buffer()?;
            self.btree.write().flush()
        })())
    }

    /// Drain immutable buffers to btree (called when buffer is full or during checkpoint)
    ///
    /// Caller must hold drain_lock.
    ///
    /// Uses `drain_threshold` to batch multiple immutable buffers into a single
    /// B+Tree write cycle, reducing write amplification.
    fn drain_immutable_to_btree(&self) -> Result<()> {
        self.drain_immutable_to_btree_impl(false)
    }

    fn drain_immutable_to_btree_impl(&self, force: bool) -> Result<()> {
        if !force && self.mem_buffer.immutable_count() < self.drain_threshold {
            return Ok(());
        }
        while self.mem_buffer.should_flush() {
            if let Some(entries) = self.mem_buffer.flush().map_err(StorageError::InvalidData)? {
                if !entries.is_empty() {
                    let tombstones = self.tombstones.lock();
                    let mut btree = self.btree.write();
                    // 🚀 Sorted batch insert: entries arrive in BTreeMap order,
                    // so each leaf is loaded and persisted once per run instead
                    // of once per key (per-key insert = full-page serialize +
                    // pwrite syscall per entry — multi-second drains at 1M+).
                    let batch: Vec<(IndexKey, Vec<u8>)> = entries
                        .into_iter()
                        .filter(|(key, _)| !tombstones.contains(&tombstone_key(key)))
                        .map(|(key, _)| (key, vec![]))
                        .collect();
                    btree.insert_batch_sorted(batch)?;
                }
            } else {
                break;
            }
        }

        // Process deferred deletes from update path — sorted, so that each
        // leaf page is written once (🔴 0.18.8: per key, one page per updated
        // row). A batch that fails is done key by key, as before: one bad key
        // costs its own entry, not the rest of the batch.
        let mut deletes: Vec<IndexKey> = {
            let mut pending = self.pending_deletes.lock();
            std::mem::take(&mut *pending)
        };
        if !deletes.is_empty() {
            deletes.sort_unstable();
            deletes.dedup();
            let mut btree = self.btree.write();
            if btree.delete_batch_sorted(&deletes).is_err() {
                for key in &deletes {
                    let _ = btree.delete(key);
                }
            }
        }

        Ok(())
    }

    /// Shrink the in-memory write buffer to its steady-state size.
    ///
    /// CREATE INDEX uses a large buffer (≥32MB) so the initial bulk populate
    /// drains once; leaving that buffer in place afterwards makes RUNTIME
    /// incremental inserts accumulate ~500K entries before a single giant
    /// drain — a multi-second stall on one INSERT batch. Call this after the
    /// initial populate completes.
    /// Diagnostic: resident bytes of the in-memory index structures.
    #[doc(hidden)]
    pub fn debug_memory_stats(&self) -> String {
        let st = self.mem_buffer.stats();
        let pages = self.btree.read().cached_pages();
        format!(
            "index {}: buffer(active {} entries {:.1}MB, immutable {} bufs {:.1}MB) btree_cached_pages={} tombstones={}",
            self.column_name,
            st.active_entry_count,
            st.active_size_bytes as f64 / 1048576.0,
            st.immutable_buffer_count,
            st.immutable_size_bytes as f64 / 1048576.0,
            pages,
            self.tombstones.lock().len()
        )
    }

    pub fn set_mem_buffer_size(&self, bytes: usize) {
        self.mem_buffer.set_size_limit(bytes);
    }

    /// Flush all buffered entries (active + immutable) to persistent btree.
    /// Drains everything including the active buffer (used by checkpoint/flush).
    pub fn flush_buffer(&self) -> Result<()> {
        self.tracked(self.flush_buffer_impl())
    }

    fn flush_buffer_impl(&self) -> Result<()> {
        let entries = self.mem_buffer.drain();
        let deletes: Vec<IndexKey> = std::mem::take(&mut *self.pending_deletes.lock());
        if entries.is_empty() && deletes.is_empty() {
            return Ok(());
        }
        // Lock order: tombstones, then btree — as every writer does. Held
        // for the whole apply, so the tombstones consumed here are removed
        // under the same lock they were read under; ones set meanwhile stay.
        let mut tombstones = self.tombstones.lock();
        let mut btree = self.btree.write();
        Self::apply_drained_under(&mut tombstones, &mut btree, &entries, &deletes)
    }

    /// Move what `mem_buffer.drain()` returned into the B+Tree: the entries
    /// that are not tombstoned, and the deletes the update path deferred.
    /// Caller holds `tombstones` and the btree write lock.
    fn apply_drained_under(
        tombstones: &mut HashSet<IndexKey>,
        btree: &mut GenericBTree<IndexKey>,
        entries: &[(IndexKey, ())],
        deletes: &[IndexKey],
    ) -> Result<()> {
        // 🚀 Sorted batch insert (mem_buffer.drain() returns globally sorted
        // entries): one leaf load + one page write per run instead of per key.
        // An entry that was deleted after it was buffered is dropped, and its
        // tombstone with it: nothing is left for that tombstone to hide.
        let mut batch: Vec<(IndexKey, Vec<u8>)> = Vec::with_capacity(entries.len());
        for (key, _) in entries {
            if !tombstones.remove(&tombstone_key(key)) {
                batch.push((key.clone(), vec![]));
            }
        }
        btree.insert_batch_sorted(batch)?;
        // Deferred deletes from the update path. A delete that fails keeps its
        // tombstone: clearing it would make the stale key visible again.
        for key in deletes {
            if btree.delete(key).is_ok() {
                tombstones.remove(&tombstone_key(key));
            }
        }
        Ok(())
    }

    /// [`Self::flush`] for a path that must not wait forever on a lock — Drop.
    ///
    /// `false` when a lock was not free within `timeout`, the index is
    /// incomplete, or the write failed. The caller then withholds whatever
    /// "clean close" it would have stamped, so the next open rebuilds.
    /// Nothing is lost by giving up: the buffers are drained only once every
    /// lock is held.
    pub fn try_flush(&self, timeout: std::time::Duration) -> bool {
        if !self.is_complete() {
            return false;
        }
        if !self.has_unflushed_changes() {
            return true;
        }
        let deadline = std::time::Instant::now() + timeout;
        let left = || deadline.saturating_duration_since(std::time::Instant::now());
        // Same locks, same order as flush_buffer, each with a deadline.
        let Some(mut pending) = self.pending_deletes.try_lock_for(left()) else {
            return false;
        };
        let Some(mut tombstones) = self.tombstones.try_lock_for(left()) else {
            return false;
        };
        let Some(mut btree) = self.btree.try_write_for(left()) else {
            return false;
        };
        let entries = self.mem_buffer.drain();
        let deletes = std::mem::take(&mut *pending);
        drop(pending);
        // From here on a failure loses drained entries: the index is incomplete.
        if Self::apply_drained_under(&mut tombstones, &mut btree, &entries, &deletes).is_err() {
            self.mark_incomplete();
            return false;
        }
        drop(tombstones);
        if btree.flush().is_err() {
            self.mark_incomplete();
            return false;
        }
        true
    }

    /// Whether every change the table has had since this index was opened
    /// or rebuilt is in it. False once a write failed: such an index must
    /// not answer queries, and is rebuilt from the table.
    pub fn is_complete(&self) -> bool {
        !self.incomplete.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Note that a change the table has did not make it into this index.
    pub(crate) fn mark_incomplete(&self) {
        self.incomplete
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Get index statistics
    pub fn stats(&self) -> IndexStats {
        let lru_stats = self.lru_cache.stats();
        IndexStats {
            cached_values: lru_stats.size,
            total_row_ids: 0,
        }
    }

    /// Read-only structural audit of the backing B+Tree (page table,
    /// overflow classification, tree walkability) — used by `doctor()`.
    pub fn verify_integrity(&self) -> crate::index::btree_generic::BTreeIntegrity {
        self.btree.read().verify_integrity()
    }

    /// Returns true if this index needs to be rebuilt by the async pipeline.
    /// Newly created indexes or those that missed synchronous updates need rebuilding.
    pub fn needs_rebuild(&self) -> bool {
        self.needs_rebuild
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Clear the rebuild flag after the async pipeline successfully builds the index.
    pub fn mark_rebuilt(&self) {
        self.needs_rebuild
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Get the approximate number of entries in the index
    pub fn entry_count(&self) -> usize {
        let btree = self.btree.read();
        btree.approximate_entry_count()
    }

    /// Return all unique key values in the index (from mem_buffer + BTree).
    /// Used by SELECT DISTINCT fast path — O(unique_values) vs O(N) full scan.
    pub fn all_keys(&self, col_type: &crate::types::ColumnType) -> Result<Vec<Value>> {
        let mut seen = std::collections::HashSet::new();
        let mut keys = Vec::new();

        // 1. Collect from mem_buffer (active + immutable)
        for (idx_key, _) in self.mem_buffer.scan_all() {
            if seen.insert(idx_key.value_bytes) {
                keys.push(Self::bytes_to_value(&idx_key.value_bytes, col_type));
            }
        }

        // 2. Collect from BTree (flushed data).
        //    Always scan BTree in addition to mem_buffer — after a flush/compaction,
        //    mem_buffer may be empty and all data lives in BTree.
        {
            let min_key = IndexKey {
                value_bytes: [0u8; VALUE_DATA_SIZE],
                row_id: 0,
            };
            let max_key = IndexKey {
                value_bytes: [0xFFu8; VALUE_DATA_SIZE],
                row_id: u64::MAX,
            };
            let btree = self.btree.read();
            if let Ok(entries) = btree.range(&min_key, &max_key) {
                for (idx_key, _) in entries {
                    if seen.insert(idx_key.value_bytes) {
                        keys.push(Self::bytes_to_value(&idx_key.value_bytes, col_type));
                    }
                }
            }
        }

        Ok(keys)
    }

    /// Decode a value_bytes (from IndexKey) back to a Value using the column type.
    ///
    /// The inverse of [`sortable_i64_bits`] for the first 8 bytes.
    fn bytes_to_value(bytes: &[u8; VALUE_DATA_SIZE], col_type: &crate::types::ColumnType) -> Value {
        match col_type {
            crate::types::ColumnType::Integer => Value::Integer(i64_from_sortable_bits(bytes)),
            crate::types::ColumnType::Float => {
                let sortable = u64::from_be_bytes(bytes[..8].try_into().unwrap_or([0; 8]));
                let bits = if sortable & (1u64 << 63) != 0 {
                    !sortable // negative: flip all bits back
                } else {
                    sortable ^ (1u64 << 63) // positive: flip sign bit back
                };
                Value::Float(f64::from_bits(bits))
            }
            crate::types::ColumnType::Timestamp => Value::Timestamp(
                crate::types::Timestamp::from_micros(i64_from_sortable_bits(bytes)),
            ),
            crate::types::ColumnType::Date => Value::Date(crate::types::Date::from_days(
                i64_from_sortable_bits(bytes) as i32,
            )),
            crate::types::ColumnType::Boolean => Value::Bool(bytes[0] != 0),
            crate::types::ColumnType::Text => {
                // Text is stored raw, find the actual length (trim trailing zeros)
                let end = bytes
                    .iter()
                    .position(|&b| b == 0)
                    .unwrap_or(VALUE_DATA_SIZE);
                let s = std::str::from_utf8(&bytes[..end]).unwrap_or("");
                Value::Text(crate::types::ArcString(std::sync::Arc::from(s)))
            }
            _ => Value::Null, // Unsupported types fall back to NULL
        }
    }

    /// `value` as the indexed column stores it. Every key — and every cache
    /// entry — goes through here: two spellings of one stored value
    /// (`'2026-03-15'` and the DATE it becomes) are one key and share one
    /// cache entry, so a write through either spelling invalidates both.
    fn normalize(&self, value: &Value) -> Result<Value> {
        match self.column_type.get() {
            Some(col_type) => normalize_for_column(col_type, value),
            None => Ok(value.clone()),
        }
    }

    /// The key of a value already in the column's own type ([`Self::normalize`]).
    fn value_to_bytes(&self, value: &Value) -> Result<[u8; VALUE_DATA_SIZE]> {
        value_key_bytes(value)
    }
}

/// The key bytes of a value: Integer, Timestamp (micros) and Date (days) as
/// an order-preserving big-endian i64 ([`sortable_i64_bits`]), Float
/// order-preserving, Boolean as 0/1, Text as its first 64 bytes; zero-padded
/// to [`VALUE_DATA_SIZE`]. A value of any other type has no key.
pub(crate) fn value_key_bytes(value: &Value) -> Result<[u8; VALUE_DATA_SIZE]> {
    let mut buf = [0u8; VALUE_DATA_SIZE];
    match value {
        Value::Integer(i) => buf[..8].copy_from_slice(&sortable_i64_bits(*i).to_be_bytes()),
        Value::Float(f) => {
            // Convert to sortable bytes: ensures negative < positive in byte order
            buf[..8].copy_from_slice(&sortable_f64_bits(*f).to_be_bytes());
        }
        Value::Timestamp(ts) => {
            buf[..8].copy_from_slice(&sortable_i64_bits(ts.as_micros()).to_be_bytes());
        }
        Value::Date(d) => {
            buf[..8].copy_from_slice(&sortable_i64_bits(d.days() as i64).to_be_bytes());
        }
        Value::Bool(b) => buf[0] = if *b { 1 } else { 0 },
        Value::Text(s) => {
            let raw = s.as_bytes();
            let len = raw.len().min(VALUE_DATA_SIZE);
            buf[..len].copy_from_slice(&raw[..len]);
        }
        _ => {
            return Err(StorageError::InvalidData(format!(
                "Unsupported value type for indexing: {:?}",
                value
            )));
        }
    };
    Ok(buf)
}

/// An `i64` as an unsigned integer with the same order: the sign bit is
/// flipped, so `-1` comes just before `0` and `i64::MIN` first.
///
/// 🔴 0.18.7: 键此前是裸的 `to_be_bytes()`。按字节比较时负数（最高位是 1）排在所有非负数
/// 之后: 索引里的顺序是 `0, 1, 2, …, -3, -2, -1`。等值查得到, 范围查不到 —— `x BETWEEN -5
/// AND 5` 只给出 0..5 的行, `x > -5` 只给出 -4..-1 的行。1970 年之前的时间戳和日期同理。
/// 旧键的索引文件在打开时按表重建（文件版本低于 v5 的条目数不算数, 见 `GenericBTree`）。
pub(crate) fn sortable_i64_bits(v: i64) -> u64 {
    (v as u64) ^ (1u64 << 63)
}

/// An `f64` as a big-endian unsigned integer with the same order: `-0.0`
/// and `0.0` are one value, NaNs sort beyond the finite numbers.
pub(crate) fn sortable_f64_bits(f: f64) -> u64 {
    // normalize -0.0
    let canonical = if f == 0.0 { 0.0f64 } else { f };
    let bits = canonical.to_bits();
    if bits & (1u64 << 63) != 0 {
        !bits // negative: flip all bits so -inf sorts first
    } else {
        bits ^ (1u64 << 63) // positive: flip sign bit
    }
}

/// The `i64` that [`sortable_i64_bits`] wrote into the first 8 bytes of a key.
fn i64_from_sortable_bits(bytes: &[u8; VALUE_DATA_SIZE]) -> i64 {
    (u64::from_be_bytes(bytes[..8].try_into().unwrap_or([0; 8])) ^ (1u64 << 63)) as i64
}

/// A value as a column of type `col_type` stores it — what an index key is
/// derived from. Values of the column's own type pass through; the spellings
/// the write path coerces coerce the same way here (`5` for a FLOAT,
/// `1767225605000000` or `'2026-01-01'` for a TIMESTAMP, `'2026-03-15'` for a
/// DATE), so one key means one stored value however it was spelled. Anything
/// else the column cannot hold is an error.
pub(crate) fn normalize_for_column(
    col_type: &crate::types::ColumnType,
    value: &Value,
) -> Result<Value> {
    use crate::types::{ColumnType, Date, Timestamp};
    let not_a = |what: &str| {
        let shown: String = match value {
            Value::Text(s) => s.chars().take(64).collect(),
            other => format!("{other:?}").chars().take(64).collect(),
        };
        StorageError::InvalidData(format!(
            "{col_type:?} column cannot hold '{shown}': not a {what}"
        ))
    };
    match (col_type, value) {
        (_, Value::Null) => Ok(Value::Null),
        (ColumnType::Integer, Value::Integer(_))
        | (ColumnType::Float, Value::Float(_))
        | (ColumnType::Boolean, Value::Bool(_))
        | (ColumnType::Timestamp, Value::Timestamp(_))
        | (ColumnType::Date, Value::Date(_))
        | (ColumnType::Text, Value::Text(_)) => Ok(value.clone()),
        (ColumnType::Integer, Value::Float(f)) if whole_i64(*f) => Ok(Value::Integer(*f as i64)),
        (ColumnType::Float, Value::Integer(i)) => Ok(Value::Float(*i as f64)),
        (ColumnType::Float, Value::Text(s)) => s
            .trim()
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|_| not_a("number")),
        (ColumnType::Timestamp, Value::Integer(us)) => {
            Ok(Value::Timestamp(Timestamp::from_micros(*us)))
        }
        (ColumnType::Timestamp, Value::Date(d)) => Ok(Value::Timestamp(Timestamp::from_micros(
            d.days() as i64 * 86_400_000_000,
        ))),
        (ColumnType::Timestamp, Value::Text(s)) => Timestamp::parse_iso(s)
            .map(Value::Timestamp)
            .ok_or_else(|| not_a("timestamp")),
        (ColumnType::Date, Value::Integer(days)) => i32::try_from(*days)
            .map(|d| Value::Date(Date::from_days(d)))
            .map_err(|_| not_a("date")),
        (ColumnType::Date, Value::Text(s)) => {
            Date::parse(s).map(Value::Date).ok_or_else(|| not_a("date"))
        }
        (ColumnType::Date, Value::Timestamp(t)) => Ok(Value::Date(Date::from_days(
            t.as_micros().div_euclid(86_400_000_000) as i32,
        ))),
        _ => Err(not_a(match col_type {
            ColumnType::Text => "text value",
            _ => "value of that type",
        })),
    }
}

/// Whether `f` is exactly some `i64` (`i64::MAX as f64` rounds up to 2^63,
/// so the bound has to be strict on that side).
fn whole_i64(f: f64) -> bool {
    f.is_finite() && f.fract() == 0.0 && f < 9223372036854775808.0 && f > -9223372036854775809.0
}

/// Index statistics
#[derive(Debug, Clone)]
pub struct IndexStats {
    pub cached_values: usize,
    pub total_row_ids: usize,
}

// ==================== Batch Index Builder Implementation ====================

use crate::index::builder::{BuildStats, IndexBuilder};
use crate::types::Row;

impl IndexBuilder for ColumnValueIndex {
    fn build_from_memtable(&mut self, _rows: &[(RowId, Row)]) -> Result<()> {
        debug_log!(
            "[ColumnIndex::{}] ⚠️  build_from_memtable is deprecated, use insert_batch instead",
            self.column_name
        );
        Ok(())
    }

    fn persist(&mut self) -> Result<()> {
        use std::time::Instant;
        let start = Instant::now();

        self.flush()?;

        let duration = start.elapsed();
        debug_log!(
            "[ColumnIndex::{}] Persist: {:?}",
            self.column_name,
            duration
        );

        Ok(())
    }

    fn name(&self) -> &str {
        &self.column_name
    }

    fn stats(&self) -> BuildStats {
        let stats = self.stats();
        BuildStats {
            rows_processed: stats.total_row_ids,
            build_time_ms: 0,
            persist_time_ms: 0,
            index_size_bytes: stats.total_row_ids * IndexKey::key_size(),
        }
    }
}

impl ColumnValueIndex {
    /// Batch insert (optimized interface for bulk index building)
    pub fn insert_batch(&self, batch: &[(RowId, &Value)]) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }

        for (row_id, value) in batch {
            self.insert(value, *row_id)?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_column_value_index_basic() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_index.idx");

        let index = ColumnValueIndex::create(
            &path,
            "users".to_string(),
            "age".to_string(),
            ColumnValueIndexConfig::default(),
        )?;

        // Insert some values
        index.insert(&Value::Integer(25), 1)?;
        index.insert(&Value::Integer(30), 2)?;
        index.insert(&Value::Integer(25), 3)?;

        // Point query
        let row_ids = index.get(&Value::Integer(25))?;
        assert_eq!(row_ids.len(), 2);
        assert!(row_ids.contains(&1));
        assert!(row_ids.contains(&3));

        Ok(())
    }

    #[test]
    fn test_column_value_index_delete_tombstone() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_tombstone.idx");

        let index = ColumnValueIndex::create(
            &path,
            "users".to_string(),
            "age".to_string(),
            ColumnValueIndexConfig::default(),
        )?;

        // Insert and delete
        index.insert(&Value::Integer(25), 1)?;
        index.insert(&Value::Integer(25), 2)?;
        index.delete(&Value::Integer(25), 1)?;

        // Only row 2 should remain
        let row_ids = index.get(&Value::Integer(25))?;
        assert_eq!(row_ids.len(), 1);
        assert!(row_ids.contains(&2));

        // Re-insert deleted key cancels tombstone
        index.insert(&Value::Integer(25), 1)?;
        let row_ids = index.get(&Value::Integer(25))?;
        assert_eq!(row_ids.len(), 2);
        assert!(row_ids.contains(&1));
        assert!(row_ids.contains(&2));

        Ok(())
    }

    #[test]
    fn test_column_value_index_range_with_delete() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_range_delete.idx");

        let index = ColumnValueIndex::create(
            &path,
            "users".to_string(),
            "age".to_string(),
            ColumnValueIndexConfig::default(),
        )?;

        // Insert range of values
        for i in 10..20 {
            index.insert(&Value::Integer(i), i as RowId)?;
        }

        // Delete range 13..=17
        let deleted = index.delete_range(&Value::Integer(13), &Value::Integer(17))?;
        assert!(deleted > 0);

        // Check remaining values
        let row_ids = index.range(&Value::Integer(10), &Value::Integer(19))?;
        let expected: Vec<RowId> = vec![10, 11, 12, 18, 19];
        assert_eq!(row_ids.len(), expected.len());
        for id in &expected {
            assert!(row_ids.contains(id));
        }

        Ok(())
    }

    #[test]
    fn test_tombstone_key_normalization() {
        let mut vb = [0u8; VALUE_DATA_SIZE];
        vb[..5].copy_from_slice(b"hello");
        let short = IndexKey {
            value_bytes: vb,
            row_id: 42,
        };
        let tk_short = tombstone_key(&short);
        assert_eq!(tk_short.value_bytes, vb);

        let mut vb2 = [0u8; VALUE_DATA_SIZE];
        vb2[..12].copy_from_slice(b"abcdefghijkl");
        let long = IndexKey {
            value_bytes: vb2,
            row_id: 99,
        };
        let tk_long = tombstone_key(&long);
        assert_eq!(tk_long.value_bytes, vb2);
        assert_eq!(tk_long.row_id, 99);
    }

    #[test]
    fn test_column_value_index_long_text_tombstone() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_long_text.idx");

        let index = ColumnValueIndex::create(
            &path,
            "users".to_string(),
            "bio".to_string(),
            ColumnValueIndexConfig::default(),
        )?;

        let long_val = Value::text("abcdefghijklmno_xtralong_value".to_string());

        // Insert, flush to btree, then delete
        index.insert(&long_val, 1)?;
        index.insert(&long_val, 2)?;
        index.flush_buffer()?; // force into btree

        index.delete(&long_val, 1)?;
        let row_ids = index.get(&long_val)?;
        assert_eq!(row_ids.len(), 1);
        assert!(row_ids.contains(&2));
        assert!(!row_ids.contains(&1));

        Ok(())
    }

    /// Concurrent stress test: validates tombstone + drain correctness under contention.
    #[test]
    fn test_column_value_index_concurrent_stress() -> Result<()> {
        use std::sync::atomic::{AtomicBool, Ordering};

        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_concurrent.idx");

        let index = Arc::new(ColumnValueIndex::create(
            &path,
            "users".to_string(),
            "age".to_string(),
            ColumnValueIndexConfig::default(),
        )?);

        let stop = Arc::new(AtomicBool::new(false));
        let n = 500;

        for i in 0..n {
            index.insert(&Value::Integer(i % 50), i as RowId)?;
        }

        let mut handles = vec![];

        // Writer thread
        {
            let index = Arc::clone(&index);
            let stop = Arc::clone(&stop);
            handles.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    for i in 0..100 {
                        let _ = index.insert(&Value::Integer(i % 50), i as RowId);
                    }
                }
            }));
        }

        // Deleter thread
        {
            let index = Arc::clone(&index);
            let stop = Arc::clone(&stop);
            handles.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    for i in 0..50 {
                        let _ = index.delete(&Value::Integer(i), i as RowId);
                        let _ = index.insert(&Value::Integer(i), i as RowId);
                    }
                }
            }));
        }

        // Reader thread
        {
            let index = Arc::clone(&index);
            let stop = Arc::clone(&stop);
            handles.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    if let Ok(ids) = index.get(&Value::Integer(25)) {
                        for &id in &ids {
                            assert!(id < n as RowId, "get() returned unexpected row_id {}", id);
                        }
                    }
                    if let Ok(ids) = index.query_less_than_or_equal(&Value::Integer(10)) {
                        for &id in &ids {
                            assert!(id < n as RowId, "range() returned unexpected row_id {}", id);
                        }
                    }
                }
            }));
        }

        std::thread::sleep(std::time::Duration::from_millis(500));
        stop.store(true, Ordering::Relaxed);

        for handle in handles {
            handle.join().unwrap();
        }

        // Final consistency: delete then verify gone
        for i in 0..10 {
            index.delete(&Value::Integer(i), i as RowId)?;
        }
        for i in 0..10 {
            let ids = index.get(&Value::Integer(i))?;
            assert!(
                !ids.contains(&(i as RowId)),
                "Deleted key (value={}, row_id={}) still present",
                i,
                i
            );
        }

        Ok(())
    }

    /// Regression: concurrent get_arc + flush_buffer must not deadlock.
    /// Ensures both paths follow tombstones → btree lock order.
    #[test]
    fn test_concurrent_read_and_flush_no_deadlock() -> Result<()> {
        use std::sync::Arc;
        use std::time::Duration;

        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_deadlock2.idx");
        let index = Arc::new(ColumnValueIndex::create(
            &path,
            "t".to_string(),
            "c".to_string(),
            ColumnValueIndexConfig::default(),
        )?);

        for i in 0..2000i64 {
            index.insert(&Value::Integer(i % 100), i as RowId)?;
        }

        let idx_reader = Arc::clone(&index);
        let idx_writer = Arc::clone(&index);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let s1 = Arc::clone(&stop);
        let s2 = Arc::clone(&stop);

        let reader = std::thread::spawn(move || {
            while !s1.load(std::sync::atomic::Ordering::Relaxed) {
                for v in 0..50i64 {
                    let _ = idx_reader.get_arc(&Value::Integer(v));
                }
            }
        });

        let writer = std::thread::spawn(move || {
            while !s2.load(std::sync::atomic::Ordering::Relaxed) {
                for i in 0..100i64 {
                    let _ = idx_writer.insert(&Value::Integer(i % 50), 10000 + i as RowId);
                }
                let _ = idx_writer.flush();
            }
        });

        // 3 seconds: deadlock would hang forever
        std::thread::sleep(Duration::from_secs(3));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        reader.join().unwrap();
        writer.join().unwrap();
        eprintln!("  OK: concurrent read+flush deadlock regression passed");
        Ok(())
    }

    /// Verify update(old_value, new_value) atomically moves a row_id.
    #[test]
    fn test_update_moves_row_id() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_update.idx");
        let index = ColumnValueIndex::create(
            &path,
            "t".to_string(),
            "c".to_string(),
            ColumnValueIndexConfig::default(),
        )?;

        // Insert row 1 with value 100
        index.insert(&Value::Integer(100), 1)?;
        assert_eq!(index.get(&Value::Integer(100))?, vec![1]);
        assert!(index.get(&Value::Integer(200))?.is_empty());

        // Update: row 1 from 100 → 200
        index.update(&Value::Integer(100), &Value::Integer(200), 1)?;

        // Old value should NOT have row 1 anymore
        assert!(
            !index.get(&Value::Integer(100))?.contains(&1),
            "old value should not contain updated row"
        );
        // New value SHOULD have row 1
        assert!(
            index.get(&Value::Integer(200))?.contains(&1),
            "new value should contain updated row"
        );
        // Only one entry for row 1 across both values
        assert_eq!(
            index.get(&Value::Integer(100))?.len() + index.get(&Value::Integer(200))?.len(),
            1
        );

        Ok(())
    }

    /// Verify update with same value (noop) doesn't lose the row_id.
    #[test]
    fn test_update_same_value_noop() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_update_same.idx");
        let index = ColumnValueIndex::create(
            &path,
            "t".to_string(),
            "c".to_string(),
            ColumnValueIndexConfig::default(),
        )?;

        index.insert(&Value::Integer(100), 5)?;
        // Update to same value — should be a noop, not a delete
        index.update(&Value::Integer(100), &Value::Integer(100), 5)?;

        assert!(
            index.get(&Value::Integer(100))?.contains(&5),
            "row should still be present after same-value update"
        );
        Ok(())
    }

    /// Verify data survives flush: insert → flush → get
    #[test]
    fn test_insert_flush_get() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_flush_get.idx");
        let index = ColumnValueIndex::create(
            &path,
            "t".to_string(),
            "c".to_string(),
            ColumnValueIndexConfig::default(),
        )?;

        // Insert many entries to force btree writes
        for i in 0..500i64 {
            index.insert(&Value::Integer(i % 20), i as RowId)?;
        }

        // Flush mem_buffer → btree, then btree → disk
        index.flush()?;

        // Verify data is still correct after flush
        let ids = index.get(&Value::Integer(5))?;
        assert!(!ids.is_empty(), "data should survive flush");

        // Verify range query works after flush
        let range_ids = index.range(&Value::Integer(0), &Value::Integer(10))?;
        assert!(!range_ids.is_empty(), "range query should work after flush");

        Ok(())
    }

    /// Batch insert many entries and verify after flush.
    #[test]
    fn test_batch_insert_and_flush() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_batch2.idx");
        let index = ColumnValueIndex::create(
            &path,
            "t".to_string(),
            "c".to_string(),
            ColumnValueIndexConfig::default(),
        )?;
        let items: Vec<(Value, RowId)> = (0..1000i64)
            .map(|i| (Value::Integer(i % 10), i as RowId))
            .collect();
        index.batch_insert(items)?;
        index.flush()?;
        for v in 0..10i64 {
            assert_eq!(
                index.get(&Value::Integer(v))?.len(),
                100,
                "value {} should have 100 row_ids",
                v
            );
        }
        Ok(())
    }

    /// Delete then verify gone.
    #[test]
    fn test_delete_makes_entry_invisible() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_del2.idx");
        let index = ColumnValueIndex::create(
            &path,
            "t".to_string(),
            "c".to_string(),
            ColumnValueIndexConfig::default(),
        )?;
        index.insert(&Value::Integer(42), 100)?;
        index.delete(&Value::Integer(42), 100)?;
        assert!(index.get(&Value::Integer(42))?.is_empty());
        Ok(())
    }

    /// Update then flush — verify data survives.
    #[test]
    fn test_update_survives_flush() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_upd_flush2.idx");
        let index = ColumnValueIndex::create(
            &path,
            "t".to_string(),
            "c".to_string(),
            ColumnValueIndexConfig::default(),
        )?;
        index.insert(&Value::Integer(10), 1)?;
        index.update(&Value::Integer(10), &Value::Integer(20), 1)?;
        index.flush()?;
        assert!(
            index.get(&Value::Integer(20))?.contains(&1),
            "after update+flush: row 1 should be at new value"
        );
        assert!(
            !index.get(&Value::Integer(10))?.contains(&1),
            "after update+flush: row 1 should NOT be at old value"
        );
        Ok(())
    }

    #[test]
    fn test_query_between_exclusive_boundaries() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("test_between.idx");
        let index = ColumnValueIndex::create(
            path,
            "t".to_string(),
            "v".to_string(),
            ColumnValueIndexConfig::default(),
        )?;

        // Insert values: 10, 20, 30 with row_id = 0, 1, 2
        index.insert(&Value::Integer(10), 0)?;
        index.insert(&Value::Integer(20), 1)?;
        index.insert(&Value::Integer(30), 2)?;

        // Inclusive both ends: [10, 30] → should find all 3
        let result = index.query_between(&Value::Integer(10), true, &Value::Integer(30), true)?;
        assert_eq!(
            result.len(),
            3,
            "[10,30] inclusive should find 3, got {}",
            result.len()
        );

        // Exclusive both ends: (10, 30) → should find only 20
        let result = index.query_between(&Value::Integer(10), false, &Value::Integer(30), false)?;
        assert_eq!(
            result.len(),
            1,
            "(10,30) exclusive should find 1, got {}",
            result.len()
        );
        assert!(result.contains(&1), "should contain row_id=1 (value=20)");

        // Lower exclusive, upper inclusive: (10, 30] → should find 20, 30
        let result = index.query_between(&Value::Integer(10), false, &Value::Integer(30), true)?;
        assert_eq!(
            result.len(),
            2,
            "(10,30] should find 2, got {}",
            result.len()
        );

        // Lower inclusive, upper exclusive: [10, 30) → should find 10, 20
        let result = index.query_between(&Value::Integer(10), true, &Value::Integer(30), false)?;
        assert_eq!(
            result.len(),
            2,
            "[10,30) should find 2, got {}",
            result.len()
        );

        Ok(())
    }
}
