//! Generic B+Tree Implementation with Variable-Length Values
//!
//! ## Design Principles
//! - **Generic Keys**: Support any fixed-size serializable key (u32, u64, etc.)
//! - **Variable-Length Values**: Support arbitrary byte arrays (posting lists, etc.)
//! - **Overflow Pages**: Large values (>50KB) stored in separate overflow page chains
//! - **Disk-First**: Page-aligned storage with efficient layout
//! - **High Performance**: O(log n) operations with LRU page cache
//!
//! ## Page Layout (64KB)
//! ```text
//! [Header: 16 bytes]
//!   - is_leaf: 1 byte
//!   - num_keys: 4 bytes (u32)
//!   - next_leaf: 8 bytes (u64)
//!   - reserved: 3 bytes
//!
//! [Keys Section: N * key_size bytes]
//!   - key[0], key[1], ..., key[N-1]
//!
//! [Value Offsets: N * 4 bytes] (leaf only)
//!   - offset[0]: u32 (relative to value_data start)
//!   - offset[1]: u32
//!   - ...
//!
//! [Value Data: variable] (leaf only)
//!   - Small value: [len: u32][data: bytes]
//!   - Large value (overflow): [len: 0xFFFFFFFF][overflow_page_id: u64][total_size: u64]
//!
//! [Children: (N+1) * 8 bytes] (internal only)
//!   - child[0]: u64 (page_id)
//!   - child[1]: u64
//!   - ...
//! ```text
//!
//! ## Overflow Page Chain
//! ```text
//! [next_page_id: u64][data_len: u32][data: bytes...]
//! ```text
use crate::{Result, StorageError};
use lru::LruCache;
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeSet, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::Arc;

/// Max page content size (upper bound for buffer allocation)
pub const PAGE_SIZE: usize = 4096;

/// Header size: [is_leaf:1][num_keys:4][next_leaf:8][content_len:2][reserved:1] = 16 bytes
const HEADER_SIZE: usize = 16;

/// Invalid page ID
const INVALID_PAGE_ID: u64 = u64::MAX;

/// Overflow threshold: values larger than this are stored in overflow pages
const OVERFLOW_THRESHOLD: usize = 1024;

/// Overflow marker: indicates value is stored in overflow page chain
const OVERFLOW_MARKER: u32 = 0xFFFFFFFF;

/// Overflow page header size: [next_page_id: 8][data_len: 4] = 12 bytes
const OVERFLOW_PAGE_HEADER: usize = 12;

/// Available data space in overflow page
const OVERFLOW_DATA_SIZE: usize = PAGE_SIZE - OVERFLOW_PAGE_HEADER;

/// Magic number for generic B+Tree files
const BTREE_MAGIC: u32 = 0x47425452; // "GBTR" (Generic BTree)

/// Format version (v5: v3's compact page storage with page table, plus the
/// number of leaf keys and the overflow pages in the superblock — see
/// `SuperBlock::entry_count` and `SuperBlock::overflow_pages`).
///
/// v4 is the same file format; what changed for v5 is the keys a *column*
/// index keeps in it — order-preserving for numbers below zero since 0.18.7
/// (`sortable_i64_bits`). v4 was only ever written by development builds of
/// 0.18.7 with the old keys, so such a file does not vouch for its entry
/// count (see `with_config`) and the index is rebuilt from its table once.
const BTREE_VERSION: u32 = 5;
/// v4 (development builds of 0.18.7 only): read like v5, entry count aside.
const BTREE_VERSION_V4: u32 = 4;
/// v3 (releases before 0.18.7): the superblock ends after the page table.
/// Still read; its pages are told apart by reading their headers, and the
/// next full write of the file is the current version.
const BTREE_VERSION_V3: u32 = 3;

/// What `SuperBlock::entry_count` says when nobody knows: the page table was
/// synced in place after the last full write, so the leaves on disk have
/// moved on and were not counted.
const ENTRY_COUNT_UNKNOWN: u64 = u64::MAX;

/// Type alias for page cache
type PageCache<K> = Arc<RwLock<LruCache<u64, Arc<RwLock<Page<K>>>>>>;

/// Type alias for the insert result: (old_value, optional split_info)
type GenericInsertResult<K> = Result<(Option<Vec<u8>>, Option<(K, u64)>)>;

/// Minimum reserve at start of file for superblock.
/// The superblock stores the page_offsets table. Reserve 128KB to safely accommodate
/// ~16K pages (about 1.4M entries at max_keys ≈ 88 per leaf).
///
/// Before the first flush, pages are appended at offsets ≥ SUPERBLOCK_RESERVE.
/// During `sync_superblock()`, the superblock may grow as the page table expands,
/// but it will not exceed this reserve as long as the page count is within limits.
///
/// Between flushes, `sync_superblock()` is NOT called (root split metadata is
/// kept in memory only). This prevents the superblock from growing and overlapping
/// page data written during the same session. The WAL guarantees durability;
/// the B+Tree file is a checkpoint, rebuilt on recovery if needed.
const SUPERBLOCK_RESERVE: u64 = 128 * 1024;

/// Generic B+Tree with fixed-size keys and variable-length values
pub struct GenericBTree<K: BTreeKey> {
    /// Root page ID
    root_page_id: Arc<RwLock<u64>>,

    /// Page cache (page_id -> Page)
    page_cache: PageCache<K>,

    /// Next free page ID
    next_page_id: Arc<RwLock<u64>>,

    /// Storage file
    storage_file: Arc<RwLock<File>>,

    /// Flush lock
    flush_lock: Arc<Mutex<()>>,

    /// Storage path
    storage_path: PathBuf,

    /// Configuration
    config: GenericBTreeConfig,

    /// Key size in bytes
    key_size: usize,

    /// Max keys per page (calculated based on key_size)
    max_keys: usize,

    /// Page offset table: page_id → file_offset
    page_offsets: Arc<RwLock<Vec<u64>>>,

    /// Set of page IDs that are overflow pages (different format from B+Tree pages)
    overflow_page_ids: Arc<RwLock<HashSet<u64>>>,

    /// The tree in memory has moved on from the image the file describes
    /// (a page or the page table was written since the last full one). Clear
    /// after `flush` / `bulk_load` and on open, so a `flush` that would rewrite
    /// the same bytes costs nothing.
    dirty: Arc<AtomicBool>,

    /// Leaf keys in the image the file describes, as the file itself says:
    /// `None` for a v3 file or one whose page table was synced in place.
    /// Only a full write (`flush` / `bulk_load`) counts; nothing is tracked
    /// per mutation.
    stored_entry_count: Arc<RwLock<Option<u64>>>,

    _phantom: PhantomData<K>,
}

/// Configuration for generic B+Tree
#[derive(Clone)]
pub struct GenericBTreeConfig {
    /// Page cache size
    pub cache_size: usize,

    /// Unique key constraint
    pub unique_keys: bool,

    /// Allow key updates
    pub allow_updates: bool,

    /// Immediate sync
    pub immediate_sync: bool,
}

impl Default for GenericBTreeConfig {
    fn default() -> Self {
        Self {
            cache_size: 1024,
            unique_keys: false,
            allow_updates: true,
            immediate_sync: false,
        }
    }
}

/// Result of [`GenericBTree::verify_integrity`] — surfaced by `doctor()`.
#[derive(Debug, Default, Clone)]
pub struct BTreeIntegrity {
    /// B+Tree pages that parse cleanly from the page table
    pub regular_pages: usize,
    /// Overflow pages that validate against the overflow-page shape
    pub overflow_pages: usize,
    /// Regular pages reachable by walking the tree from the root
    pub reachable_pages: usize,
    /// Regular pages NOT reachable from the root (pre-flush rewrite residue;
    /// informational — a flush reclaims them)
    pub orphan_pages: usize,
    /// Structural violations, one line each. Empty = healthy.
    pub problems: Vec<String>,
}

/// Trait for B+Tree keys (must be fixed-size)
pub trait BTreeKey: Clone + Ord + Sized {
    /// Serialize key to fixed-size bytes
    fn serialize(&self) -> Vec<u8>;

    /// Deserialize key from bytes
    fn deserialize(bytes: &[u8]) -> Result<Self>;

    /// Key size in bytes
    fn key_size() -> usize;
}

/// Implement BTreeKey for u32 (term_id)
impl BTreeKey for u32 {
    fn serialize(&self) -> Vec<u8> {
        self.to_le_bytes().to_vec()
    }

    fn deserialize(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 4 {
            return Err(StorageError::InvalidData("Key too short".into()));
        }
        Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn key_size() -> usize {
        4
    }
}

/// Implement BTreeKey for u64
impl BTreeKey for u64 {
    fn serialize(&self) -> Vec<u8> {
        self.to_le_bytes().to_vec()
    }

    fn deserialize(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 8 {
            return Err(StorageError::InvalidData("Key too short".into()));
        }
        let mut arr = [0u8; 8];
        arr.copy_from_slice(&bytes[0..8]);
        Ok(u64::from_le_bytes(arr))
    }

    fn key_size() -> usize {
        8
    }
}

/// B+Tree page with generic key type
#[derive(Clone)]
struct Page<K: BTreeKey> {
    /// Page ID
    page_id: u64,

    /// Is this a leaf node?
    is_leaf: bool,

    /// Number of keys in this page
    num_keys: usize,

    /// Keys array
    keys: Vec<K>,

    /// Values array (byte arrays) - for leaf nodes
    values: Vec<Vec<u8>>,

    /// Child page IDs - for internal nodes
    children: Vec<u64>,

    /// Next leaf page (for sequential scan)
    next_leaf: u64,

    /// Dirty flag
    dirty: bool,
}

impl<K: BTreeKey> Page<K> {
    /// Create a new leaf page
    fn new_leaf(page_id: u64, max_keys: usize) -> Self {
        Self {
            page_id,
            is_leaf: true,
            num_keys: 0,
            keys: Vec::with_capacity(max_keys),
            values: Vec::with_capacity(max_keys),
            children: Vec::new(),
            next_leaf: INVALID_PAGE_ID,
            dirty: true,
        }
    }

    /// Create a new internal page
    fn new_internal(page_id: u64, max_keys: usize) -> Self {
        Self {
            page_id,
            is_leaf: false,
            num_keys: 0,
            keys: Vec::with_capacity(max_keys),
            values: Vec::new(),
            children: Vec::with_capacity(max_keys + 1),
            next_leaf: INVALID_PAGE_ID,
            dirty: true,
        }
    }

    /// Calculate the serialized size this page would need
    /// IMPORTANT: This assumes all large values will be converted to overflow markers
    fn calculate_serialized_size(&self, key_size: usize) -> usize {
        let mut size = HEADER_SIZE; // 16 bytes header

        // Keys
        size += self.num_keys * key_size;

        if self.is_leaf {
            // Offsets (4 bytes per key)
            size += self.num_keys * 4;

            // Values - CRITICAL: count each value properly considering overflow conversion
            for value in &self.values {
                let is_overflow_marker =
                    value.len() == 20 && value[0..4] == OVERFLOW_MARKER.to_le_bytes();

                if is_overflow_marker {
                    size += 20; // Already a marker
                } else if value.len() > OVERFLOW_THRESHOLD {
                    // Large value that WILL be converted to marker in write_page
                    size += 20;
                } else {
                    size += 4 + value.len(); // len + data
                }
            }
        } else {
            // Children (8 bytes per child, N+1 children)
            size += (self.num_keys + 1) * 8;
        }

        size
    }

    /// Serialize page to compact bytes (only actual content, no zero-padding)
    fn serialize(&self, key_size: usize) -> Result<Vec<u8>> {
        // ASSUMPTION: All large values have already been converted to overflow markers
        // by write_page() before calling this method

        let content_size = self.calculate_serialized_size(key_size);
        let mut buf = vec![0u8; content_size];
        let mut offset = 0;

        // Header: [is_leaf:1][num_keys:4][next_leaf:8][content_len:2][reserved:1] = 16 bytes
        buf[offset] = if self.is_leaf { 1 } else { 0 };
        offset += 1;

        buf[offset..offset + 4].copy_from_slice(&(self.num_keys as u32).to_le_bytes());
        offset += 4;

        buf[offset..offset + 8].copy_from_slice(&self.next_leaf.to_le_bytes());
        offset += 8;

        buf[offset..offset + 2].copy_from_slice(&(content_size as u16).to_le_bytes());
        offset += 2;

        // Reserved (1 byte)
        offset += 1;

        // Keys section - ONLY serialize num_keys elements
        // CRITICAL: After delete, self.keys.len() may equal num_keys (if properly cleaned)
        // But we must ensure we only iterate over valid keys
        for i in 0..self.num_keys {
            let key = &self.keys[i];
            let key_bytes = key.serialize();
            if key_bytes.len() != key_size {
                return Err(StorageError::InvalidData(format!(
                    "Key size mismatch: expected {}, got {}",
                    key_size,
                    key_bytes.len()
                )));
            }
            buf[offset..offset + key_size].copy_from_slice(&key_bytes);
            offset += key_size;
        }

        if self.is_leaf {
            // Value offsets and data
            let mut value_offset = 0u32;

            // Check for unconverted large values
            for i in 0..self.num_keys {
                let value = &self.values[i];
                let is_overflow_marker =
                    value.len() == 20 && value[0..4] == OVERFLOW_MARKER.to_le_bytes();

                if !is_overflow_marker && value.len() > OVERFLOW_THRESHOLD {
                    return Err(StorageError::InvalidData(format!(
                        "Page {}: Found unconverted large value ({} bytes) in serialize().",
                        self.page_id,
                        value.len()
                    )));
                }
            }

            // First pass: write offsets - ONLY num_keys values
            for i in 0..self.num_keys {
                let value = &self.values[i];
                buf[offset..offset + 4].copy_from_slice(&value_offset.to_le_bytes());
                offset += 4;

                let is_overflow_marker =
                    value.len() == 20 && value[0..4] == OVERFLOW_MARKER.to_le_bytes();

                if is_overflow_marker {
                    value_offset += 20;
                } else {
                    value_offset += 4 + value.len() as u32;
                }
            }

            // Second pass: write value data - ONLY num_keys values
            for i in 0..self.num_keys {
                let value = &self.values[i];
                let is_overflow_marker =
                    value.len() == 20 && value[0..4] == OVERFLOW_MARKER.to_le_bytes();

                if is_overflow_marker {
                    let overflow_page_id = u64::from_le_bytes([
                        value[4], value[5], value[6], value[7], value[8], value[9], value[10],
                        value[11],
                    ]);

                    if overflow_page_id == 0 {
                        return Err(StorageError::InvalidData(format!(
                            "Page {}: Overflow marker with zero page_id",
                            self.page_id
                        )));
                    }

                    buf[offset..offset + 20].copy_from_slice(value);
                    offset += 20;
                } else {
                    let len = value.len() as u32;
                    buf[offset..offset + 4].copy_from_slice(&len.to_le_bytes());
                    offset += 4;
                    buf[offset..offset + value.len()].copy_from_slice(value);
                    offset += value.len();
                }
            }
        } else {
            // Children section
            for (i, &child) in self.children.iter().enumerate() {
                if child == 0 || child > 1_000_000_000 {
                    debug_log!(
                        "ERROR serialize: Page {} (internal) has invalid child[{}] = {}",
                        self.page_id,
                        i,
                        child
                    );
                    return Err(StorageError::InvalidData(format!(
                        "Invalid child page_id {} at index {} in page {}",
                        child, i, self.page_id
                    )));
                }
                buf[offset..offset + 8].copy_from_slice(&child.to_le_bytes());
                offset += 8;
            }
        }

        Ok(buf)
    }

    /// Deserialize page from compact bytes
    fn deserialize(page_id: u64, buf: &[u8], key_size: usize) -> Result<Self> {
        if buf.len() < HEADER_SIZE {
            return Err(StorageError::InvalidData(format!(
                "Page buffer too small: {} < header {}",
                buf.len(),
                HEADER_SIZE
            )));
        }

        let mut offset = 0;

        // Header
        let is_leaf = buf[offset] == 1;
        offset += 1;

        let num_keys = u32::from_le_bytes([
            buf[offset],
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
        ]) as usize;
        offset += 4;

        let next_leaf = u64::from_le_bytes([
            buf[offset],
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
            buf[offset + 4],
            buf[offset + 5],
            buf[offset + 6],
            buf[offset + 7],
        ]);
        offset += 8;

        // Read content_len (v3 header)
        let content_len = u16::from_le_bytes([buf[offset], buf[offset + 1]]) as usize;
        offset += 2;

        // Skip reserved (1 byte)
        offset += 1;

        // 🚨 Corruption guard (found by disk-corruption fuzzing): num_keys,
        // value offsets and overflow markers come straight off disk. A single
        // bit flip used to reach Vec::with_capacity(huge) (OOM abort) or
        // slice indexing 2^30 bytes out of bounds (panic). A corrupt page
        // must deserialize to Err, never panic.
        let body_end = content_len.min(buf.len());
        if num_keys > buf.len() / key_size.max(1) {
            return Err(StorageError::InvalidData(format!(
                "page {page_id}: corrupt num_keys {num_keys} (buf {}B, key_size {key_size})",
                buf.len()
            )));
        }
        let keys_end = HEADER_SIZE + num_keys * key_size;
        if keys_end > body_end {
            return Err(StorageError::InvalidData(format!(
                "page {page_id}: keys section ({keys_end}B) exceeds content ({body_end}B)"
            )));
        }
        if is_leaf && keys_end + num_keys * 4 > body_end {
            return Err(StorageError::InvalidData(format!(
                "page {page_id}: value-offset section exceeds content ({body_end}B)"
            )));
        }

        // Read keys
        let mut keys = Vec::with_capacity(num_keys);
        for _ in 0..num_keys {
            let key = K::deserialize(&buf[offset..offset + key_size])?;
            keys.push(key);
            offset += key_size;
        }

        let (values, children) = if is_leaf {
            // Read value offsets
            let value_offsets_start = offset;
            let mut value_offsets = Vec::with_capacity(num_keys);
            for _ in 0..num_keys {
                let off = u32::from_le_bytes([
                    buf[offset],
                    buf[offset + 1],
                    buf[offset + 2],
                    buf[offset + 3],
                ]);
                value_offsets.push(off);
                offset += 4;
            }

            // Read values (with overflow support)
            let value_data_start = value_offsets_start + num_keys * 4;
            let mut values = Vec::with_capacity(num_keys);

            for &val_offset in &value_offsets {
                let abs_offset = value_data_start + val_offset as usize;
                // 🚨 Corruption guard: val_offset is off-disk data. Bound the
                // read against the content region before touching buf.
                let entry_len = if abs_offset + 4 <= body_end
                    && u32::from_le_bytes([
                        buf[abs_offset],
                        buf[abs_offset + 1],
                        buf[abs_offset + 2],
                        buf[abs_offset + 3],
                    ]) == OVERFLOW_MARKER
                {
                    20
                } else {
                    4
                };
                if abs_offset + entry_len > body_end {
                    return Err(StorageError::InvalidData(format!(
                        "page {page_id}: value at {abs_offset} (+{entry_len}) exceeds content ({body_end}B)"
                    )));
                }

                let len_or_marker = u32::from_le_bytes([
                    buf[abs_offset],
                    buf[abs_offset + 1],
                    buf[abs_offset + 2],
                    buf[abs_offset + 3],
                ]);

                if len_or_marker == OVERFLOW_MARKER {
                    // Overflow value: [marker:4][overflow_page_id:8][total_size:8]
                    let overflow_page_id = u64::from_le_bytes([
                        buf[abs_offset + 4],
                        buf[abs_offset + 5],
                        buf[abs_offset + 6],
                        buf[abs_offset + 7],
                        buf[abs_offset + 8],
                        buf[abs_offset + 9],
                        buf[abs_offset + 10],
                        buf[abs_offset + 11],
                    ]);

                    let total_size = u64::from_le_bytes([
                        buf[abs_offset + 12],
                        buf[abs_offset + 13],
                        buf[abs_offset + 14],
                        buf[abs_offset + 15],
                        buf[abs_offset + 16],
                        buf[abs_offset + 17],
                        buf[abs_offset + 18],
                        buf[abs_offset + 19],
                    ]);

                    // Mark as overflow - will be read on-demand
                    // Store metadata as special marker: [0xFF, 0xFF, 0xFF, 0xFF, overflow_page_id, total_size]
                    // This is a placeholder; actual read happens in get()
                    let mut overflow_marker = Vec::with_capacity(20);
                    overflow_marker.extend_from_slice(&OVERFLOW_MARKER.to_le_bytes());
                    overflow_marker.extend_from_slice(&overflow_page_id.to_le_bytes());
                    overflow_marker.extend_from_slice(&total_size.to_le_bytes());
                    values.push(overflow_marker);
                } else {
                    // Normal inline value — 🚨 bound the off-disk length.
                    let len = len_or_marker as usize;
                    if abs_offset + 4 + len > body_end {
                        return Err(StorageError::InvalidData(format!(
                            "page {page_id}: inline value at {abs_offset} (len {len}) exceeds content ({body_end}B)"
                        )));
                    }
                    let data = buf[abs_offset + 4..abs_offset + 4 + len].to_vec();
                    values.push(data);
                }
            }

            (values, Vec::new())
        } else {
            // Read children
            let mut children = Vec::with_capacity(num_keys + 1);
            for _ in 0..=num_keys {
                let child = u64::from_le_bytes([
                    buf[offset],
                    buf[offset + 1],
                    buf[offset + 2],
                    buf[offset + 3],
                    buf[offset + 4],
                    buf[offset + 5],
                    buf[offset + 6],
                    buf[offset + 7],
                ]);

                if child == 0 || child > 1_000_000_000 {
                    return Err(StorageError::InvalidData(format!(
                        "Invalid child page_id {} in page {}",
                        child, page_id
                    )));
                }

                children.push(child);
                offset += 8;
            }

            (Vec::new(), children)
        };

        Ok(Self {
            page_id,
            is_leaf,
            num_keys,
            keys,
            values,
            children,
            next_leaf,
            dirty: false,
        })
    }
}

impl<K: BTreeKey> GenericBTree<K> {
    /// Create a new generic B+Tree
    pub fn new(storage_path: PathBuf) -> Result<Self> {
        Self::with_config(storage_path, GenericBTreeConfig::default())
    }

    /// Create with custom configuration
    pub fn with_config(storage_path: PathBuf, config: GenericBTreeConfig) -> Result<Self> {
        let key_size = K::key_size();

        // Conservative calculation considering overflow support
        // Assume worst case: all values need overflow (20 bytes each)
        // Layout: Header(16) + Keys(N*key_size) + Offsets(N*4) + Values(N*20)
        let available_space = PAGE_SIZE - HEADER_SIZE;
        let per_key_overhead = key_size + 4 + 20; // key + offset + overflow_marker
        let max_keys = available_space / per_key_overhead;

        // Sanity check: max_keys should be at least 4 for B+Tree to function
        let max_keys = max_keys.max(4);

        if max_keys < 4 {
            return Err(StorageError::InvalidData(format!(
                "Key size too large: {} (max_keys = {})",
                key_size, max_keys
            )));
        }

        let exists = storage_path.exists();

        // 上次重写（`flush` / `bulk_load`）写到一半被 kill 留下的临时文件: 新文件 rename 过来
        // 之前原文件没动过, 它没有用, 删掉
        let _ = std::fs::remove_file(Self::temp_path(&storage_path));

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(!exists)
            .open(&storage_path)?;

        let (root_page_id, next_page_id, page_offsets, stored_entry_count, overflow_pages) =
            if !exists {
                // New file: write superblock
                let superblock = SuperBlock {
                    magic: BTREE_MAGIC,
                    version: BTREE_VERSION,
                    root_page_id: 1,
                    next_page_id: 2,
                    key_size: key_size as u32,
                    page_offsets: vec![0],
                    entry_count: 0,
                    overflow_pages: SuperBlock::overflow_bitmap(1, &HashSet::new())?,
                };

                let sb_bytes = bincode::serialize(&superblock)
                    .map_err(|e| StorageError::Serialization(e.to_string()))?;

                // Write [len: u32 LE][data]
                let mut header = vec![0u8; 4 + sb_bytes.len()];
                header[0..4].copy_from_slice(&(sb_bytes.len() as u32).to_le_bytes());
                header[4..].copy_from_slice(&sb_bytes);

                file.write_all(&header)?;
                file.sync_all()?;

                (1u64, 2u64, vec![0u64], Some(0u64), Some(Vec::new()))
            } else {
                // Load superblock — read [len: u32 LE][data]
                let mut len_buf = [0u8; 4];
                file.read_exact(&mut len_buf)?;
                let sb_size = u32::from_le_bytes(len_buf) as usize;

                // 🔴 The offsets table is 8B/page: past ~16K pages (≈1M entries
                // on a 74-byte-key column index) a legitimate superblock passes
                // 128KB. Bound by the FILE length (a garbage length would exceed
                // it), not a fixed 64KB.
                let file_len = file.metadata()?.len() as usize;
                if sb_size > file_len {
                    return Err(StorageError::Corruption(format!(
                        "SuperBlock size {} implausibly large",
                        sb_size
                    )));
                }

                let mut sb_bytes = vec![0u8; sb_size];
                file.read_exact(&mut sb_bytes)?;

                // v3 files end after the page table; v4 and v5 are the same bytes
                // with the entry count and the overflow pages appended. Read the
                // shared head first.
                let head: SuperBlockV3 = bincode::deserialize(&sb_bytes)
                    .map_err(|e| StorageError::Serialization(e.to_string()))?;
                let superblock = if head.version == BTREE_VERSION_V3 {
                    SuperBlock {
                        magic: head.magic,
                        version: head.version,
                        root_page_id: head.root_page_id,
                        next_page_id: head.next_page_id,
                        key_size: head.key_size,
                        page_offsets: head.page_offsets,
                        entry_count: ENTRY_COUNT_UNKNOWN,
                        overflow_pages: Vec::new(),
                    }
                } else {
                    bincode::deserialize::<SuperBlock>(&sb_bytes)
                        .map_err(|e| StorageError::Serialization(e.to_string()))?
                };

                if superblock.magic != BTREE_MAGIC {
                    return Err(StorageError::InvalidData("Invalid magic number".into()));
                }

                if superblock.version != BTREE_VERSION
                    && superblock.version != BTREE_VERSION_V4
                    && superblock.version != BTREE_VERSION_V3
                {
                    return Err(StorageError::InvalidData(format!(
                    "Unsupported BTree file version {} (expected {}). The index file at {:?} was created by a different version of MoteDB.",
                    superblock.version, BTREE_VERSION, storage_path
                )));
                }

                if superblock.key_size as usize != key_size {
                    return Err(StorageError::InvalidData(format!(
                        "Key size mismatch: expected {}, got {}",
                        key_size, superblock.key_size
                    )));
                }

                // 🔴 0.18.7: 文件必须装得下页表里的每一页, 根页必须在页表里。`flush` 原来是原地
                // 重写 —— 先在新位置写下所有的页、把文件截短, 最后才写新的页表; 写到一半被
                // kill, 留下的是"旧页表 + 新文件", 偏移指向文件末尾之外、或者落在最后一页的中途。
                // 这样的树打开得出来（页表读得到）: 列索引在下一次刷盘时把读不出的页当坏页跳过,
                // 之后走它的查询一律报 "Page N not found in page table"; 全文索引不报错,
                // `MATCH` 静默地少返回行。打开的时候认出来, 报 Corruption —— 索引是从表派生的,
                // 打开流程按"索引文件损坏"删掉重建。
                //
                // 文件被截短时先少的是末尾, 所以只查偏移最大的那一页是否完整: 页按 `content_len`
                // 算, 溢出页是整页 PAGE_SIZE。一次定位读, 不随页数增长。
                let root_offset = superblock
                    .page_offsets
                    .get(superblock.root_page_id as usize)
                    .copied()
                    .unwrap_or(0);
                let cut_short = if root_offset == 0 {
                    Some("the root page is not in the page table".to_string())
                } else {
                    match superblock
                        .page_offsets
                        .iter()
                        .enumerate()
                        .filter(|(id, &off)| *id != 0 && off != 0)
                        .max_by_key(|&(_, off)| off)
                    {
                        None => None,
                        Some((id, &off)) => {
                            use crate::platform_io::PositionalRead as _;
                            let mut header = [0u8; HEADER_SIZE];
                            let page_len = if off + HEADER_SIZE as u64 <= file_len as u64
                                && file.read_exact_at(&mut header, off).is_ok()
                            {
                                if Self::header_looks_regular(&header, superblock.next_page_id) {
                                    u16::from_le_bytes([header[13], header[14]]) as u64
                                } else {
                                    PAGE_SIZE as u64
                                }
                            } else {
                                u64::MAX
                            };
                            (off.saturating_add(page_len) > file_len as u64)
                                .then(|| format!("page {id} lies past the end of the file"))
                        }
                    }
                };
                if let Some(what) = cut_short {
                    return Err(StorageError::Corruption(format!(
                        "page table and file disagree in {:?} ({} bytes, {} pages): {what}",
                        storage_path,
                        file_len,
                        superblock.page_offsets.len(),
                    )));
                }

                if superblock.version == BTREE_VERSION_V3 {
                    // The file does not say which pages are overflow pages.
                    (
                        superblock.root_page_id,
                        superblock.next_page_id,
                        superblock.page_offsets,
                        None,
                        None,
                    )
                } else {
                    // Only a file with the current keys vouches for its entry
                    // count: a v4 one was written with the old column index keys
                    // (see `BTREE_VERSION`), so it is rebuilt whatever it says.
                    let entry_count = (superblock.version == BTREE_VERSION)
                        .then_some(superblock.entry_count)
                        .filter(|c| *c != ENTRY_COUNT_UNKNOWN);
                    (
                        superblock.root_page_id,
                        superblock.next_page_id,
                        superblock.page_offsets,
                        entry_count,
                        Some(superblock.overflow_pages),
                    )
                }
            };

        let cache_size = NonZeroUsize::new(config.cache_size)
            .ok_or_else(|| StorageError::InvalidData("Cache size must be > 0".into()))?;

        let tree = Self {
            root_page_id: Arc::new(RwLock::new(root_page_id)),
            page_cache: Arc::new(RwLock::new(LruCache::new(cache_size))),
            next_page_id: Arc::new(RwLock::new(next_page_id)),
            storage_file: Arc::new(RwLock::new(file)),
            flush_lock: Arc::new(Mutex::new(())),
            storage_path,
            config,
            key_size,
            max_keys,
            page_offsets: Arc::new(RwLock::new(page_offsets)),
            overflow_page_ids: Arc::new(RwLock::new(HashSet::new())),
            dirty: Arc::new(AtomicBool::new(false)),
            stored_entry_count: Arc::new(RwLock::new(stored_entry_count)),
            _phantom: PhantomData,
        };

        // Create root page if new
        if !exists {
            let root_page = Page::new_leaf(root_page_id, max_keys);
            tree.write_page(&root_page)?;
            // Persist page_offsets so reopens can find the root page
            tree.sync_superblock()?;
            // Those two writes are one complete image — an empty tree.
            tree.dirty.store(false, AtomicOrdering::Relaxed);
            *tree.stored_entry_count.write() = Some(0);
        } else {
            match overflow_pages {
                // The file says which pages are overflow pages: nothing has to
                // be read. Before 0.18.7 every page's header was read here, at
                // every open — a syscall per 4 KB of index file, a quarter of a
                // second for two million-row column indexes.
                Some(bitmap) => {
                    *tree.overflow_page_ids.write() = SuperBlock::overflow_set(&bitmap);
                }
                // A v3 file does not: tell its pages apart by their headers.
                None => tree.reconstruct_overflow_ids(),
            }
        }

        Ok(tree)
    }

    /// Leaf keys in the image the file describes, as the file itself says.
    ///
    /// `Some` only after a full write (`flush` / `bulk_load`) or for a file of
    /// the current version opened as it was written; `None` for a v3 or v4
    /// file and once the page table has been synced in place. A derived index compares it with its table
    /// to tell a current file from one that has to be rebuilt.
    pub fn stored_entry_count(&self) -> Option<u64> {
        *self.stored_entry_count.read()
    }

    /// Whether the tree in memory has moved on from the image the file
    /// describes — whether a `flush` would write anything.
    pub fn is_dirty(&self) -> bool {
        self.dirty.load(AtomicOrdering::Relaxed)
    }

    /// Insert or update key-value pair
    pub fn insert(&mut self, key: K, value: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let root_id = *self.root_page_id.read();

        // Recursive insert with split handling
        let (old_value, split_info) = self.insert_internal(root_id, key, value)?;

        // If root was split, create new root
        if let Some((split_key, new_page_id)) = split_info {
            let new_root_id = {
                let mut next = self.next_page_id.write();
                let id = *next;
                *next += 1;
                id
            };

            let mut new_root = Page::new_internal(new_root_id, self.max_keys);
            new_root.keys.push(split_key);
            new_root.children.push(root_id);
            new_root.children.push(new_page_id);
            new_root.num_keys = 1;
            new_root.dirty = true;

            // Write new root
            self.write_page(&new_root)?;

            // Update root ID
            {
                let mut root = self.root_page_id.write();
                *root = new_root_id;
            }
            // Note: sync_superblock() is intentionally NOT called here.
            // The superblock is a checkpoint mechanism, not a transaction log.
            // Between flushes, page_offsets and root_page_id live in memory.
            // On crash, the WAL handles recovery; the B+Tree file is rebuilt.
            // Calling sync_superblock here would risk the superblock growing
            // beyond SUPERBLOCK_RESERVE and overwriting live page data.
        }

        Ok(old_value)
    }

    /// Internal iterative insert with split handling (avoids stack overflow)
    fn insert_internal(
        &mut self,
        mut page_id: u64,
        key: K,
        value: Vec<u8>,
    ) -> GenericInsertResult<K> {
        // 🔧 ITERATIVE IMPLEMENTATION: Use a stack to track path instead of recursion
        let mut path_stack: Vec<(u64, usize)> = Vec::new(); // (page_id, child_index)

        // Phase 1: Find the leaf node and record path
        loop {
            let page = self.read_page(page_id)?;

            if page.is_leaf {
                // Found leaf, break to insert
                break;
            }

            // Internal node: find child
            let child_idx = match page.keys.binary_search(&key) {
                Ok(idx) => idx + 1, // Key exists, go to right child
                Err(idx) => idx,    // Insert position
            };

            let child_id = page.children[child_idx];
            path_stack.push((page_id, child_idx));
            page_id = child_id;
        }

        // Phase 2: Insert into leaf
        let mut page = self.read_page(page_id)?;
        let mut current_split_info: Option<(K, u64)> = None;
        let mut old_value_result: Option<Vec<u8>> = None;

        if page.is_leaf {
            // Leaf node: first try normal insert
            let search_result = page.keys.binary_search(&key);
            old_value_result = match search_result {
                Ok(idx) => {
                    // Key exists - update
                    if !self.config.allow_updates {
                        return Err(StorageError::InvalidData(
                            "Key already exists and updates are disabled".into(),
                        ));
                    }
                    let old = Some(page.values[idx].clone());
                    page.values[idx] = value;
                    page.dirty = true;

                    // Check if update caused overflow
                    let serialized_size = page.calculate_serialized_size(K::key_size());
                    if serialized_size > PAGE_SIZE {
                        // Revert and split
                        let temp_value = page.values[idx].clone();
                        let target_key = page.keys[idx].clone();
                        page.values[idx] = old.clone().unwrap();

                        let split_info = self.split_leaf(&mut page)?;

                        // Re-apply update to whichever half contains the key
                        if let Ok(update_idx) = page.keys.binary_search(&target_key) {
                            page.values[update_idx] = temp_value;
                            page.dirty = true;
                        } else {
                            let mut right_page = self.read_page(split_info.1)?;
                            let update_idx = right_page
                                .keys
                                .binary_search(&target_key)
                                .expect("key must be in one of the split halves");
                            right_page.values[update_idx] = temp_value;
                            right_page.dirty = true;
                            self.write_page(&right_page)?;
                        }

                        current_split_info = Some(split_info);
                    }

                    old
                }
                Err(idx) => {
                    // Normal insert
                    page.keys.insert(idx, key.clone());
                    page.values.insert(idx, value);
                    page.num_keys += 1;
                    page.dirty = true;

                    // Check if we need to split
                    let serialized_size = page.calculate_serialized_size(K::key_size());

                    if page.num_keys >= self.max_keys || serialized_size > PAGE_SIZE {
                        // Remove temporarily
                        let temp_key = page.keys.remove(idx);
                        let temp_value = page.values.remove(idx);
                        page.num_keys -= 1;

                        let split_info = self.split_leaf(&mut page)?;
                        let actual_split_key = &split_info.0;

                        // Re-insert into the correct half using the actual split key
                        if &temp_key < actual_split_key {
                            // Belongs in left half (page)
                            let ins_idx = page.keys.binary_search(&temp_key).unwrap_err();
                            page.keys.insert(ins_idx, temp_key);
                            page.values.insert(ins_idx, temp_value);
                            page.num_keys += 1;
                            page.dirty = true;
                        } else {
                            // Belongs in right half
                            let mut right_page = self.read_page(split_info.1)?;
                            let ins_idx = right_page.keys.binary_search(&temp_key).unwrap_err();
                            right_page.keys.insert(ins_idx, temp_key);
                            right_page.values.insert(ins_idx, temp_value);
                            right_page.num_keys += 1;
                            right_page.dirty = true;
                            self.write_page(&right_page)?;
                        }

                        current_split_info = Some(split_info);
                    }

                    None
                }
            };

            // Write modified leaf page back to disk and cache.
            // split_leaf writes the right page but not the left; the normal
            // insert path never writes at all. This single write_page covers
            // both cases — it persists the in-memory modifications that would
            // otherwise be lost when `page` is dropped.
            self.write_page(&page)?;
        }

        // Phase 3: Propagate splits upward iteratively
        while let Some((split_key, new_page_id)) = current_split_info {
            if path_stack.is_empty() {
                // Root split - handled by caller
                return Ok((old_value_result, Some((split_key, new_page_id))));
            }

            // Pop parent from stack
            let (parent_id, _child_idx) = path_stack.pop().unwrap();
            let mut parent_page = self.read_page(parent_id)?;

            // Insert split key into parent
            let idx = match parent_page.keys.binary_search(&split_key) {
                Ok(existing_idx) => existing_idx,
                Err(insert_idx) => insert_idx,
            };

            if idx < parent_page.keys.len() && parent_page.keys[idx] == split_key {
                parent_page.children[idx + 1] = new_page_id;
            } else {
                parent_page.keys.insert(idx, split_key.clone());
                parent_page.children.insert(idx + 1, new_page_id);
                parent_page.num_keys += 1;
            }
            parent_page.dirty = true;

            // Check if parent needs split
            let serialized_size = parent_page.calculate_serialized_size(K::key_size());
            let needs_split = parent_page.num_keys >= self.max_keys || serialized_size > PAGE_SIZE;

            if needs_split {
                let parent_split_info = self.split_internal(&mut parent_page)?;
                current_split_info = Some(parent_split_info);
            } else {
                // No split — write the modified parent page back to disk/cache
                self.write_page(&parent_page)?;
                current_split_info = None;
            }
        }

        Ok((old_value_result, None))
    }

    /// Split a leaf page
    /// Descend to the leaf that owns `key`.
    /// Returns (leaf_page_id, path of (parent_id, child_index) from root down,
    /// is_rightmost_leaf).
    fn find_leaf_path(&self, key: &K) -> Result<(u64, Vec<(u64, usize)>, Option<K>)> {
        let mut page_id = *self.root_page_id.read();
        let mut path: Vec<(u64, usize)> = Vec::new();
        let mut bound: Option<K> = None;
        loop {
            let page = self.read_page(page_id)?;
            if page.is_leaf {
                return Ok((page_id, path, bound));
            }
            let child_idx = match page.keys.binary_search(key) {
                Ok(idx) => idx + 1, // Key equals separator, go to right child
                Err(idx) => idx,    // Insert position
            };
            // A separator to the right of the chosen child bounds this
            // subtree. The deepest level's separator is the tightest;
            // descending into a last child inherits the ancestor bound.
            if child_idx < page.keys.len() {
                bound = Some(page.keys[child_idx].clone());
            }
            path.push((page_id, child_idx));
            page_id = page.children[child_idx];
        }
    }

    /// Bulk-insert a SORTED batch of keys in ascending order.
    ///
    /// 🚀 Optimization for index drains (mem_buffer → B+Tree): the per-key
    /// `insert()` path serializes and pwrite()s the whole leaf page on EVERY
    /// key (~5µs/entry at 1.6M entries ≈ multi-second stalls). Sorted input
    /// visits leaves left→right, so this path loads each leaf once, inserts
    /// the whole run in memory, and writes the final page once — amortizing
    /// serialization + syscalls over ~max_keys entries.
    ///
    /// Duplicate keys within the batch (or already in the tree): last value
    /// wins (same semantics as `insert()`). Requires `entries` sorted
    /// ascending by key.
    pub fn insert_batch_sorted(&mut self, entries: Vec<(K, Vec<u8>)>) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        #[cfg(debug_assertions)]
        for w in entries.windows(2) {
            debug_assert!(
                w[0].0 <= w[1].0,
                "insert_batch_sorted requires sorted input"
            );
        }

        let n = entries.len();
        let mut i = 0;
        while i < n {
            let (leaf_id, mut path, upper) = self.find_leaf_path(&entries[i].0)?;
            let mut page = self.read_page(leaf_id)?;
            let mut split: Option<(K, u64)> = None;

            // This leaf owns all keys strictly below `upper` (the parent's
            // separator to its right; None = rightmost leaf, unbounded). A
            // key equal to the separator belongs to the right sibling.
            // Appending past the leaf's current last key is legal while the
            // separator invariant holds — bounding by keys.last() instead
            // starves interleaved runs (the entry belongs nowhere → the
            // outer loop re-descends to the same leaf forever).
            while i < n {
                let (key, value) = &entries[i];
                if let Some(bound) = &upper {
                    if key >= bound {
                        break;
                    }
                }
                match page.keys.binary_search(key) {
                    Ok(idx) => {
                        page.values[idx] = value.clone();
                        page.dirty = true;
                    }
                    Err(idx) => {
                        page.keys.insert(idx, key.clone());
                        page.values.insert(idx, value.clone());
                        page.num_keys += 1;
                        page.dirty = true;
                    }
                }
                i += 1;

                if page.num_keys >= self.max_keys
                    || page.calculate_serialized_size(K::key_size()) > PAGE_SIZE
                {
                    // split_leaf persists both halves; re-descend for the next
                    // entry (boundaries changed).
                    split = Some(self.split_leaf(&mut page)?);
                    break;
                }
            }

            if split.is_none() {
                // split_leaf already wrote both halves; otherwise persist the
                // in-memory run exactly once.
                self.write_page(&page)?;
            }

            // Propagate the split upward (mirrors insert()'s phase 3).
            let mut last_split_page = leaf_id;
            while let Some((split_key, new_page_id)) = split {
                if path.is_empty() {
                    let new_root_id = {
                        let mut next = self.next_page_id.write();
                        let id = *next;
                        *next += 1;
                        id
                    };
                    let mut new_root = Page::new_internal(new_root_id, self.max_keys);
                    new_root.keys.push(split_key);
                    new_root.children.push(last_split_page);
                    new_root.children.push(new_page_id);
                    new_root.num_keys = 1;
                    new_root.dirty = true;
                    self.write_page(&new_root)?;
                    *self.root_page_id.write() = new_root_id;
                    split = None;
                } else {
                    let (parent_id, _child_idx) = path.pop().unwrap();
                    let mut parent = self.read_page(parent_id)?;
                    let idx = match parent.keys.binary_search(&split_key) {
                        Ok(existing_idx) => existing_idx,
                        Err(insert_idx) => insert_idx,
                    };
                    if idx < parent.keys.len() && parent.keys[idx] == split_key {
                        parent.children[idx + 1] = new_page_id;
                    } else {
                        parent.keys.insert(idx, split_key.clone());
                        parent.children.insert(idx + 1, new_page_id);
                        parent.num_keys += 1;
                    }
                    parent.dirty = true;

                    let needs_split = parent.num_keys >= self.max_keys
                        || parent.calculate_serialized_size(K::key_size()) > PAGE_SIZE;
                    last_split_page = parent_id;
                    if needs_split {
                        split = Some(self.split_internal(&mut parent)?);
                    } else {
                        self.write_page(&parent)?;
                        split = None;
                    }
                }
            }
        }
        Ok(())
    }

    fn split_leaf(&mut self, page: &mut Page<K>) -> Result<(K, u64)> {
        // NOTE: Do NOT convert values here - write_page will handle it
        // This prevents double conversion bugs

        // Find split point based on actual byte size (not just key count)
        // Goal: Pack 70% into left page to reduce total page count
        let key_size = K::key_size();
        let target_left_size = (PAGE_SIZE as f64 * 0.7) as usize; // 70/30 split
        let mut left_size = HEADER_SIZE; // Start with header
        let mut split_idx = 0;

        // Calculate cumulative sizes to find best split point
        for i in 0..page.num_keys {
            let key_size_bytes = key_size;
            let value_size = if page.values[i].len() > OVERFLOW_THRESHOLD {
                20 // overflow marker
            } else {
                4 + page.values[i].len() // len + data
            };
            let entry_size = key_size_bytes + 4 + value_size; // key + offset + value

            // Check if adding this entry would exceed target
            if left_size + entry_size > target_left_size && split_idx > 0 {
                // This is a good split point
                break;
            }

            left_size += entry_size;
            split_idx = i + 1;
        }

        // Ensure we don't create empty pages - allow 70% left split
        let min_split = (page.num_keys / 4).max(1);
        let max_split = (page.num_keys * 4 / 5)
            .max(min_split + 1)
            .min(page.num_keys - 1);
        split_idx = split_idx.clamp(min_split, max_split);

        // Allocate new page
        let new_page_id = {
            let mut next = self.next_page_id.write();
            let id = *next;
            *next += 1;
            id
        };

        let mut new_page = Page::new_leaf(new_page_id, self.max_keys);

        // Move entries from split_idx onwards to new page
        new_page.keys = page.keys.split_off(split_idx);
        new_page.values = page.values.split_off(split_idx);

        // Debug: Check if any values are overflow markers with zero page_id
        for value in new_page.values.iter() {
            if value.len() == 20 && value[0..4] == OVERFLOW_MARKER.to_le_bytes() {
                let overflow_page_id = u64::from_le_bytes([
                    value[4], value[5], value[6], value[7], value[8], value[9], value[10],
                    value[11],
                ]);
                if overflow_page_id == 0 {}
            }
        }

        new_page.num_keys = new_page.keys.len();
        new_page.next_leaf = page.next_leaf;
        new_page.dirty = true;

        // Update original page
        page.num_keys = page.keys.len();
        page.next_leaf = new_page_id;
        page.dirty = true;

        // Split key is the first key of new page
        let split_key = new_page.keys[0].clone();

        // Write both halves to disk/cache
        self.write_page(&new_page)?;
        self.write_page(page)?;

        Ok((split_key, new_page_id))
    }

    /// Split an internal page
    fn split_internal(&mut self, page: &mut Page<K>) -> Result<(K, u64)> {
        let mid = page.num_keys / 2;

        // Allocate new page
        let new_page_id = {
            let mut next = self.next_page_id.write();
            let id = *next;
            *next += 1;
            id
        };

        let mut new_page = Page::new_internal(new_page_id, self.max_keys);

        // The middle key is promoted to parent
        let split_key = page.keys[mid].clone();

        // Move keys after mid to new page
        new_page.keys = page.keys.split_off(mid + 1);
        new_page.children = page.children.split_off(mid + 1);
        new_page.num_keys = new_page.keys.len();
        new_page.dirty = true;

        // Remove promoted key from original page
        page.keys.pop();
        page.num_keys = page.keys.len();
        page.dirty = true;

        // Write both halves to disk/cache
        self.write_page(&new_page)?;
        self.write_page(page)?;

        Ok((split_key, new_page_id))
    }

    /// Get value by key
    pub fn get(&self, key: &K) -> Result<Option<Vec<u8>>> {
        let root_id = *self.root_page_id.read();

        self.search_internal(root_id, key)
    }

    /// Approximate number of entries (upper bound from page count)
    pub fn approximate_entry_count(&self) -> usize {
        let next_id = *self.next_page_id.read();
        // Page 0 is superblock, so pages are 1..next_id
        // Approx: (leaf pages) × max_keys. Roughly half the pages are leaves.
        let total_pages = next_id.saturating_sub(1) as usize;
        let leaf_pages = total_pages.div_ceil(2);
        leaf_pages * self.max_keys
    }

    /// Internal recursive search
    fn search_internal(&self, page_id: u64, key: &K) -> Result<Option<Vec<u8>>> {
        let page = self.read_page(page_id)?;

        if page.is_leaf {
            // Leaf node: binary search
            match page.keys.binary_search(key) {
                Ok(idx) => {
                    let value = &page.values[idx];

                    // Check if this is an overflow value
                    if value.len() == 20 && value[0..4] == OVERFLOW_MARKER.to_le_bytes() {
                        // Overflow value: read from overflow chain
                        let overflow_page_id = u64::from_le_bytes([
                            value[4], value[5], value[6], value[7], value[8], value[9], value[10],
                            value[11],
                        ]);

                        let total_size = u64::from_le_bytes([
                            value[12], value[13], value[14], value[15], value[16], value[17],
                            value[18], value[19],
                        ]);

                        if overflow_page_id == 0 {
                            return Err(StorageError::InvalidData(format!(
                                "Overflow page_id is 0 for key in page {}",
                                page_id
                            )));
                        }

                        let full_value = self.read_overflow_chain(overflow_page_id, total_size)?;
                        Ok(Some(full_value))
                    } else {
                        // Normal inline value
                        Ok(Some(value.clone()))
                    }
                }
                Err(_) => Ok(None),
            }
        } else {
            // Internal node: find child and recurse
            let child_idx = match page.keys.binary_search(key) {
                Ok(idx) => idx + 1, // Key exists, go to right child
                Err(idx) => idx,    // Insert position
            };

            if child_idx >= page.children.len() {
                return Err(StorageError::InvalidData(format!(
                    "Child index {} out of bounds (num_children={}) in page {}",
                    child_idx,
                    page.children.len(),
                    page_id
                )));
            }

            let child_id = page.children[child_idx];
            self.search_internal(child_id, key)
        }
    }

    /// Delete key from B+Tree
    /// Returns the old value if the key existed
    ///
    /// Note: This is a simplified delete that doesn't implement full rebalancing.
    /// It works by marking keys as deleted (lazy deletion) to avoid complex tree restructuring.
    /// Periodic compaction can be added later to reclaim space.
    pub fn delete(&mut self, key: &K) -> Result<Option<Vec<u8>>> {
        let root_id = *self.root_page_id.read();

        if root_id == 0 {
            return Ok(None);
        }

        // Find and remove the key
        let result = self.delete_from_tree(root_id, key)?;

        // After deletion, check if root needs to be updated
        // If root is internal node with 0 keys, promote its only child
        let root_page = self.read_page(root_id)?;
        if !root_page.is_leaf && root_page.num_keys == 0 && root_page.children.len() == 1 {
            let new_root_id = root_page.children[0];
            let mut root_write = self.root_page_id.write();
            *root_write = new_root_id;
            // root_page_id change lives in memory until next flush;
            // sync_superblock() is deferred to avoid disk I/O on the hot path
            // and to prevent superblock growth from overlapping page data.
            self.dirty.store(true, AtomicOrdering::Relaxed);
        }

        Ok(result)
    }

    /// Delete a SORTED batch of keys — the counterpart of `insert_batch_sorted`.
    ///
    /// A per-key `delete()` loads the leaf, drops one key and appends the page
    /// to the file again: a 10,000-row DELETE on an indexed column rewrites
    /// ~4 KB per row. Sorted input hands each leaf its keys in one visit, and
    /// the leaf is written once however many of them it loses. Internal pages
    /// are not written (deletion is lazy, see [`Self::delete`]).
    ///
    /// Returns, per key in the order given, the value the key had — `None`
    /// for a key the tree does not hold. Of duplicates only the first gets it.
    /// Requires `keys` sorted ascending.
    pub fn delete_batch_sorted(&mut self, keys: &[K]) -> Result<Vec<Option<Vec<u8>>>> {
        let mut removed = vec![None; keys.len()];
        if keys.is_empty() {
            return Ok(removed);
        }
        #[cfg(debug_assertions)]
        for w in keys.windows(2) {
            debug_assert!(w[0] <= w[1], "delete_batch_sorted requires sorted input");
        }

        let root_id = *self.root_page_id.read();
        if root_id == 0 {
            return Ok(removed);
        }
        self.delete_batch_from_tree(root_id, keys, &mut removed)?;

        // Same root check as `delete`.
        let root_page = self.read_page(root_id)?;
        if !root_page.is_leaf && root_page.num_keys == 0 && root_page.children.len() == 1 {
            // root_page_id change lives in memory until next flush;
            // sync_superblock() is deferred to avoid disk I/O on the hot path
            // and to prevent superblock growth from overlapping page data.
            *self.root_page_id.write() = root_page.children[0];
            self.dirty.store(true, AtomicOrdering::Relaxed);
        }

        Ok(removed)
    }

    /// `keys` (sorted) all belong to the subtree under `page_id`.
    fn delete_batch_from_tree(
        &self,
        page_id: u64,
        keys: &[K],
        removed: &mut [Option<Vec<u8>>],
    ) -> Result<()> {
        let mut page = self.read_page(page_id)?;

        if page.is_leaf {
            let mut cursor = 0;
            let mut lost: Vec<usize> = Vec::new();
            for (key, gone) in keys.iter().zip(removed) {
                while cursor < page.num_keys && page.keys[cursor] < *key {
                    cursor += 1;
                }
                if cursor < page.num_keys && page.keys[cursor] == *key {
                    *gone = Some(page.values[cursor].clone());
                    lost.push(cursor);
                    cursor += 1;
                }
            }
            if lost.is_empty() {
                return Ok(());
            }
            for &pos in lost.iter().rev() {
                if pos >= page.keys.len() || pos >= page.values.len() {
                    return Err(StorageError::InvalidData(format!(
                        "Delete position {} out of bounds (keys={}, values={})",
                        pos,
                        page.keys.len(),
                        page.values.len()
                    )));
                }
                page.keys.remove(pos);
                page.values.remove(pos);
            }
            page.num_keys -= lost.len();
            page.dirty = true;
            return self.write_page(&page);
        }

        // Internal page: hand each child the run of keys routed to it — the
        // same routing as `find_leaf_path` (a key equal to a separator goes
        // right).
        let mut start = 0;
        for (child_pos, &child_id) in page.children.iter().enumerate() {
            let end = if child_pos < page.num_keys {
                let separator = &page.keys[child_pos];
                start + keys[start..].partition_point(|k| *k < *separator)
            } else {
                keys.len()
            };
            if end > start {
                self.delete_batch_from_tree(child_id, &keys[start..end], &mut removed[start..end])?;
            }
            start = end;
            if start == keys.len() {
                break;
            }
        }
        Ok(())
    }

    /// Delete key from tree (recursive helper)
    fn delete_from_tree(&self, page_id: u64, key: &K) -> Result<Option<Vec<u8>>> {
        let mut page = self.read_page(page_id)?;

        if page.is_leaf {
            // Leaf node: find and remove key
            match page.keys[..page.num_keys].binary_search(key) {
                Ok(pos) => {
                    // Found the key, remove it
                    let old_value = page.values[pos].clone();

                    // Safety check: ensure vectors have enough elements
                    if pos >= page.keys.len() || pos >= page.values.len() {
                        return Err(StorageError::InvalidData(format!(
                            "Delete position {} out of bounds (keys={}, values={})",
                            pos,
                            page.keys.len(),
                            page.values.len()
                        )));
                    }

                    // Use Vec::remove for safe element removal
                    page.keys.remove(pos);
                    page.values.remove(pos);
                    page.num_keys -= 1;
                    page.dirty = true;

                    // Persist the modified page. Without this, the modification
                    // is lost because read_page returns a clone from the cache.
                    self.write_page(&page)?;

                    Ok(Some(old_value))
                }
                Err(_) => {
                    // Key not found
                    Ok(None)
                }
            }
        } else {
            // Internal node: find child to descend into
            let child_pos = match page.keys[..page.num_keys].binary_search(key) {
                Ok(pos) => pos + 1,
                Err(pos) => pos,
            };

            // Safety check: ensure child_pos is valid
            if child_pos >= page.children.len() {
                return Err(StorageError::InvalidData(format!(
                    "Child position {} out of bounds (children={})",
                    child_pos,
                    page.children.len()
                )));
            }

            let child_id = page.children[child_pos];
            self.delete_from_tree(child_id, key)
        }
    }

    /// Read-only structural audit of the on-disk tree (for `doctor`).
    ///
    /// Validates: (1) every page table entry loads and classifies — regular
    /// pages must `Page::deserialize` cleanly, overflow pages must match the
    /// `[next_page_id:8][data_len:4][data][zero pad]` shape; (2) the
    /// classification agrees with the in-memory overflow set; (3) the tree is
    /// fully walkable from the root — every child / next_leaf id resolves to a
    /// loadable regular page, with no cycles.
    pub fn verify_integrity(&self) -> BTreeIntegrity {
        use crate::platform_io::PositionalRead as _;

        let mut out = BTreeIntegrity::default();
        let offsets = self.page_offsets.read().clone();
        let next_pid_bound = {
            let live = *self.next_page_id.read();
            // Superblock-loaded counter could be stale vs page_offsets grown
            // this session; the max of both is the true bound.
            live.max(offsets.len() as u64)
        };
        let overflow_ids = self.overflow_page_ids.read().clone();

        let file = self.storage_file.read();

        // (1) + (2): every page table entry classifies and parses.
        let mut regular_ids: Vec<u64> = Vec::new();
        for (page_id, &file_offset) in offsets.iter().enumerate() {
            if file_offset == 0 || page_id == 0 {
                continue;
            }
            let pid = page_id as u64;
            let mut header = [0u8; HEADER_SIZE];
            if file.read_exact_at(&mut header, file_offset).is_err() {
                out.problems
                    .push(format!("page {pid}: unreadable at offset {file_offset}"));
                continue;
            }
            let header_regular = Self::header_looks_regular(&header, next_pid_bound);
            if !header_regular {
                let mut raw = [0u8; PAGE_SIZE];
                if file.read_exact_at(&mut raw, file_offset).is_err()
                    || !Self::looks_like_overflow_page(&raw, next_pid_bound)
                {
                    out.problems.push(format!(
                        "page {pid}: neither a parseable B+Tree page nor a valid overflow page"
                    ));
                    continue;
                }
                out.overflow_pages += 1;
                if !overflow_ids.contains(&pid) {
                    out.problems.push(format!(
                        "page {pid}: valid overflow page not tracked in the overflow set"
                    ));
                }
            } else {
                let content_len = u16::from_le_bytes([header[13], header[14]]) as usize;
                let mut buf = vec![0u8; content_len];
                let parsed = file
                    .read_exact_at(&mut buf, file_offset)
                    .map_err(StorageError::from)
                    .and_then(|_| Page::<K>::deserialize(pid, &buf, self.key_size).map(|_| ()));
                match parsed {
                    Ok(()) => {
                        out.regular_pages += 1;
                        if overflow_ids.contains(&pid) {
                            out.problems.push(format!(
                                "page {pid}: tracked as overflow but holds a B+Tree page"
                            ));
                        }
                        regular_ids.push(pid);
                    }
                    Err(e) => out.problems.push(format!(
                        "page {pid}: regular header but body fails to parse: {e}"
                    )),
                }
            }
        }

        // (3): walk from the root; every referenced page must be a live,
        // loadable regular page. Unreachable regular pages are reported as a
        // count (not a problem) — pre-flush versions of rewritten leaves are
        // normal transient state.
        let mut visited: HashSet<u64> = HashSet::new();
        let mut stack = vec![*self.root_page_id.read()];
        if *self.root_page_id.read() != 0
            && (offsets
                .get(*self.root_page_id.read() as usize)
                .copied()
                .unwrap_or(0)
                == 0)
        {
            out.problems
                .push("root page has no entry in the page table".into());
        }
        while let Some(pid) = stack.pop() {
            if pid == 0 || pid == INVALID_PAGE_ID {
                continue;
            }
            if !visited.insert(pid) {
                continue; // DAG revisit, fine
            }
            if offsets.get(pid as usize).copied().unwrap_or(0) == 0 {
                out.problems.push(format!(
                    "page {pid}: referenced by the tree but absent from the page table"
                ));
                continue;
            }
            if overflow_ids.contains(&pid) {
                out.problems.push(format!(
                    "page {pid}: referenced by the tree but tracked as overflow"
                ));
                continue;
            }
            // Load the page for its child pointers / leaf chain link.
            let off = offsets[pid as usize];
            let mut header = [0u8; HEADER_SIZE];
            if file.read_exact_at(&mut header, off).is_err() {
                out.problems
                    .push(format!("page {pid}: unreadable during walk"));
                continue;
            }
            let content_len = u16::from_le_bytes([header[13], header[14]]) as usize;
            let mut buf = vec![0u8; content_len];
            let parsed = file
                .read_exact_at(&mut buf, off)
                .map_err(StorageError::from)
                .and_then(|_| Page::<K>::deserialize(pid, &buf, self.key_size));
            match parsed {
                Ok(page) => {
                    if page.is_leaf {
                        stack.push(page.next_leaf);
                    } else {
                        for &c in &page.children {
                            stack.push(c);
                        }
                    }
                }
                Err(e) => out
                    .problems
                    .push(format!("page {pid}: fails to parse during walk: {e}")),
            }
            if visited.len() > 1_000_000 {
                out.problems
                    .push("tree walk exceeded 1M pages — cycle suspected".into());
                break;
            }
        }
        out.reachable_pages = visited.len();
        if out.reachable_pages < regular_ids.len() {
            out.orphan_pages = regular_ids.len() - out.reachable_pages;
        }

        out
    }

    /// 正在重写的索引文件的临时路径: `<文件>.tmp`
    fn temp_path(path: &std::path::Path) -> PathBuf {
        let mut name = path.as_os_str().to_os_string();
        name.push(".tmp");
        PathBuf::from(name)
    }

    /// 把一整份新文件（`[页表][页…]`）写到旁边的临时文件里, 同步之后 rename 覆盖原文件。
    ///
    /// 🔴 0.18.7: 此前 `flush` / `bulk_load` 是在原文件上原地重写 —— 页先落到新位置、文件
    /// 截短, 最后才写新的页表。写到一半被 kill, 留下的是"旧页表 + 新文件": 轻则页表里的
    /// 偏移指向文件末尾之外（打开时认得出来, 见 `with_config`）, 重则偏移都还在文件里、
    /// 指着的却是别的页 —— 页里不存页号, 读出来照样是一张合法的页, 查询静默地走错分支。
    /// 全文索引的 postings 平时不按表重建, 这种文件会一直用下去。
    ///
    /// 现在新文件完整落盘之前原文件一个字节都不动: 任意时刻被 kill, 磁盘上是旧文件或新文件。
    /// 代价是重写期间磁盘上要有两份的空间。留下来的 `.tmp` 在下次打开时删掉。
    ///
    /// 页从 `max(页表长度, min_base)` 开始。`write_pages` 把页依次写进文件（从给出的偏移
    /// 开始）, 返回每一页的偏移（下标是页号, 共 `page_count` 项, 0 号留给页表）。页表的长度
    /// 只取决于页数, 所以先按页数留出位置, 页写完再回头填。
    ///
    /// `entry_count` 是这一份里叶子上键的个数, 由调用方在写页的时候数出来, 记进文件头
    /// （`SuperBlock::entry_count`）。`overflow` 是这一份里写成溢出页的那些页, 同样记进文件头
    /// （`SuperBlock::overflow_pages`）—— 下一次打开就不用再逐页去读。发出去之后内存里那份
    /// 和文件是同一棵树: 不再 dirty。
    fn publish_image(
        &self,
        page_count: usize,
        root_page_id: u64,
        next_page_id: u64,
        entry_count: u64,
        overflow: &HashSet<u64>,
        min_base: u64,
        write_pages: impl FnOnce(&mut File, u64) -> Result<Vec<u64>>,
    ) -> Result<Vec<u64>> {
        let temp = Self::temp_path(&self.storage_path);
        let mut file = File::create(&temp)?;

        let sb_len = Self::superblock_len(page_count)?;
        let first_page_offset = (sb_len as u64).max(min_base);
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&vec![0u8; sb_len])?;

        let offsets = write_pages(&mut file, first_page_offset)?;
        if offsets.len() != page_count || page_count == 0 {
            return Err(StorageError::InvalidData(format!(
                "page table has {} entries, reserved for {}",
                offsets.len(),
                page_count
            )));
        }

        let superblock = SuperBlock {
            magic: BTREE_MAGIC,
            version: BTREE_VERSION,
            root_page_id,
            next_page_id,
            key_size: self.key_size as u32,
            page_offsets: offsets.clone(),
            entry_count,
            overflow_pages: SuperBlock::overflow_bitmap(page_count, overflow)?,
        };
        let sb_bytes = bincode::serialize(&superblock)
            .map_err(|e| StorageError::Serialization(e.to_string()))?;
        if 4 + sb_bytes.len() != sb_len {
            return Err(StorageError::Corruption(format!(
                "superblock for {} pages is {} bytes, reserved {}",
                page_count,
                4 + sb_bytes.len(),
                sb_len
            )));
        }
        // 页与页表一次同步: rename 之前两者都得在盘上（断电之后新文件不能带着空页表）
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&(sb_bytes.len() as u32).to_le_bytes())?;
        file.write_all(&sb_bytes)?;
        file.sync_all()?;
        drop(file);

        std::fs::rename(&temp, &self.storage_path)?;
        // 原来打开着的句柄指着已经被换掉的那个文件: 重新打开
        *self.storage_file.write() = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.storage_path)?;

        *self.stored_entry_count.write() = Some(entry_count);
        self.dirty.store(false, AtomicOrdering::Relaxed);

        Ok(offsets)
    }

    /// 页表有 `page_count` 项时文件头的长度 `[len: u32 LE][SuperBlock]`。页表是定长整数
    /// 序列化, 长度只取决于项数; 溢出页位图（每页一位）也是。
    fn superblock_len(page_count: usize) -> Result<usize> {
        let dummy = SuperBlock {
            magic: BTREE_MAGIC,
            version: BTREE_VERSION,
            root_page_id: 0,
            next_page_id: 0,
            key_size: 0,
            page_offsets: vec![0u64; page_count],
            entry_count: 0,
            overflow_pages: vec![0u8; SuperBlock::overflow_bitmap_len(page_count)],
        };
        Ok(4 + bincode::serialize(&dummy)
            .map_err(|e| StorageError::Serialization(e.to_string()))?
            .len())
    }

    /// Sync superblock to disk
    fn sync_superblock(&self) -> Result<()> {
        let root_id = *self.root_page_id.read();
        let next_id = *self.next_page_id.read();
        let page_offsets = self.page_offsets.read();
        let overflow_bitmap =
            SuperBlock::overflow_bitmap(page_offsets.len(), &self.overflow_page_ids.read())?;

        let superblock = SuperBlock {
            magic: BTREE_MAGIC,
            version: BTREE_VERSION,
            root_page_id: root_id,
            next_page_id: next_id,
            key_size: self.key_size as u32,
            page_offsets: page_offsets.clone(),
            // 原地同步页表之后, 盘上的叶子已经不只是上次整份写出的那些: 条目数没人知道
            entry_count: ENTRY_COUNT_UNKNOWN,
            overflow_pages: overflow_bitmap,
        };

        let sb_bytes = bincode::serialize(&superblock)
            .map_err(|e| StorageError::Serialization(e.to_string()))?;

        // Write [len: u32 LE][data]
        let header_len = 4 + sb_bytes.len();
        // 🔴 Clobber guard: an oversized offsets table writing past the
        // first on-disk page destroys live data silently (the bulk_load
        // bug this gate closes). Fail loudly instead.
        if let Some(min_page_off) = page_offsets.iter().copied().filter(|&o| o != 0).min() {
            if header_len as u64 > min_page_off {
                return Err(StorageError::Corruption(format!(
                    "superblock ({}B) would overwrite the first page at offset {} —                      page table grew beyond its reserve",
                    header_len, min_page_off
                )));
            }
        }
        let mut buf = vec![0u8; header_len];
        buf[0..4].copy_from_slice(&(sb_bytes.len() as u32).to_le_bytes());
        buf[4..].copy_from_slice(&sb_bytes);

        let mut file = self.storage_file.write();

        file.seek(SeekFrom::Start(0))?;
        file.write_all(&buf)?;
        file.sync_all()?;
        drop(file);

        *self.stored_entry_count.write() = None;
        self.dirty.store(true, AtomicOrdering::Relaxed);

        Ok(())
    }

    /// Write overflow page chain for large value
    /// Returns the first overflow page ID
    fn write_overflow_chain(&self, data: &[u8]) -> Result<u64> {
        let mut remaining = data;
        let mut first_page_id = None;

        while !remaining.is_empty() {
            // Allocate new overflow page
            let page_id = {
                let mut next = self.next_page_id.write();
                let id = *next;
                *next += 1;
                // Debug logging removed for performance
                id
            };

            if first_page_id.is_none() {
                first_page_id = Some(page_id);
            }

            // Determine chunk size
            let chunk_size = remaining.len().min(OVERFLOW_DATA_SIZE);
            let chunk = &remaining[..chunk_size];

            // Build overflow page: [next_page_id:8][data_len:4][data:chunk_size]
            let mut page_buf = vec![0u8; PAGE_SIZE];

            // Next page ID (0 if this is the last page)
            let next_page_id = if remaining.len() > chunk_size {
                // More data remaining, will allocate next page
                let next = self.next_page_id.read();
                *next // Peek at next ID
            } else {
                0 // Last page
            };

            page_buf[0..8].copy_from_slice(&next_page_id.to_le_bytes());

            // Safety check for u32 conversion
            if chunk_size > u32::MAX as usize {
                return Err(StorageError::InvalidData(format!(
                    "Chunk size {} exceeds u32::MAX",
                    chunk_size
                )));
            }

            page_buf[8..12].copy_from_slice(&(chunk_size as u32).to_le_bytes());
            page_buf[12..12 + chunk_size].copy_from_slice(chunk);

            // Write overflow page to disk (append at file end)
            let mut file = self.storage_file.write();

            let file_end = file.metadata()?.len().max(SUPERBLOCK_RESERVE);
            file.seek(SeekFrom::Start(file_end))?;
            file.write_all(&page_buf)?;

            // Record offset in page table and track as overflow page
            {
                let mut offsets = self.page_offsets.write();
                let idx = page_id as usize;
                if idx >= offsets.len() {
                    offsets.resize(idx + 1, 0);
                }
                offsets[idx] = file_end;
            }
            self.overflow_page_ids.write().insert(page_id);

            remaining = &remaining[chunk_size..];
        }

        Ok(first_page_id.unwrap())
    }

    /// Read overflow page chain
    fn read_overflow_chain(&self, first_page_id: u64, total_size: u64) -> Result<Vec<u8>> {
        let mut result = Vec::with_capacity(total_size as usize);
        let mut page_id = first_page_id;
        let mut iteration = 0;

        while page_id != 0 {
            iteration += 1;
            if iteration > 1000 {
                return Err(StorageError::InvalidData(format!(
                    "Overflow chain too long ({}+ pages), possible corruption",
                    iteration
                )));
            }

            // Read overflow page using page table
            let file_offset = {
                let offsets = self.page_offsets.read();
                let idx = page_id as usize;
                if idx >= offsets.len() || offsets[idx] == 0 {
                    return Err(StorageError::Corruption(format!(
                        "Overflow page {} not found in page table",
                        page_id
                    )));
                }
                offsets[idx]
            };

            use crate::platform_io::PositionalRead as _;
            let file = self.storage_file.read();

            let mut page_buf = vec![0u8; PAGE_SIZE];
            file.read_exact_at(&mut page_buf, file_offset)?;

            // Parse overflow page
            let next_page_id = u64::from_le_bytes([
                page_buf[0],
                page_buf[1],
                page_buf[2],
                page_buf[3],
                page_buf[4],
                page_buf[5],
                page_buf[6],
                page_buf[7],
            ]);

            let data_len =
                u32::from_le_bytes([page_buf[8], page_buf[9], page_buf[10], page_buf[11]]) as usize;

            if data_len > OVERFLOW_DATA_SIZE {
                return Err(StorageError::Corruption(format!(
                    "Invalid overflow data_len {} at page {} (max {})",
                    data_len, page_id, OVERFLOW_DATA_SIZE
                )));
            }

            // Append data
            result.extend_from_slice(&page_buf[12..12 + data_len]);

            page_id = next_page_id;
        }

        Ok(result)
    }

    /// Range query: get all key-value pairs where start <= key <= end
    /// Returns Vec<(K, Vec<u8>)>
    ///
    /// Algorithm:
    /// 1. Find first leaf containing keys >= start
    /// 2. Scan leaf chain sequentially using next_leaf pointers
    /// 3. Stop when key > end
    pub fn range(&self, start: &K, end: &K) -> Result<Vec<(K, Vec<u8>)>> {
        let root_id = *self.root_page_id.read();

        if root_id == 0 {
            return Ok(Vec::new());
        }

        // Step 1: Find first leaf that may contain keys >= start
        let first_leaf_id = self.find_leaf_for_key(root_id, start)?;

        // Step 2: Scan leaf chain
        // 🚀 P1 优化：预分配容量（估算范围大小，假设平均 10 个结果）
        let mut results = Vec::with_capacity(10);
        self.scan_leaf_chain(first_leaf_id, start, end, &mut results)?;

        Ok(results)
    }

    /// Range query with early termination limit
    ///
    /// Returns at most `limit` key-value pairs where start <= key <= end
    /// Significantly faster than range() + take() because it stops scanning early
    pub fn range_with_limit(&self, start: &K, end: &K, limit: usize) -> Result<Vec<(K, Vec<u8>)>> {
        let root_id = *self.root_page_id.read();

        if root_id == 0 || limit == 0 {
            return Ok(Vec::new());
        }

        // Step 1: Find first leaf that may contain keys >= start
        let first_leaf_id = self.find_leaf_for_key(root_id, start)?;

        // Step 2: Scan leaf chain with limit
        let mut results = Vec::with_capacity(limit.min(10));
        self.scan_leaf_chain_with_limit(first_leaf_id, start, end, &mut results, limit)?;

        Ok(results)
    }

    /// Keys-only range scan: returns the keys in [start, end] WITHOUT
    /// materializing values (no overflow-page reads). One sequential leaf
    /// pass — use for metadata walks (e.g. FTS shard discovery) instead of N
    /// point lookups, each of which pays a root-to-leaf descent plus a page
    /// deserialize that interleaved writes keep evicting from the cache.
    pub fn range_keys(&self, start: &K, end: &K) -> Result<Vec<K>> {
        let root_id = *self.root_page_id.read();
        if root_id == 0 {
            return Ok(Vec::new());
        }
        let first_leaf_id = self.find_leaf_for_key(root_id, start)?;
        let mut keys = Vec::new();
        let mut current_leaf_id = first_leaf_id;
        while current_leaf_id != INVALID_PAGE_ID {
            let page_arc = self.read_page_arc(current_leaf_id)?;
            let page = page_arc.read();
            if !page.is_leaf {
                return Err(StorageError::Index("Expected leaf node".into()));
            }
            for i in 0..page.num_keys {
                let key = &page.keys[i];
                if key > end {
                    return Ok(keys);
                }
                if key >= start {
                    keys.push(key.clone());
                }
            }
            current_leaf_id = page.next_leaf;
        }
        Ok(keys)
    }

    /// Find leaf node that should contain the given key
    fn find_leaf_for_key(&self, page_id: u64, key: &K) -> Result<u64> {
        let page_arc = self.read_page_arc(page_id)?;
        let page = page_arc.read();

        if page.is_leaf {
            return Ok(page_id);
        }

        // Internal node: binary search to find child
        let child_idx = match page.keys.binary_search(key) {
            Ok(idx) => idx + 1,
            Err(idx) => idx,
        };

        if child_idx >= page.children.len() {
            return Err(StorageError::Index(format!(
                "Child index {} out of bounds (num_children={}, num_keys={})",
                child_idx,
                page.children.len(),
                page.num_keys
            )));
        }

        let child_id = page.children[child_idx];

        if child_id == 0 {
            return Err(StorageError::Corruption(format!(
                "Invalid child_id=0 at page {}, child_idx={}",
                page_id, child_idx
            )));
        }

        // Drop read guards before recursive call
        drop(page);
        drop(page_arc);

        self.find_leaf_for_key(child_id, key)
    }

    /// Scan the leaf chain from the page that holds `start`, collecting the
    /// keys in `[start, end]` — all of them, or at most `limit`.
    ///
    /// 🔴 0.18.7: 走到开头已经在 `end` 之后的第一个叶子就停 —— 前提是走过来的页按页有序
    /// （每一页的第一个键不小于上一页的最后一个键）, 边走边核对; 对不上的话回到原来的样子,
    /// 读到底。此前两个扫描函数都一律读到底（带 `limit` 的那个也只在凑够 `limit` 个之后才
    /// 停）, 理由是"页分裂可能让键跨页乱序": 范围查询的代价因此正比于起点到索引末尾的叶子数
    /// —— 30 万条的索引上 `BETWEEN 5000 AND 5010`（110 行）要把后面八成的叶子读一遍, 45 ms;
    /// 范围里一行都没有时是整棵树。
    ///
    /// 🚀 预读下一个叶子节点
    fn scan_leaf_chain(
        &self,
        start_leaf_id: u64,
        start: &K,
        end: &K,
        results: &mut Vec<(K, Vec<u8>)>,
    ) -> Result<()> {
        self.scan_leaf_chain_impl(start_leaf_id, start, end, results, None)
    }

    /// [`Self::scan_leaf_chain`] that stops after `limit` keys
    fn scan_leaf_chain_with_limit(
        &self,
        start_leaf_id: u64,
        start: &K,
        end: &K,
        results: &mut Vec<(K, Vec<u8>)>,
        limit: usize,
    ) -> Result<()> {
        self.scan_leaf_chain_impl(start_leaf_id, start, end, results, Some(limit))
    }

    fn scan_leaf_chain_impl(
        &self,
        start_leaf_id: u64,
        start: &K,
        end: &K,
        results: &mut Vec<(K, Vec<u8>)>,
        limit: Option<usize>,
    ) -> Result<()> {
        let mut current_leaf_id = start_leaf_id;
        let mut prefetch_page: Option<Arc<RwLock<Page<K>>>> = None;
        // The last key of the page before, while the chain has been in order;
        // `None` once a page contradicted the one before it.
        let mut chain_in_order: Option<Option<K>> = Some(None);

        while current_leaf_id != INVALID_PAGE_ID && limit.is_none_or(|l| results.len() < l) {
            // Use prefetched page if available, otherwise load
            let page_arc = if let Some(prefetched) = prefetch_page.take() {
                prefetched
            } else {
                self.read_page_arc(current_leaf_id)?
            };
            let page = page_arc.read();

            if !page.is_leaf {
                return Err(StorageError::Index("Expected leaf node".into()));
            }

            let first = page.keys.first().cloned();
            if let Some(previous_last) = &chain_in_order {
                if let (Some(prev), Some(first)) = (previous_last, &first) {
                    if first < prev {
                        chain_in_order = None;
                    }
                }
                if chain_in_order.is_some() {
                    if let Some(first) = &first {
                        if first > end {
                            // In order so far, and past `end` already:
                            // every key after this is larger still.
                            break;
                        }
                    }
                    if let Some(last) = page.keys.last() {
                        chain_in_order = Some(Some(last.clone()));
                    }
                }
            }

            for i in 0..page.num_keys {
                if limit.is_some_and(|l| results.len() >= l) {
                    return Ok(());
                }
                let key = &page.keys[i];

                if key <= end && key >= start {
                    let value = &page.values[i];

                    let actual_value =
                        if value.len() == 20 && value[0..4] == OVERFLOW_MARKER.to_le_bytes() {
                            let overflow_page_id = u64::from_le_bytes([
                                value[4], value[5], value[6], value[7], value[8], value[9],
                                value[10], value[11],
                            ]);

                            let total_size = u64::from_le_bytes([
                                value[12], value[13], value[14], value[15], value[16], value[17],
                                value[18], value[19],
                            ]);

                            if overflow_page_id == 0 {
                                return Err(StorageError::InvalidData(format!(
                                    "Overflow page_id is 0 for key in page {}",
                                    current_leaf_id
                                )));
                            }

                            self.read_overflow_chain(overflow_page_id, total_size)?
                        } else {
                            value.clone()
                        };

                    results.push((key.clone(), actual_value));
                }
            }

            // Prefetch next leaf page (Arc clone only — no Page copy)
            let next_leaf_id = page.next_leaf;

            if next_leaf_id != INVALID_PAGE_ID {
                prefetch_page = Some(self.read_page_arc(next_leaf_id)?);
            }

            // Move to next leaf
            current_leaf_id = next_leaf_id;
        }

        Ok(())
    }

    /// Reconstruct overflow_page_ids by scanning page_offsets on file load.
    ///
    /// 🔑 BUG #47 (external production review): the old heuristic classified a
    /// page as overflow ONLY when `content_len` (u16 at bytes[13..15]) was
    /// outside [16, 65535]. Overflow pages share page_offsets but their bytes
    /// [13..15] are DATA bytes — any posting-list chunk with those two bytes
    /// ≥ 16 was misclassified as a regular B+Tree page. A later flush() then
    /// failed `Page::deserialize` on it, printed "skipping corrupt page", and
    /// DROPPED the overflow page from the rewrite — silently losing large
    /// posting lists ("Overflow page N not found in page table" after the
    /// next reopen).
    ///
    /// The classification below is deterministic from the 16-byte header:
    /// for an overflow page `[next_page_id:8][data_len:4][data...]` with
    /// data_len ∈ [1, 4084], bytes[5..13] read as u64 are
    /// `(data_len as u64) << 24 | (data[0] as u64) << 56` ≥ 2^24, while a
    /// regular page's next_leaf is always a small page id (< next_page_id,
    /// the file's page counter) or INVALID_PAGE_ID (u64::MAX). While the file
    /// holds fewer than 2^24 pages (67 GB of index — impossible today), no
    /// overflow page can fake a legal next_leaf and vice versa.
    fn reconstruct_overflow_ids(&self) {
        use crate::platform_io::PositionalRead as _;
        let offsets = self.page_offsets.read();
        let next_pid_bound = *self.next_page_id.read();
        let file = self.storage_file.read();
        let mut overflow_ids = HashSet::new();

        for (page_id, &file_offset) in offsets.iter().enumerate() {
            if file_offset == 0 || page_id == 0 {
                continue;
            }
            let mut buf = [0u8; HEADER_SIZE];
            if file.read_exact_at(&mut buf, file_offset).is_err() {
                continue;
            }
            if !Self::header_looks_regular(&buf, next_pid_bound) {
                // Not a valid B+Tree page header — must be an overflow page
                overflow_ids.insert(page_id as u64);
            }
        }

        *self.overflow_page_ids.write() = overflow_ids;
    }

    /// Deterministic 16-byte-header classifier shared by the reopen scan and
    /// the flush self-heal. Returns true only if the bytes could have been
    /// written by `Page::serialize` (or bulk_load's inline leaf writer, same
    /// layout). See `reconstruct_overflow_ids` for why this is exact.
    fn header_looks_regular(buf: &[u8; HEADER_SIZE], next_pid_bound: u64) -> bool {
        let is_leaf = buf[0];
        if is_leaf > 1 {
            return false;
        }
        let num_keys = u32::from_le_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
        // A serialized page holds at most (PAGE_SIZE - HEADER) / (key_size + 4)
        // entries; key_size ≥ 1, so num_keys > PAGE_SIZE is impossible. Also
        // rejects the huge garbage counts parsed from overflow payload.
        if num_keys > PAGE_SIZE {
            return false;
        }
        let next_leaf = u64::from_le_bytes([
            buf[5], buf[6], buf[7], buf[8], buf[9], buf[10], buf[11], buf[12],
        ]);
        if next_leaf != INVALID_PAGE_ID && next_leaf >= next_pid_bound {
            return false;
        }
        let content_len = u16::from_le_bytes([buf[13], buf[14]]) as usize;
        if content_len < HEADER_SIZE {
            return false;
        }
        // serialize()/bulk_load always write 0 in the reserved byte.
        buf[15] == 0
    }

    /// Full-buffer overflow-page validator (flush self-heal defense). Layout:
    /// `[next_page_id:8][data_len:4][data chunk][zero padding to PAGE_SIZE]`.
    fn looks_like_overflow_page(buf: &[u8], next_pid_bound: u64) -> bool {
        if buf.len() < PAGE_SIZE {
            return false;
        }
        let next_page_id = u64::from_le_bytes([
            buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
        ]);
        // Chain: 0 = end, otherwise a page id allocated from the counter.
        if next_page_id != 0 && next_page_id >= next_pid_bound {
            return false;
        }
        let data_len = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]) as usize;
        if data_len == 0 || data_len > OVERFLOW_DATA_SIZE {
            return false;
        }
        // write_overflow_chain zero-pads the tail of the PAGE_SIZE buffer.
        buf[OVERFLOW_PAGE_HEADER + data_len..PAGE_SIZE]
            .iter()
            .all(|&b| b == 0)
    }

    /// Get the next page ID (for checking if tree is empty).
    pub fn next_page_id(&self) -> u64 {
        *self.next_page_id.read()
    }

    /// 🚀 Bulk-load sorted entries into a fresh B+Tree. O(N/B) sequential writes.
    /// Uses Page::serialize (same format as write_page) + sync_superblock
    /// (same format as normal path) — fully compatible with read_page.
    /// Diagnostic: number of pages currently held in the LRU page cache.
    pub fn cached_pages(&self) -> usize {
        self.page_cache.read().len()
    }

    pub fn bulk_load(&mut self, mut entries: Vec<K>) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        entries.dedup();

        // 🔑 Leaf page capacity MUST respect PAGE_SIZE: read_page_arc() rejects
        // pages with content_len > PAGE_SIZE. The previous 16384 constant built
        // ~16KB leaf pages which failed validation on read (>4096), corrupting
        // the index for any dataset spanning 2+ leaf pages (300+ entries). Use
        // PAGE_SIZE consistently for both leaf and internal page sizing.
        let max_keys = ((PAGE_SIZE - HEADER_SIZE) / (self.key_size + 4 + 4)).max(self.max_keys);
        let n = entries.len();
        let key_size = self.key_size;

        // Page format for empty-value leaf: 16-byte header + num_keys*key_size + num_keys*4 (value offsets, all 0).
        // Pre-calculate total leaf content size for reserve.
        let num_leaf_pages = n.div_ceil(max_keys);
        let leaf_content_per_page = HEADER_SIZE + max_keys * key_size + max_keys * 4 + max_keys * 4;
        let total_est = num_leaf_pages * leaf_content_per_page + 8192;

        use std::io::{Seek, SeekFrom, Write};
        let mut write_buf: Vec<u8> = Vec::with_capacity(total_est);
        let mut offsets = self.page_offsets.write();
        let mut file_pos: u64 = SUPERBLOCK_RESERVE;
        let mut next_pid: u64 = 1;

        // Inline serializer for leaf pages with empty values — writes directly
        // to write_buf, avoiding Page struct + Vec allocation per page.
        // Format: [is_leaf:1][num_keys:4][next_leaf:8][content_len:2][reserved:1]
        //         [keys: num_keys * key_size][value_offsets: num_keys * 4 (all 0)]
        let mut leaf_info: Vec<(u64, K)> = Vec::new();
        let mut chunk_start = 0;
        while chunk_start < n {
            let chunk_end = (chunk_start + max_keys).min(n);
            let num_keys = chunk_end - chunk_start;

            // Serialize leaf page directly into write_buf.
            // Value format: [offsets: num_keys*4][data: num_keys * 4 (length=0 u32 each)]
            let content_size = HEADER_SIZE + num_keys * key_size + num_keys * 4 + num_keys * 4;
            let start = write_buf.len();

            // Header
            write_buf.push(1u8); // is_leaf
            write_buf.extend_from_slice(&(num_keys as u32).to_le_bytes());
            let next_leaf = if chunk_end >= n {
                INVALID_PAGE_ID
            } else {
                next_pid + 1
            };
            write_buf.extend_from_slice(&next_leaf.to_le_bytes());
            write_buf.extend_from_slice(&(content_size as u16).to_le_bytes());
            write_buf.push(0u8); // reserved

            // Keys
            for i in chunk_start..chunk_end {
                let kb = entries[i].serialize();
                write_buf.extend_from_slice(&kb);
            }
            // Value offsets: each value has offset = prev_offset + 4 (for the
            // length prefix u32). Empty values have 0 bytes data but still
            // consume 4 bytes (the length=0 u32).
            let mut val_off: u32 = 0;
            for _ in chunk_start..chunk_end {
                write_buf.extend_from_slice(&val_off.to_le_bytes());
                val_off += 4; // 4 bytes for the length u32 (data is 0 bytes)
            }
            // Value data: each empty value is just a length=0 u32.
            for _ in chunk_start..chunk_end {
                write_buf.extend_from_slice(&0u32.to_le_bytes()); // length = 0
            }

            // Record offset
            let pid = next_pid as usize;
            if pid >= offsets.len() {
                offsets.resize(pid + 1, 0);
            }
            offsets[pid] = file_pos;
            file_pos += (write_buf.len() - start) as u64;

            // Save first key for internal page construction.
            leaf_info.push((next_pid, entries[chunk_start].clone()));
            next_pid += 1;
            chunk_start = chunk_end;
        }

        // Phase 2: Build internal pages bottom-up (using Page::serialize).
        // Internal pages have a different layout than leaf pages: keys + child_ids
        // (8 bytes each) instead of keys + value_offsets + value_data.
        // Calculate max internal keys: (PAGE_SIZE - HEADER_SIZE) / (key_size + 8)
        let max_internal_keys = ((PAGE_SIZE - HEADER_SIZE) / (key_size + 8)).max(4);
        let mut current_level = leaf_info;
        while current_level.len() > 1 {
            let mut next_level: Vec<(u64, K)> = Vec::new();
            let mut idx = 0;
            while idx < current_level.len() {
                let group_end = (idx + max_internal_keys + 1).min(current_level.len());
                let children: Vec<u64> = current_level[idx..group_end]
                    .iter()
                    .map(|(pid, _)| *pid)
                    .collect();
                let sep_keys: Vec<K> = current_level[idx + 1..group_end]
                    .iter()
                    .map(|(_, k)| k.clone())
                    .collect();
                let first_key = current_level[idx].1.clone();

                let mut page = Page::new_internal(next_pid, max_internal_keys);
                page.keys = sep_keys;
                page.children = children;
                page.num_keys = page.keys.len();

                let buf = page.serialize(self.key_size)?;
                let pid = page.page_id as usize;
                if pid >= offsets.len() {
                    offsets.resize(pid + 1, 0);
                }
                offsets[pid] = file_pos;
                file_pos += buf.len() as u64;
                write_buf.extend_from_slice(&buf);

                next_level.push((next_pid, first_key));
                next_pid += 1;
                idx = group_end;
            }
            current_level = next_level;
        }

        let root_id = current_level[0].0;

        // 🔴 Size the superblock BEFORE placing pages. The offsets table is
        // 8 bytes per page (fixed-int bincode): at ~49 keys/leaf a
        // million-entry build makes ~21K pages ⇒ ~171KB of table — MORE than
        // the 128KB SUPERBLOCK_RESERVE. Pages used to be written at the
        // fixed reserve and the closing sync_superblock() then overwrote the
        // first ~40KB of them with the oversized table ("skipping corrupt
        // page 1..11 during flush" at the next open; every skipped page is
        // silently dropped from the rewrite, losing index entries). The
        // table's serialized LENGTH is independent of the offset VALUES, so
        // a dummy with the final length pins the exact base first.
        let sb_len = Self::superblock_len(next_pid as usize)? as u64;
        let base = sb_len.max(SUPERBLOCK_RESERVE);

        // 新页表只有这次写出的页。`offsets`（bulk_load 开头取得的那份）里页号更大的项是
        // 旧树的, 原地重写时它们被原样抄进新文件: 没有谁能走到, 却占着位置、下次刷盘还要
        // 被当成页读一遍。
        let mut new_offsets: Vec<u64> = offsets.iter().copied().take(next_pid as usize).collect();
        drop(offsets);
        for off in new_offsets.iter_mut() {
            if *off != 0 {
                *off += base - SUPERBLOCK_RESERVE;
            }
        }

        // 🔴 0.18.7: 整份写进旁边的新文件再 rename 覆盖（见 `publish_image`）; 此前是在原
        // 文件上就地覆盖、最后才写页表。
        let offsets = self.publish_image(
            next_pid as usize,
            root_id,
            next_pid,
            n as u64,
            // Empty values only: nothing in this image is an overflow page.
            &HashSet::new(),
            SUPERBLOCK_RESERVE,
            |file, _| {
                file.seek(SeekFrom::Start(base))?;
                file.write_all(&write_buf)?;
                Ok(new_offsets)
            },
        )?;

        *self.root_page_id.write() = root_id;
        *self.next_page_id.write() = next_pid;
        *self.page_offsets.write() = offsets;
        // Page ids start over at 1: an id the old tree used for an overflow
        // page may be a leaf of this one.
        self.overflow_page_ids.write().clear();
        self.page_cache.write().clear();

        Ok(())
    }

    /// Flush all dirty pages to disk (cache-granularity, requires cache_size >= num_pages)
    ///
    /// Rewrites the whole file. Nothing to do — and nothing written — when no
    /// page or page table has been written since the last full one.
    pub fn flush(&mut self) -> Result<()> {
        if !self.is_dirty() {
            return Ok(());
        }
        let _lock = self.flush_lock.lock();
        if !self.is_dirty() {
            return Ok(());
        }

        // Collect all pages from cache and from page_offsets (for evicted pages)
        let page_offsets_snapshot = {
            let offsets = self.page_offsets.read();
            offsets.clone()
        };

        // Identify overflow pages — they share page_offsets but have different binary format
        let overflow_ids: HashSet<u64> = self.overflow_page_ids.read().clone();

        let mut all_page_ids: BTreeSet<u64> = page_offsets_snapshot
            .iter()
            .enumerate()
            .filter(|(id, &off)| off != 0 && !overflow_ids.contains(&(*id as u64)))
            .map(|(id, _)| id as u64)
            .collect();

        {
            let cache = self.page_cache.read();
            for (id, _) in cache.iter() {
                all_page_ids.insert(*id);
            }
        }

        if all_page_ids.is_empty() {
            return Ok(());
        }

        // Load all pages from cache or disk.
        // Cache hit: use in-memory copy. Cache miss: try disk. Disk failure: skip.
        let mut pages: Vec<(u64, Page<K>)> = Vec::with_capacity(all_page_ids.len());
        // 🔑 BUG #47 self-heal: ids the reopen scan misclassified as regular
        // pages (legacy files written before the deterministic classifier)
        // that are actually overflow pages, re-identified here by full-buffer
        // shape validation and rewritten as raw overflow data instead of
        // being dropped.
        let mut healed_overflow: Vec<(u64, [u8; PAGE_SIZE])> = Vec::new();
        for page_id in &all_page_ids {
            let page_opt = {
                let mut cache = self.page_cache.write();
                cache.get(page_id).map(|arc| arc.read().clone())
            };

            if let Some(p) = page_opt {
                pages.push((*page_id, p));
                continue;
            }

            // Cache miss — try to load from disk
            let file_offset = {
                let idx = *page_id as usize;
                if idx >= page_offsets_snapshot.len() || page_offsets_snapshot[idx] == 0 {
                    continue; // never written to disk
                }
                page_offsets_snapshot[idx]
            };

            // Load from disk using positional read (no write lock)
            match (|| -> Result<Page<K>> {
                use crate::platform_io::PositionalRead as _;
                let file = self.storage_file.read();

                let mut header_buf = [0u8; HEADER_SIZE];
                file.read_exact_at(&mut header_buf, file_offset)?;
                let content_len = u16::from_le_bytes([header_buf[13], header_buf[14]]) as usize;
                if !(HEADER_SIZE..=65536).contains(&content_len) {
                    return Err(StorageError::Corruption("bad content_len".into()));
                }
                let mut buf = vec![0u8; content_len];
                file.read_exact_at(&mut buf, file_offset)?;
                Page::deserialize(*page_id, &buf, self.key_size)
            })() {
                Ok(page) => pages.push((*page_id, page)),
                Err(e) => {
                    // 🔑 BUG #47: before dropping the page, re-validate the
                    // bytes as an OVERFLOW page. Legacy files (written before
                    // the deterministic reopen classifier) can carry overflow
                    // pages the old heuristic misfiled as regular — skipping
                    // them here used to destroy large posting lists. The live
                    // next_page_id counter bounds every id this file ever
                    // allocated, including pages appended this session.
                    // Order matters: a page whose 16-byte header still LOOKS
                    // regular is a genuinely corrupt regular page (keep the
                    // warn+skip); only header-not-regular + valid overflow
                    // shape is healed as an overflow page.
                    let next_pid_bound = *self.next_page_id.read();
                    let mut raw = [0u8; PAGE_SIZE];
                    let overflow_ok = {
                        let file = self.storage_file.read();
                        file.read_exact_at(&mut raw, file_offset).is_ok()
                            && !Self::header_looks_regular(
                                &{
                                    let mut h = [0u8; HEADER_SIZE];
                                    h.copy_from_slice(&raw[..HEADER_SIZE]);
                                    h
                                },
                                next_pid_bound,
                            )
                            && Self::looks_like_overflow_page(&raw, next_pid_bound)
                    };
                    if overflow_ok {
                        healed_overflow.push((*page_id, raw));
                        self.overflow_page_ids.write().insert(*page_id);
                    } else {
                        // Page was on disk but failed to load — log warning
                        // Don't fail the entire flush; skip this page to avoid checkpoint crash
                        eprintln!(
                            "[MoteDB] Warning: skipping corrupt page {} during flush: {}",
                            page_id, e
                        );
                    }
                }
            }
        }
        pages.sort_by_key(|(id, _)| *id);

        // 🔴 0.18.7: 只保留还能从叶子的溢出标记走到的溢出页。`write_page` 每写一次带大值的
        // 页, 都为其中每个大值新写一条溢出链 —— 调用方手里那一页仍是完整的值, 这一页再写
        // 一次（再插一个键、分裂、批量写入的下一批落到同一个叶节）就再写一条。旧链的页号
        // 还留在 page_offsets 和 overflow_page_ids 里, 而下面的重写此前把
        // overflow_page_ids 里的页原样抄进新文件: 大值的每一个版本都永远留着。全文索引的
        // 词位置是一个词一整块, 批量建立时每个叶节被写好几次 —— 2 万篇文档的一个索引里
        // 9,376 个溢出页有 2,300 多个是这样留下的。
        let mut live_overflow: HashSet<u64> = HashSet::new();
        {
            use crate::platform_io::PositionalRead as _;
            let file = self.storage_file.read();
            for (_, page) in &pages {
                if !page.is_leaf {
                    continue;
                }
                for value in &page.values {
                    if value.len() != 20 || value[..4] != OVERFLOW_MARKER.to_le_bytes() {
                        continue;
                    }
                    let mut pid = u64::from_le_bytes(value[4..12].try_into().expect("8 bytes"));
                    let mut hops = 0usize;
                    while pid != 0 && live_overflow.insert(pid) {
                        // 与 read_overflow_chain 同一个上限
                        hops += 1;
                        if hops > 1000 {
                            break;
                        }
                        let idx = pid as usize;
                        if idx >= page_offsets_snapshot.len() || page_offsets_snapshot[idx] == 0 {
                            break;
                        }
                        let mut head = [0u8; 8];
                        if file
                            .read_exact_at(&mut head, page_offsets_snapshot[idx])
                            .is_err()
                        {
                            break;
                        }
                        pid = u64::from_le_bytes(head);
                    }
                }
            }
        }
        // 🔑 Read every on-disk overflow page into memory BEFORE the
        // rewrite below. The rewrite starts right after the superblock and
        // moves forward through the file — it can overwrite the OLD
        // positions of overflow pages, so copying them afterwards (as this
        // flush used to do) read back freshly-written B+Tree bytes as
        // overflow data and corrupted every large value ("Invalid overflow
        // data_len …" / "Overflow page N not found in page table" after the
        // next open).
        use crate::platform_io::PositionalRead as _;
        let mut overflow_pages: Vec<(u64, [u8; PAGE_SIZE])> =
            Vec::with_capacity(live_overflow.len());
        {
            let file = self.storage_file.read();
            for overflow_id in &live_overflow {
                let idx = *overflow_id as usize;
                if idx >= page_offsets_snapshot.len() || page_offsets_snapshot[idx] == 0 {
                    continue; // not on disk yet
                }
                let mut page_buf = [0u8; PAGE_SIZE];
                file.read_exact_at(&mut page_buf, page_offsets_snapshot[idx])?;
                overflow_pages.push((*overflow_id, page_buf));
            }
        }
        // 这一份里的溢出页: 还被引用的那些, 加上自愈认出来的那些。不再被引用的页不进新文件。
        // 文件头记下它们（`publish_image`）, 内存里这份与文件相同 —— 下一次 flush 按同一份
        // 区分, 下一次打开不必再读页。
        let written_overflow: HashSet<u64> = overflow_pages
            .iter()
            .map(|(id, _)| *id)
            .chain(healed_overflow.iter().map(|(id, _)| *id))
            .collect();
        // 🔴 0.18.7: 页依次写进旁边的新文件, 页紧挨着页表; 写完、同步之后 rename 覆盖原文件
        // （见 `publish_image`）。此前是在原文件上重写再截短, 被 kill 会留下旧页表配新文件。
        // Note: large values were converted to overflow markers at insert time; pages are
        // written here as they are.
        let page_count = pages
            .iter()
            .map(|(id, _)| *id)
            .chain(overflow_pages.iter().map(|(id, _)| *id))
            .chain(healed_overflow.iter().map(|(id, _)| *id))
            .max()
            .unwrap_or(0) as usize
            + 1;
        let key_size = self.key_size;
        let entry_count: u64 = pages
            .iter()
            .filter(|(_, page)| page.is_leaf)
            .map(|(_, page)| page.num_keys as u64)
            .sum();
        let new_offsets = self.publish_image(
            page_count,
            *self.root_page_id.read(),
            *self.next_page_id.read(),
            entry_count,
            &written_overflow,
            0,
            move |file, mut offset| {
                let mut new_offsets = vec![0u64; page_count]; // index 0 = superblock
                for (page_id, working) in pages {
                    let buf = working.serialize(key_size)?;
                    file.write_all(&buf)?;
                    new_offsets[page_id as usize] = offset;
                    offset += buf.len() as u64;
                }
                // Overflow pages are PAGE_SIZE bytes with format
                // [next_page_id:8][data_len:4][data...].
                for (overflow_id, page_buf) in overflow_pages.into_iter().chain(healed_overflow) {
                    file.write_all(page_buf.as_slice())?;
                    new_offsets[overflow_id as usize] = offset;
                    offset += PAGE_SIZE as u64;
                }
                Ok(new_offsets)
            },
        )?;

        *self.page_offsets.write() = new_offsets;
        *self.overflow_page_ids.write() = written_overflow;

        // Clear cache to free memory
        self.page_cache.write().clear();

        Ok(())
    }

    /// Write page to disk (append-only, offset recorded in page table)
    fn write_page(&self, page: &Page<K>) -> Result<()> {
        let mut working_page = page.clone();

        if working_page.is_leaf {
            for i in 0..working_page.values.len() {
                let value = &working_page.values[i];
                let is_overflow_marker =
                    value.len() == 20 && value[0..4] == OVERFLOW_MARKER.to_le_bytes();

                if value.len() > OVERFLOW_THRESHOLD && !is_overflow_marker {
                    let overflow_page_id = self.write_overflow_chain(value)?;
                    let mut marker = Vec::with_capacity(20);
                    marker.extend_from_slice(&OVERFLOW_MARKER.to_le_bytes());
                    marker.extend_from_slice(&overflow_page_id.to_le_bytes());
                    marker.extend_from_slice(&(value.len() as u64).to_le_bytes());
                    working_page.values[i] = marker;
                }
            }
        }

        let buf = working_page.serialize(self.key_size)?;

        let mut file = self.storage_file.write();

        let file_end = file.metadata()?.len().max(SUPERBLOCK_RESERVE);

        file.seek(SeekFrom::Start(file_end))?;
        file.write_all(&buf)?;

        // Record offset in page table
        {
            let mut offsets = self.page_offsets.write();
            let idx = working_page.page_id as usize;
            if idx >= offsets.len() {
                offsets.resize(idx + 1, 0);
            }
            offsets[idx] = file_end;
        }

        if self.config.immediate_sync {
            file.sync_all()?;
        }

        // Update cache
        let mut cache = self.page_cache.write();
        working_page.dirty = false;
        cache.put(working_page.page_id, Arc::new(RwLock::new(working_page)));
        drop(cache);

        // The page landed at a new offset: the file no longer describes the tree.
        self.dirty.store(true, AtomicOrdering::Relaxed);

        Ok(())
    }

    /// Read page from disk using page table
    fn read_page(&self, page_id: u64) -> Result<Page<K>> {
        self.read_page_arc(page_id).map(|arc| {
            let guard = arc.read();
            (*guard).clone()
        })
    }

    /// Read page from cache or disk, returning Arc (1 atomic increment, no Page clone)
    fn read_page_arc(&self, page_id: u64) -> Result<Arc<RwLock<Page<K>>>> {
        if page_id == 0 || page_id > 1_000_000_000 {
            return Err(StorageError::InvalidData(format!(
                "Invalid page_id: {}",
                page_id
            )));
        }

        // Check cache with read lock first (LruCache::peek is &self, no recency update)
        {
            let cache = self.page_cache.read();

            if let Some(page_arc) = cache.peek(&page_id) {
                return Ok(Arc::clone(page_arc));
            }
        }

        // Cache miss — acquire write lock for insert
        {
            let mut cache = self.page_cache.write();

            // Double-check: another thread may have inserted while we waited for write lock
            if let Some(page_arc) = cache.get(&page_id) {
                return Ok(Arc::clone(page_arc));
            }
        }

        // Look up offset from page table
        let file_offset = {
            let offsets = self.page_offsets.read();
            let idx = page_id as usize;
            if idx >= offsets.len() || offsets[idx] == 0 {
                return Err(StorageError::Corruption(format!(
                    "Page {} not found in page table",
                    page_id
                )));
            }
            offsets[idx]
        };

        // Use positional read (pread) instead of seek+read to avoid holding
        // the write lock on the storage file. This allows concurrent B+Tree reads
        // to proceed in parallel without serializing on the file lock.
        use crate::platform_io::PositionalRead as _;
        let file = self.storage_file.read();

        // Read header to get content_len
        let mut header_buf = [0u8; HEADER_SIZE];
        file.read_exact_at(&mut header_buf, file_offset)?;
        let content_len = u16::from_le_bytes([header_buf[13], header_buf[14]]) as usize;

        if !(HEADER_SIZE..=PAGE_SIZE).contains(&content_len) {
            return Err(StorageError::Corruption(format!(
                "Invalid content_len {} for page {} at offset {}",
                content_len, page_id, file_offset
            )));
        }

        // Read full page content
        let mut buf = vec![0u8; content_len];
        file.read_exact_at(&mut buf, file_offset)?;

        let page = Page::deserialize(page_id, &buf, self.key_size)?;
        let page_arc = Arc::new(RwLock::new(page));

        let mut cache = self.page_cache.write();
        cache.put(page_id, Arc::clone(&page_arc));

        Ok(page_arc)
    }
}

/// SuperBlock for generic B+Tree
#[derive(serde::Serialize, serde::Deserialize)]
struct SuperBlock {
    magic: u32,
    version: u32,
    root_page_id: u64,
    next_page_id: u64,
    key_size: u32,
    /// Page offset table (v3+): page_id → file_offset
    page_offsets: Vec<u64>,
    /// Keys in the leaves of this exact image (v4 on). `ENTRY_COUNT_UNKNOWN`
    /// when the page table was last synced in place rather than written whole.
    entry_count: u64,
    /// Which pages of this image are overflow pages (v4 on): one bit per page
    /// id, bit `id % 8` of byte `id / 8`, `page_count / 8` rounded up.
    /// A v3 file says nothing about it, so its pages are told apart by
    /// reading every page header (`reconstruct_overflow_ids`); a file that
    /// says it itself is opened without reading a page.
    overflow_pages: Vec<u8>,
}

impl SuperBlock {
    /// Bytes of `overflow_pages` for an image of `page_count` pages.
    fn overflow_bitmap_len(page_count: usize) -> usize {
        page_count.div_ceil(8)
    }

    /// The `overflow_pages` field for an image of `page_count` pages in which
    /// exactly the pages in `overflow` carry overflow data.
    fn overflow_bitmap(page_count: usize, overflow: &HashSet<u64>) -> Result<Vec<u8>> {
        let mut bitmap = vec![0u8; Self::overflow_bitmap_len(page_count)];
        for &id in overflow {
            match usize::try_from(id) {
                Ok(idx) if idx < page_count => bitmap[idx / 8] |= 1 << (idx % 8),
                _ => {
                    return Err(StorageError::Corruption(format!(
                        "overflow page {id} is not among the {page_count} pages of the image"
                    )));
                }
            }
        }
        Ok(bitmap)
    }

    /// The overflow pages a file's `overflow_pages` names.
    fn overflow_set(bitmap: &[u8]) -> HashSet<u64> {
        bitmap
            .iter()
            .enumerate()
            .flat_map(|(byte, &bits)| {
                (0..8)
                    .filter(move |bit| bits & (1 << bit) != 0)
                    .map(move |bit| (byte * 8 + bit) as u64)
            })
            .collect()
    }
}

/// The head of a superblock as every version writes it; all a v3 file has.
#[derive(serde::Serialize, serde::Deserialize)]
struct SuperBlockV3 {
    magic: u32,
    version: u32,
    root_page_id: u64,
    next_page_id: u64,
    key_size: u32,
    page_offsets: Vec<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    /// Corruption robustness (found by disk-corruption fuzzing): a page with
    /// bit-flipped header fields must deserialize to Err — never panic via
    /// huge with_capacity or out-of-bounds slices.
    #[test]
    fn test_deserialize_corrupt_page_returns_err_not_panic() {
        // Build a valid two-page tree to get a real serialized page.
        let dir = TempDir::new().unwrap();
        let mut btree: GenericBTree<u64> = GenericBTree::new(dir.path().join("t.idx")).unwrap();
        for i in 0..200u64 {
            btree.insert(i, vec![1, 2, 3]).unwrap();
        }
        let key_size = u64::key_size();
        let (page_id, raw) = {
            let cache = btree.page_cache.read();
            let (&pid, page) = cache.iter().next().unwrap();
            let bytes = page.read().serialize(key_size).unwrap();
            (pid, bytes)
        };

        // Corrupt each single byte of the header region: must Err or succeed,
        // never panic.
        for byte in 0..HEADER_SIZE {
            for bit in [1u8, 0x80u8] {
                let mut buf = raw.clone();
                buf[byte] ^= bit;
                // Any outcome is acceptable EXCEPT a panic.
                let _ = Page::<u64>::deserialize(page_id, &buf, key_size);
            }
        }

        // Corrupt value-offset region on a leaf page.
        let mut buf = raw.clone();
        let mid = HEADER_SIZE + buf.len() / 3;
        buf[mid] ^= 0xFF;
        let _ = Page::<u64>::deserialize(page_id, &buf, key_size);

        // Truncations at every 8-byte boundary.
        for cut in (0..raw.len()).step_by(8) {
            let _ = Page::<u64>::deserialize(page_id, &raw[..cut], key_size);
        }
    }

    #[test]
    fn test_u32_key_trait() {
        let key = 12345u32;
        let bytes = key.serialize();
        assert_eq!(bytes.len(), 4);

        let decoded = u32::deserialize(&bytes).unwrap();
        assert_eq!(key, decoded);
    }

    /// Deterministic xorshift PRNG — no rand crate dependency.
    fn xorshift64(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    #[test]
    fn test_insert_batch_sorted_matches_per_key_insert() {
        // Random key sets (spanning many leaves, deep trees, and splits):
        // batch-sorted insert must produce the identical tree contents as
        // per-key insert.
        for &(n, seed) in &[(1usize, 1u64), (10, 2), (100, 3), (5_000, 4), (50_000, 5)] {
            let mut state = seed;
            let keys: Vec<u32> = (0..n as u32)
                .map(|_i| (xorshift64(&mut state) as u32) % (n as u32 * 7 + 1))
                .collect();

            let d1 = TempDir::new().unwrap();
            let d2 = TempDir::new().unwrap();
            let mut batch_tree = GenericBTree::<u32>::new(d1.path().join("b.gbtree")).unwrap();
            let mut ref_tree = GenericBTree::<u32>::new(d2.path().join("r.gbtree")).unwrap();

            let mut sorted = keys.clone();
            sorted.sort_unstable();
            sorted.dedup();
            let batch_entries: Vec<(u32, Vec<u8>)> = sorted.iter().map(|&k| (k, vec![])).collect();
            batch_tree.insert_batch_sorted(batch_entries).unwrap();

            for k in &sorted {
                ref_tree.insert(*k, vec![]).unwrap();
            }

            let got = batch_tree.range_keys(&0, &u32::MAX).unwrap();
            let want = ref_tree.range_keys(&0, &u32::MAX).unwrap();
            assert_eq!(got, want, "n={} batch tree must match per-key tree", n);
        }
    }

    #[test]
    fn test_insert_batch_sorted_increments_and_merges() {
        // Batch inserts interleaved with earlier tree contents: new sorted
        // batches must merge into an already-populated tree.
        let d = TempDir::new().unwrap();
        let mut tree = GenericBTree::<u32>::new(d.path().join("m.gbtree")).unwrap();

        let first: Vec<(u32, Vec<u8>)> = (0..1000).step_by(2).map(|k| (k, vec![])).collect();
        tree.insert_batch_sorted(first).unwrap();

        let second: Vec<(u32, Vec<u8>)> = (1..1000).step_by(2).map(|k| (k, vec![])).collect();
        tree.insert_batch_sorted(second).unwrap();

        let all = tree.range_keys(&0, &u32::MAX).unwrap();
        assert_eq!(all.len(), 1000);
        for (i, k) in all.iter().enumerate() {
            assert_eq!(*k, i as u32, "tree must be fully ordered");
        }
    }

    #[test]
    fn test_insert_batch_sorted_duplicate_last_wins() {
        let d = TempDir::new().unwrap();
        let mut tree = GenericBTree::<u32>::new(d.path().join("d.gbtree")).unwrap();

        let batch: Vec<(u32, Vec<u8>)> = vec![(5, vec![]), (5, b"final".to_vec()), (9, vec![])];
        tree.insert_batch_sorted(batch).unwrap();

        let got = tree.range(&0, &u32::MAX).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0], (5u32, b"final".to_vec()));
        assert_eq!(got[1].0, 9);
    }

    #[test]
    fn test_delete_batch_sorted_matches_per_key_delete() {
        // Random subsets of random key sets (many leaves, deep trees): batch
        // delete, interleaved with per-key deletes and fed keys the tree does
        // not hold and duplicates, must leave what per-key delete leaves —
        // in memory, in the file, and after a reopen. Then emptying the tree.
        for &(n, seed) in &[
            (1usize, 11u64),
            (10, 12),
            (100, 13),
            (5_000, 14),
            (20_000, 15),
        ] {
            let mut state = seed;
            let keys: Vec<u32> = (0..n as u64)
                .map(|_i| (xorshift64(&mut state) as u32) % (n as u32 * 7 + 1))
                .collect();
            let mut sorted = keys.clone();
            sorted.sort_unstable();
            sorted.dedup();
            let present: HashSet<u32> = sorted.iter().copied().collect();

            let mut gone: Vec<u32> = keys
                .iter()
                .copied()
                .filter(|_k| xorshift64(&mut state).is_multiple_of(3))
                .collect();
            gone.sort_unstable();
            gone.dedup();
            // Outside the key universe: the tree never held them.
            let mut absent: Vec<u32> = (0..7)
                .map(|_i| n as u32 * 7 + 1 + (xorshift64(&mut state) as u32) % 1000)
                .collect();
            absent.sort_unstable();
            let value = |k: u32| vec![k as u8, (k >> 8) as u8, (k >> 16) as u8];

            let d1 = TempDir::new().unwrap();
            let d2 = TempDir::new().unwrap();
            let p1 = d1.path().join("b.gbtree");
            let p2 = d2.path().join("r.gbtree");
            let mut batch_tree = GenericBTree::<u32>::new(p1.clone()).unwrap();
            let mut ref_tree = GenericBTree::<u32>::new(p2.clone()).unwrap();

            for &k in &sorted {
                batch_tree.insert(k, value(k)).unwrap();
                ref_tree.insert(k, value(k)).unwrap();
            }

            // A batch of nothing is nothing.
            assert!(batch_tree.delete_batch_sorted(&[]).unwrap().is_empty());

            // The first half of the doomed keys, each twice, with the absent
            // keys mixed in: what comes back is the value for the first copy,
            // None for the second and for a key the tree never held.
            let half = gone.len() / 2;
            let mut batch: Vec<u32> = gone[..half].iter().flat_map(|&k| [k, k]).collect();
            batch.extend_from_slice(&absent);
            batch.sort_unstable();
            let removed = batch_tree.delete_batch_sorted(&batch).unwrap();
            let expected: Vec<Option<Vec<u8>>> = batch
                .iter()
                .enumerate()
                .map(|(i, &k)| {
                    let first = i == 0 || batch[i - 1] != k;
                    (first && present.contains(&k)).then(|| value(k))
                })
                .collect();
            assert_eq!(removed, expected, "n={n}: values returned");
            for &k in &gone[..half] {
                assert_eq!(ref_tree.delete(&k).unwrap(), Some(value(k)));
            }
            for &k in &absent {
                assert_eq!(ref_tree.delete(&k).unwrap(), None);
            }

            // A per-key delete between two batches, on both.
            if let Some(&k) = gone.get(half) {
                assert_eq!(batch_tree.delete(&k).unwrap(), Some(value(k)));
                assert_eq!(ref_tree.delete(&k).unwrap(), Some(value(k)));
            }

            // The rest — and the first half again: gone is gone.
            let second = gone.get(half + 1..).unwrap_or(&[]);
            for &k in second {
                assert_eq!(ref_tree.delete(&k).unwrap(), Some(value(k)));
            }
            let mut batch: Vec<u32> = second.to_vec();
            batch.extend_from_slice(&gone[..half]);
            batch.sort_unstable();
            let second: HashSet<u32> = second.iter().copied().collect();
            let removed = batch_tree.delete_batch_sorted(&batch).unwrap();
            let expected: Vec<Option<Vec<u8>>> = batch
                .iter()
                .map(|k| second.contains(k).then(|| value(*k)))
                .collect();
            assert_eq!(
                removed, expected,
                "n={n}: values returned by the second batch"
            );
            drop(batch);

            let gone_set: HashSet<u32> = gone.iter().copied().collect();
            let same = |batch_tree: &GenericBTree<u32>,
                        ref_tree: &GenericBTree<u32>,
                        what: &str| {
                assert_eq!(
                    batch_tree.range(&0, &u32::MAX).unwrap(),
                    ref_tree.range(&0, &u32::MAX).unwrap(),
                    "n={n}: {what}: range"
                );
                assert_eq!(
                    *batch_tree.root_page_id.read(),
                    *ref_tree.root_page_id.read(),
                    "n={n}: {what}: root"
                );
                assert_eq!(
                    batch_tree.range(&0, &u32::MAX).unwrap().len(),
                    sorted.len() - gone.len(),
                    "n={n}: {what}: entry count"
                );
                for &k in keys.iter().chain(&absent).take(2000) {
                    let want = (present.contains(&k) && !gone_set.contains(&k)).then(|| value(k));
                    assert_eq!(batch_tree.get(&k).unwrap(), want, "n={n}: {what}: get {k}");
                    assert_eq!(ref_tree.get(&k).unwrap(), want);
                }
                assert!(
                    batch_tree.verify_integrity().problems.is_empty(),
                    "n={n}: {what}"
                );
                assert!(
                    ref_tree.verify_integrity().problems.is_empty(),
                    "n={n}: {what}: reference"
                );
            };
            same(&batch_tree, &ref_tree, "before flush");

            // The files carry the same tree.
            batch_tree.flush().unwrap();
            ref_tree.flush().unwrap();
            drop((batch_tree, ref_tree));
            let mut batch_tree = GenericBTree::<u32>::new(p1.clone()).unwrap();
            let mut ref_tree = GenericBTree::<u32>::new(p2).unwrap();
            same(&batch_tree, &ref_tree, "reopened");

            // One batch takes the rest: an empty tree answers nothing, and
            // goes on taking inserts.
            let rest: Vec<u32> = sorted
                .iter()
                .copied()
                .filter(|k| !gone_set.contains(k))
                .collect();
            let removed = batch_tree.delete_batch_sorted(&rest).unwrap();
            assert!(removed.iter().all(Option::is_some), "n={n}: the rest");
            assert!(batch_tree.range(&0, &u32::MAX).unwrap().is_empty());
            assert!(rest.iter().all(|k| batch_tree.get(k).unwrap().is_none()));
            assert!(batch_tree.verify_integrity().problems.is_empty());
            for &k in &rest {
                assert_eq!(ref_tree.delete(&k).unwrap(), Some(value(k)));
            }
            assert!(ref_tree.range(&0, &u32::MAX).unwrap().is_empty());

            batch_tree.insert(u32::MAX, vec![9]).unwrap();
            assert_eq!(batch_tree.get(&u32::MAX).unwrap(), Some(vec![9]));
            batch_tree.flush().unwrap();
            drop(batch_tree);
            let batch_tree = GenericBTree::<u32>::new(p1).unwrap();
            assert_eq!(batch_tree.get(&u32::MAX).unwrap(), Some(vec![9]));
            assert_eq!(batch_tree.range(&0, &u32::MAX).unwrap().len(), 1);
            assert!(batch_tree.verify_integrity().problems.is_empty());
        }
    }

    #[test]
    fn test_insert_batch_sorted_reopen_persisted() {
        // Pages written by the batch path must be readable after reopening
        // (validates the write_page/offset bookkeeping of the fast path).
        let d = TempDir::new().unwrap();
        let path = d.path().join("p.gbtree");
        {
            let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
            let batch: Vec<(u32, Vec<u8>)> = (0..20_000u32).map(|k| (k, vec![])).collect();
            tree.insert_batch_sorted(batch).unwrap();
            tree.flush().unwrap();
        }
        let tree = GenericBTree::<u32>::new(path).unwrap();
        let all = tree.range_keys(&0, &u32::MAX).unwrap();
        assert_eq!(all.len(), 20_000);
        assert_eq!(all[0], 0);
        assert_eq!(all[19_999], 19_999);
    }

    #[test]
    fn test_create_btree() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("test.gbtree");

        let _tree = GenericBTree::<u32>::new(path).unwrap();
    }

    #[test]
    fn test_insert_and_get() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("test.gbtree");

        let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();

        // Insert some key-value pairs
        let key1 = 100u32;
        let value1 = b"Hello World".to_vec();
        let result = tree.insert(key1, value1.clone());
        debug_log!("Insert result for key {}: {:?}", key1, result);

        let key2 = 200u32;
        let value2 = b"Rust BTree".to_vec();
        tree.insert(key2, value2.clone()).unwrap();

        // Flush to disk
        tree.flush().unwrap();
        debug_log!("Flushed to disk");

        // Retrieve values
        let result1 = tree.get(&key1);
        debug_log!("Get result for key {}: {:?}", key1, result1);
        assert_eq!(result1.unwrap(), Some(value1.clone()));

        let result2 = tree.get(&key2).unwrap();
        assert_eq!(result2, Some(value2.clone()));

        // Query non-existent key
        let result3 = tree.get(&300u32).unwrap();
        assert_eq!(result3, None);
    }

    #[test]
    fn test_update_existing_key() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("test.gbtree");

        let mut tree = GenericBTree::<u32>::new(path).unwrap();

        let key = 100u32;
        let value1 = b"First Value".to_vec();
        let value2 = b"Updated Value".to_vec();

        // Insert
        tree.insert(key, value1.clone()).unwrap();
        assert_eq!(tree.get(&key).unwrap(), Some(value1));

        // Update
        tree.insert(key, value2.clone()).unwrap();
        assert_eq!(tree.get(&key).unwrap(), Some(value2));
    }

    #[test]
    fn test_persistence() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("test.gbtree");

        // Create tree, insert data, flush
        {
            let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
            tree.insert(42u32, b"persisted data".to_vec()).unwrap();
            tree.flush().unwrap();
        }

        // Reopen tree and verify data persisted
        {
            let tree = GenericBTree::<u32>::new(path).unwrap();
            let result = tree.get(&42u32).unwrap();
            assert_eq!(result, Some(b"persisted data".to_vec()));
        }
    }

    /// 一个带大值的叶节每被写一次（更新、再插一个键、分裂）, `write_page` 就为其中每个
    /// 大值再写一条溢出链, 旧链的页号还留在页表里。flush 重写文件时只能带上还连着叶子的
    /// 那些溢出页 —— 此前旧链原样抄进新文件, 同样的数据多更新几遍文件就大几倍。
    #[test]
    fn flush_drops_overflow_pages_no_leaf_points_to() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("reuse.gbtree");
        let big = |seed: u8| vec![seed; 2500];

        let fresh = {
            let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
            for k in 0..200u32 {
                tree.insert(k, big(1)).unwrap();
            }
            tree.flush().unwrap();
            std::fs::metadata(&path).unwrap().len()
        };

        // 同样的键、同样大小的值再写 6 遍: 活数据与第一遍一字节不差
        {
            let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
            for round in 2u8..=7 {
                for k in 0..200u32 {
                    tree.insert(k, big(round)).unwrap();
                }
                tree.flush().unwrap();
            }
            let len = std::fs::metadata(&path).unwrap().len();
            assert!(
                len <= fresh + 64 * 1024,
                "same live data, file grew from {fresh} to {len} bytes"
            );
            for k in [0u32, 1, 57, 199] {
                assert_eq!(tree.get(&k).unwrap(), Some(big(7)));
            }
        }

        // 重开: 每个值都读得回来, 文件不再变大
        let tree = GenericBTree::<u32>::new(path.clone()).unwrap();
        for k in 0..200u32 {
            assert_eq!(tree.get(&k).unwrap(), Some(big(7)));
        }
        let mut tree = tree;
        tree.flush().unwrap();
        let len = std::fs::metadata(&path).unwrap().len();
        assert!(len <= fresh + 64 * 1024, "after reopen: {len} bytes");
    }

    #[test]
    fn test_large_values() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("test.gbtree");

        let mut tree = GenericBTree::<u32>::new(path).unwrap();

        // Insert large value (1KB)
        let large_value = vec![0x42u8; 1024];
        tree.insert(1u32, large_value.clone()).unwrap();

        // Retrieve and verify
        let result = tree.get(&1u32).unwrap();
        assert_eq!(result, Some(large_value));
    }

    fn sb_len_of(bytes: &[u8]) -> usize {
        4 + u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize
    }

    /// 建一棵 200 个键、刷过盘的树, 返回 (目录, 路径)
    fn flushed_tree(dir: &std::path::Path, name: &str) -> (PathBuf, GenericBTree<u32>) {
        let path = dir.join(name);
        {
            let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
            for i in 0..200u32 {
                tree.insert(i, vec![i as u8; 8]).unwrap();
            }
            tree.flush().unwrap();
        }
        let tree = GenericBTree::<u32>::new(path.clone()).unwrap();
        (path, tree)
    }

    /// 🔴 回归: 文件装不下页表里的页（`flush` 原来是原地重写, 写到一半被 kill 留下"旧页表 +
    /// 新文件"）时, 打开必须报 Corruption, 而不是给出一棵缺页的树 —— 下一次刷盘把读不出的
    /// 页当坏页跳过, 之后走它的查询一律报 "Page 1 not found in page table"; 全文索引则是
    /// `MATCH` 静默地少返回行。打开流程据此把索引删掉重建。
    #[test]
    fn a_file_shorter_than_its_page_table_does_not_open() {
        let dir = TempDir::new().unwrap();
        let (path, tree) = flushed_tree(dir.path(), "cut.idx");
        drop(tree);
        let bytes = std::fs::read(&path).unwrap();
        let sb_len = sb_len_of(&bytes);
        assert!(
            bytes.len() > sb_len,
            "the file has pages after its page table"
        );

        // 页全没了, 只留下页表
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(sb_len as u64).unwrap();
        drop(file);
        let err = GenericBTree::<u32>::new(path.clone())
            .err()
            .expect("a file shorter than its page table must not open");
        assert!(matches!(err, StorageError::Corruption(_)), "{err:?}");
        let msg = format!("{err:?}");
        assert!(msg.contains("past the end of the file"), "{msg}");

        // 最后一页写到一半: 页头还在, 页的内容缺 3 个字节
        let (path, tree) = flushed_tree(dir.path(), "cut2.idx");
        drop(tree);
        let len = std::fs::metadata(&path).unwrap().len();
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(len - 3).unwrap();
        drop(file);
        let err = GenericBTree::<u32>::new(path.clone())
            .err()
            .expect("a file whose last page is cut must not open");
        assert!(matches!(err, StorageError::Corruption(_)), "{err:?}");
        assert!(
            format!("{err:?}").contains("past the end of the file"),
            "{err:?}"
        );

        // 建到一半: 页表落盘了, 根页还没写
        let (fresh, tree) = flushed_tree(dir.path(), "fresh.idx");
        drop(tree);
        let bytes = std::fs::read(&fresh).unwrap();
        std::fs::write(&fresh, &bytes[..sb_len_of(&bytes)]).unwrap();
        let err = GenericBTree::<u32>::new(fresh)
            .err()
            .expect("a page table whose pages are gone must not open");
        assert!(matches!(err, StorageError::Corruption(_)), "{err:?}");
    }

    /// 🔴 `flush` / `bulk_load` 把新文件写完整再换掉旧文件: 任意时刻被 kill, 磁盘上是旧文件或
    /// 新文件。刷盘之后不留临时文件; 留下来的（上次刷到一半被 kill）下次打开时删掉。
    #[test]
    fn a_rewrite_leaves_no_temp_file_and_a_leftover_one_is_removed_on_open() {
        let dir = TempDir::new().unwrap();
        let (path, mut tree) = flushed_tree(dir.path(), "atomic.idx");
        for i in 200..300u32 {
            tree.insert(i, vec![i as u8; 8]).unwrap();
        }
        tree.flush().unwrap();
        assert!(!path.with_file_name("atomic.idx.tmp").exists());

        // 旧文件被换掉之后, 这棵树用的还是新文件: 接着写、接着读
        tree.insert(1000u32, vec![7; 8]).unwrap();
        tree.flush().unwrap();
        assert_eq!(tree.get(&1000).unwrap(), Some(vec![7u8; 8]));
        drop(tree);

        std::fs::write(path.with_file_name("atomic.idx.tmp"), b"half of a file").unwrap();
        let tree = GenericBTree::<u32>::new(path.clone()).unwrap();
        assert!(
            !path.with_file_name("atomic.idx.tmp").exists(),
            "the leftover temp file is removed on open"
        );
        assert_eq!(tree.get(&1000).unwrap(), Some(vec![7u8; 8]));
        assert_eq!(tree.get(&250).unwrap(), Some(vec![250u8; 8]));
    }

    /// `bulk_load` 之后页表只含新树的页: 旧树里页号更大的页不再占着页表
    #[test]
    fn bulk_load_replaces_the_whole_page_table() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("shrink.idx");
        {
            let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
            for i in 0..5000u32 {
                tree.insert(i, vec![]).unwrap();
            }
            tree.flush().unwrap();
            let big = std::fs::metadata(&path).unwrap().len();
            assert!(big > 50 * 1024, "{big}");

            tree.bulk_load((0..3u32).collect()).unwrap();
            assert_eq!(tree.get(&2).unwrap(), Some(vec![]));
            assert_eq!(tree.get(&3).unwrap(), None);
            assert_eq!(tree.get(&4999).unwrap(), None);
        }
        let tree = GenericBTree::<u32>::new(path.clone()).unwrap();
        assert_eq!(tree.get(&0).unwrap(), Some(vec![]));
        assert_eq!(tree.get(&2).unwrap(), Some(vec![]));
        assert_eq!(tree.get(&3).unwrap(), None);
        assert_eq!(tree.get(&4999).unwrap(), None);
        let small = std::fs::metadata(&path).unwrap().len();
        // 新文件: [页表(3 项)][…到 128 KiB][一页], 不再带着旧树的 5000 个键
        assert!(small < 128 * 1024 + 8192, "{small}");
    }

    /// 完好的文件照旧打得开: 正常关闭再打开的每一个索引都走这条路
    #[test]
    fn an_intact_file_opens_and_answers() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("intact.idx");
        {
            let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
            for i in 0..200u32 {
                tree.insert(i, vec![i as u8; 8]).unwrap();
            }
            tree.flush().unwrap();
        }
        let tree = GenericBTree::<u32>::new(path).unwrap();
        assert_eq!(tree.get(&7).unwrap(), Some(vec![7u8; 8]));
        assert_eq!(tree.get(&199).unwrap(), Some(vec![199u8; 8]));
        assert_eq!(tree.get(&500).unwrap(), None);
    }

    /// 文件头记着这一份里有多少个键, 只有整份写出（`flush` / `bulk_load`）才数; 追加过页、
    /// 原地同步过页表之后就没有人知道了。没改过的树 `flush` 一个字节都不写。
    #[test]
    fn the_file_counts_its_keys_and_a_clean_tree_is_not_rewritten() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("count.idx");
        let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
        assert!(!tree.is_dirty(), "a fresh file is a complete, empty image");
        assert_eq!(tree.stored_entry_count(), Some(0));

        for i in 0..300u32 {
            tree.insert(i, vec![i as u8; 8]).unwrap();
        }
        // Pages were appended beyond the old image; the image itself — and
        // the count it was written with — is still what the file describes.
        assert!(tree.is_dirty());
        assert_eq!(tree.stored_entry_count(), Some(0));
        tree.flush().unwrap();
        assert!(!tree.is_dirty());
        assert_eq!(tree.stored_entry_count(), Some(300));

        // A clean tree: the file is not touched at all.
        let old = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_modified(old).unwrap();
        drop(file);
        tree.flush().unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), old);
        assert_eq!(tree.stored_entry_count(), Some(300));

        // Reopened: the same facts, read from the file.
        drop(tree);
        let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
        assert!(!tree.is_dirty());
        assert_eq!(tree.stored_entry_count(), Some(300));
        assert_eq!(tree.get(&299).unwrap(), Some(vec![(299 % 256) as u8; 8]));

        tree.delete(&7).unwrap();
        tree.delete(&7).unwrap(); // already gone
        assert!(tree.is_dirty());
        tree.flush().unwrap();
        assert_eq!(tree.stored_entry_count(), Some(299));
        // Updating a key in place leaves the count alone.
        tree.insert(7, vec![1, 2, 3]).unwrap();
        tree.flush().unwrap();
        assert_eq!(tree.stored_entry_count(), Some(300));
        assert_eq!(tree.get(&7).unwrap(), Some(vec![1, 2, 3]));
    }

    /// v3 的文件（0.18.7 及以前写的）照常打得开, 只是没有人知道它有多少个键;
    /// 下一次整份写出之后它就是 v4 了。
    #[test]
    fn a_v3_file_opens_without_a_count_and_is_v4_after_its_next_full_write() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("v3.idx");
        {
            let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
            for i in 0..50u32 {
                tree.insert(i, vec![]).unwrap();
            }
            tree.flush().unwrap();
        }
        // Swap the head for a v3 one: the same fields without the trailing
        // count. It is shorter, so pad up to the old head's length — the
        // pages stay where the page table says they are.
        let bytes = std::fs::read(&path).unwrap();
        let sb_len = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
        let head: SuperBlockV3 = bincode::deserialize(&bytes[4..4 + sb_len(&bytes)]).unwrap();
        assert_eq!(head.version, BTREE_VERSION);
        let v3 = bincode::serialize(&SuperBlockV3 {
            version: BTREE_VERSION_V3,
            ..head
        })
        .unwrap();
        assert!(v3.len() < sb_len(&bytes), "v3 has no count to carry");
        let mut out = Vec::new();
        out.extend_from_slice(&(v3.len() as u32).to_le_bytes());
        out.extend_from_slice(&v3);
        out.resize(4 + sb_len(&bytes), 0);
        out.extend_from_slice(&bytes[4 + sb_len(&bytes)..]);
        std::fs::write(&path, &out).unwrap();

        let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
        assert!(!tree.is_dirty());
        assert_eq!(tree.stored_entry_count(), None);
        assert_eq!(tree.get(&49).unwrap(), Some(vec![]));

        tree.insert(1000, vec![]).unwrap();
        tree.flush().unwrap();
        assert_eq!(tree.stored_entry_count(), Some(51));
        let bytes = std::fs::read(&path).unwrap();
        let head: SuperBlockV3 = bincode::deserialize(&bytes[4..4 + sb_len(&bytes)]).unwrap();
        assert_eq!(head.version, BTREE_VERSION);
    }

    /// 溢出页记在文件头里。打开一个 v4 文件时一页都不读: 内存里的溢出页集合就是文件说的那个,
    /// 大值在重开、再刷盘、再重开之后都读得回来。v3 的文件没有这一项, 打开时逐页看页头认 ——
    /// 认出来的与 v4 记下来的一致。
    #[test]
    fn the_file_says_which_pages_are_overflow() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("overflow.idx");
        let big = |seed: u8| vec![seed; OVERFLOW_THRESHOLD * 3];
        let file_header = |path: &std::path::Path| -> SuperBlock {
            let bytes = std::fs::read(path).unwrap();
            let sb_len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
            bincode::deserialize(&bytes[4..4 + sb_len]).unwrap()
        };
        {
            let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
            for i in 0..40u32 {
                tree.insert(i, big(i as u8)).unwrap();
            }
            tree.flush().unwrap();
            let first_image = tree.overflow_page_ids.read().clone();
            assert!(
                !first_image.is_empty(),
                "large values live in overflow pages"
            );
            assert_eq!(
                SuperBlock::overflow_set(&file_header(&path).overflow_pages),
                first_image
            );
            // Pages written since are in the next image too — and the stale
            // versions of rewritten leaves are not.
            for i in 1000..1010u32 {
                tree.insert(i, big(i as u8)).unwrap();
            }
            tree.flush().unwrap();
        }
        let tree = GenericBTree::<u32>::new(path.clone()).unwrap();
        let said = SuperBlock::overflow_set(&file_header(&path).overflow_pages);
        assert!(!said.is_empty());
        assert_eq!(*tree.overflow_page_ids.read(), said);
        for i in (0..40u32).chain(1000..1010u32) {
            assert_eq!(tree.get(&i).unwrap(), Some(big(i as u8)), "key {i}");
        }
        assert!(tree.verify_integrity().problems.is_empty());

        // Same file, v3 head: nothing says which pages are overflow, so the
        // headers are read — with the same result.
        let bytes = std::fs::read(&path).unwrap();
        let sb_len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        let head: SuperBlockV3 = bincode::deserialize(&bytes[4..4 + sb_len]).unwrap();
        let v3 = bincode::serialize(&SuperBlockV3 {
            version: BTREE_VERSION_V3,
            ..head
        })
        .unwrap();
        assert!(
            v3.len() < sb_len,
            "v3 carries neither count nor overflow pages"
        );
        let mut out = Vec::new();
        out.extend_from_slice(&(v3.len() as u32).to_le_bytes());
        out.extend_from_slice(&v3);
        out.resize(4 + sb_len, 0);
        out.extend_from_slice(&bytes[4 + sb_len..]);
        std::fs::write(&path, &out).unwrap();

        let mut tree = GenericBTree::<u32>::new(path.clone()).unwrap();
        assert_eq!(*tree.overflow_page_ids.read(), said);
        for i in (0..40u32).chain(1000..1010u32) {
            assert_eq!(tree.get(&i).unwrap(), Some(big(i as u8)), "v3, key {i}");
        }
        // The next full write is v4 and says what the scan found.
        tree.insert(2000, big(9)).unwrap();
        tree.flush().unwrap();
        let header = file_header(&path);
        assert_eq!(header.version, BTREE_VERSION);
        let after = SuperBlock::overflow_set(&header.overflow_pages);
        assert_eq!(after, *tree.overflow_page_ids.read());
        let tree = GenericBTree::<u32>::new(path).unwrap();
        assert_eq!(*tree.overflow_page_ids.read(), after);
        assert_eq!(tree.get(&2000).unwrap(), Some(big(9)));
    }

    /// 🔴 Regression: bulk_load sized the page table against the fixed
    /// 128KB SUPERBLOCK_RESERVE, but the closing sync_superblock() writes
    /// [len][superblock] from offset 0 — past ~16K pages the offsets table
    /// alone exceeds the reserve and clobbered the FIRST pages of the freshly
    /// written file ("skipping corrupt page 1..11 during flush" on the next
    /// open; skipped pages were then dropped from the rewrite, losing index
    /// entries). A 512-byte key makes ~7 keys/page, so 115K entries ≈ 16.5K
    /// pages ≈ 132KB of table — just over the reserve.
    #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
    struct WideKey([u8; 512]);

    impl BTreeKey for WideKey {
        fn serialize(&self) -> Vec<u8> {
            self.0.to_vec()
        }
        fn deserialize(bytes: &[u8]) -> Result<Self> {
            let mut k = [0u8; 512];
            k.copy_from_slice(&bytes[..512]);
            Ok(WideKey(k))
        }
        fn key_size() -> usize {
            512
        }
    }

    #[test]
    fn bulk_load_offsets_table_fits_its_reserve() {
        use tempfile::TempDir;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("wide.idx");

        let n = 115_000u64;
        let entries: Vec<WideKey> = (0..n)
            .map(|i| {
                let mut k = [0u8; 512];
                k[..8].copy_from_slice(&i.to_be_bytes());
                WideKey(k)
            })
            .collect();

        {
            let mut btree: GenericBTree<WideKey> =
                GenericBTree::with_config(path.clone(), GenericBTreeConfig::default()).unwrap();
            btree.bulk_load(entries).unwrap();
        }

        // Reopen and walk the whole tree: before the fix the superblock had
        // overwritten the first pages and verify_integrity reported them as
        // corrupt.
        let btree: GenericBTree<WideKey> =
            GenericBTree::with_config(path, GenericBTreeConfig::default()).unwrap();
        let integrity = btree.verify_integrity();
        assert!(
            integrity.problems.is_empty(),
            "integrity problems: {:?}",
            integrity.problems
        );
        let first = {
            let mut k = [0u8; 512];
            k[..8].copy_from_slice(&0u64.to_be_bytes());
            WideKey(k)
        };
        let last = {
            let mut k = [0u8; 512];
            k[..8].copy_from_slice(&(n - 1).to_be_bytes());
            WideKey(k)
        };
        let all = btree.range_keys(&first, &last).unwrap();
        assert_eq!(all.len() as u64, n, "every key must survive the load");
    }
}
