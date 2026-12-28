//! Columnar SSTable — column-oriented persistent storage.
//!
//! ## Motivation
//!
//! Row-based SSTables store all columns of a row together:
//! ```text
//! [row0: id|customer|amount|region] [row1: id|customer|amount|region] ...
//! ```
//!
//! Columnar SSTables store each column independently:
//! ```text
//! [id: i64×N] [customer: str_dict] [amount: f64×N] [region: str_dict] [RowMap]
//! ```
//!
//! ## Benefits
//!
//! - **Projection**: SELECT id, amount reads 2/4 columns → 2× less I/O
//! - **SIMD**: Fixed columns are contiguous typed arrays → vectorizable
//! - **Compression**: Same-type data compresses 3-5× better
//! - **Memory**: No per-row Vec<Value> allocation during scan
//!
//! ## File Format
//!
//! ```text
//! [Header: 144 bytes]
//!    magic: u32 = 0x434D5442
//!    version: u32 = 2
//!    num_rows: u32
//!    num_columns: u16
//!    column_tags: [u8; 128]  (type tag per column, at most 128 columns)
//!    byte 142: 1 = the file carries a checksum trailer (0.18.8 on; was reserved)
//!    byte 143: reserved
//!
//! [Column Index: (offset: u64, size: u64) × num_columns]
//!
//! [Column 0 Segment]
//! [Column 1 Segment]
//! ...
//!
//! [Row Map Segment]
//!    keys: u64 × num_rows
//!    timestamps: u64 × num_rows
//!    deleted: u8 × ceil(num_rows/8)
//!
//! [Checksum Trailer: u64 × ceil(end of row map / 4096)]     (0.18.8 on)
//!    one xxh3-64 per 4 KiB block of everything before it, seeded with the
//!    block's number — see [`CHECKSUM_BLOCK`]
//!
//! [Footer: 20 bytes]
//!    column_index_offset: u64
//!    row_map_offset: u64
//!    magic: u32 = 0x434D5442
//! ```
//!
//! Every segment starts with a flag byte that says how its payload is stored
//! (`0` plain, `1` Snappy, `2` one zstd frame, `3` paged zstd, `4..=6` encodings
//! no writer emits); the layouts below are those of the payload.
//!
//! ## Column Segment Format
//!
//! **Fixed-width (Integer, Float, Bool, Timestamp):**
//! ```text
//! [null_bitmap: u8 × ceil(num_rows/8)]
//! [data: T × num_rows]  (T = i64, f64, u8, i64)
//! ```
//!
//! **Variable-width (Text):**
//! ```text
//! [null_bitmap: u8 × ceil(num_rows/8)]
//! [offsets: u32 × (num_rows + 1)]  (cumulative byte offsets into string_data)
//! [string_data: bytes]
//! ```
//!
//! **Vector/Spatial (variable but fixed-stride):**
//! ```text
//! [null_bitmap: u8 × ceil(num_rows/8)]
//! [dim: u16] [stride: u16]
//! [data: f32 × num_rows × stride]
//! ```

use crate::types::{ColumnType, RowId, Value};
use crate::{Result, StorageError};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;

#[allow(unused_imports)]
use memmap2::{Mmap, MmapOptions};

/// 🔑 Positional read that needs NO lock: pread keeps the offset in the
/// syscall, so a shared &File serves any number of concurrent readers
/// (each with its own buffer). Loops until the buffer is full (read_at may
/// return short reads).
fn read_exact_at(f: &File, buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    let mut done = 0usize;
    while done < buf.len() {
        #[cfg(unix)]
        let n = {
            use std::os::unix::fs::FileExt;
            f.read_at(&mut buf[done..], offset)?
        };
        #[cfg(windows)]
        let n = {
            use std::os::windows::fs::FileExt;
            f.seek_read(&mut buf[done..], offset)?
        };
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "read_exact_at hit EOF",
            ));
        }
        done += n;
        offset += n as u64;
    }
    Ok(())
}

// ── Fast byte-set hashing (IN-list / IN-subquery row matching) ────────────
//
// Every row of a column is hashed against the IN set during
// in_set_match_indices; SipHash dominated that scan's profile (~15% of the
// IN-subquery query). FxHash (same algorithm family rustc uses internally)
// is ~4-8× faster on short keys. Hash-flood resistance is irrelevant here —
// sets come from the query, not attackers, and HashSet's Eq fallback keeps
// lookups correct under collisions.

const FX_SEED: u64 = 0x51_7c_c1_b7_27_22_0a_95;

#[derive(Default)]
pub struct FxHasher {
    hash: u64,
}

impl FxHasher {
    #[inline]
    fn add(&mut self, w: u64) {
        self.hash = (self.hash.rotate_left(5) ^ w).wrapping_mul(FX_SEED);
    }
}

impl std::hash::Hasher for FxHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut chunks = bytes.chunks_exact(8);
        for c in &mut chunks {
            self.add(u64::from_le_bytes(c.try_into().unwrap()));
        }
        let rem = chunks.remainder();
        let mut tail = [0u8; 8];
        tail[..rem.len()].copy_from_slice(rem);
        self.add(u64::from_le_bytes(tail));
        // Mix length so prefixes don't collide across chunk alignments.
        self.add(bytes.len() as u64);
    }
    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }
}

/// HashSet of byte-slice targets with the fast FxHasher — the set type used
/// by scan_row_indices_in_set / in_set_match_indices.
pub type ByteSet<'a> = std::collections::HashSet<&'a [u8], std::hash::BuildHasherDefault<FxHasher>>;

// ── Constants ─────────────────────────────────────────────────────

const COLUMNAR_MAGIC: u32 = 0x434D5442; // "BTMC"
const COLUMNAR_VERSION: u32 = 2; // v2: MAX_COLUMNS 16 → 128, header grew to 144 bytes
const HEADER_SIZE: usize = 144; // 14 (fixed prefix) + 128 (column_tags) + 2 (reserved)
const FOOTER_SIZE: usize = 20;
/// 🔴 0.18.8: a segment file carries one checksum per [`CHECKSUM_BLOCK`] bytes
/// of everything before the trailer — xxh3-64, seeded with the block's index,
/// so a block cannot stand in for another — stored as `[u64 × blocks]`
/// between the row map and the footer. 8 bytes per 4 KiB: 0.2% of the file.
/// Byte [`HEADER_CHECKSUMMED`] of the header says the file has one. Files
/// written before 0.18.8 have none: they are read as they were then, and
/// `doctor()` names them — nothing checks that they are what was written.
pub const CHECKSUM_BLOCK: usize = 4096;
/// The payload bytes one page of a paged zstd column (flag 3) holds: every
/// page but the last decompresses to exactly this many.
const PAGED_PAGE_TARGET: usize = 8 * 1024;
/// Where the header says "this file has a checksum trailer" (was: reserved).
const HEADER_CHECKSUMMED: usize = 142;
/// Maximum number of columns supported by the columnar SSTable format.
/// The on-disk header reserves a fixed-width slot per column, so this is a
/// hard format limit. CREATE TABLE rejects tables exceeding it.
pub const MAX_COLUMNS: usize = 128;

/// Column type tags for the columnar format (compact u8 representation).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ColumnTypeTag {
    Integer = 0,
    Float = 1,
    Bool = 2,
    Timestamp = 3,
    Text = 4,
    Vector = 5,
    Spatial = 6,
    /// Raw bytes — rides the TEXT on-disk layout (null bitmap + u32 offsets
    /// + byte payload; UTF-8 agnostic). Distinct tag so decode paths wrap
    /// values as Value::Blob instead of lossy Value::Text.
    Blob = 7,
    /// DATE — rides the FIXED 8-byte layout as i64 days (decode wraps
    /// Value::Date; distinct tag so scans round-trip the calendar type).
    Date = 8,
}

impl ColumnTypeTag {
    /// The tag a segment header carries for a column of this type, and back
    /// (`None` for a byte no writer emits).
    pub(crate) fn from_byte(b: u8) -> Option<Self> {
        Some(match b {
            0 => Self::Integer,
            1 => Self::Float,
            2 => Self::Bool,
            3 => Self::Timestamp,
            4 => Self::Text,
            5 => Self::Vector,
            6 => Self::Spatial,
            7 => Self::Blob,
            8 => Self::Date,
            _ => return None,
        })
    }

    fn from_column_type(ct: &ColumnType) -> Self {
        match ct {
            ColumnType::Integer => Self::Integer,
            ColumnType::Float => Self::Float,
            ColumnType::Boolean => Self::Bool,
            ColumnType::Timestamp => Self::Timestamp,
            ColumnType::Text => Self::Text,
            ColumnType::Tensor(_) => Self::Vector,
            ColumnType::Spatial => Self::Spatial,
            ColumnType::Blob => Self::Blob,
            ColumnType::Date => Self::Date,
        }
    }

    pub(crate) fn to_column_type(self) -> ColumnType {
        match self {
            Self::Integer => ColumnType::Integer,
            Self::Float => ColumnType::Float,
            Self::Bool => ColumnType::Boolean,
            Self::Timestamp => ColumnType::Timestamp,
            Self::Text => ColumnType::Text,
            Self::Vector => ColumnType::Tensor(0), // dim reconstructed from segment header
            Self::Spatial => ColumnType::Spatial,
            Self::Blob => ColumnType::Blob,
            Self::Date => ColumnType::Date,
        }
    }

    pub(crate) fn is_fixed(&self) -> bool {
        matches!(
            self,
            Self::Integer | Self::Float | Self::Bool | Self::Timestamp | Self::Date
        )
    }

    fn fixed_size(&self) -> usize {
        match self {
            Self::Integer | Self::Float | Self::Timestamp | Self::Date => 8,
            Self::Bool => 1,
            _ => 0,
        }
    }
}

// ── Header ─────────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub(crate) struct ColumnarHeader {
    num_rows: u32,
    num_columns: u16,
    column_tags: [u8; MAX_COLUMNS],
    /// The file carries a checksum trailer (see [`CHECKSUM_BLOCK`]).
    checksummed: bool,
}

impl ColumnarHeader {
    fn serialize(&self) -> [u8; HEADER_SIZE] {
        let mut buf = [0u8; HEADER_SIZE];
        buf[0..4].copy_from_slice(&COLUMNAR_MAGIC.to_le_bytes());
        buf[4..8].copy_from_slice(&COLUMNAR_VERSION.to_le_bytes());
        buf[8..12].copy_from_slice(&self.num_rows.to_le_bytes());
        buf[12..14].copy_from_slice(&self.num_columns.to_le_bytes());
        buf[14..14 + MAX_COLUMNS].copy_from_slice(&self.column_tags);
        buf[HEADER_CHECKSUMMED] = self.checksummed as u8;
        // byte 143: reserved
        buf
    }

    fn deserialize(data: &[u8]) -> Result<Self> {
        if data.len() < HEADER_SIZE {
            return Err(StorageError::InvalidData(
                "Columnar header too short".into(),
            ));
        }
        let magic = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
        if magic != COLUMNAR_MAGIC {
            return Err(StorageError::InvalidData(format!(
                "Bad columnar magic: 0x{:08X}",
                magic
            )));
        }
        let version = u32::from_le_bytes([data[4], data[5], data[6], data[7]]);
        if version != COLUMNAR_VERSION {
            return Err(StorageError::InvalidData(format!(
                "Unsupported columnar version: {}",
                version
            )));
        }
        let num_rows = u32::from_le_bytes([data[8], data[9], data[10], data[11]]);
        let num_columns = u16::from_le_bytes([data[12], data[13]]);
        let mut column_tags = [0u8; MAX_COLUMNS];
        column_tags.copy_from_slice(&data[14..14 + MAX_COLUMNS]);
        let checksummed = match data[HEADER_CHECKSUMMED] {
            0 => false,
            1 => true,
            other => {
                return Err(StorageError::InvalidData(format!(
                    "the segment header's byte {HEADER_CHECKSUMMED} holds {other}; no writer puts \
                     that there"
                )))
            }
        };
        Ok(Self {
            num_rows,
            num_columns,
            column_tags,
            checksummed,
        })
    }
}

// ── Column Index Entry ─────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct ColumnIndexEntry {
    pub offset: u64,
    pub size: u64,
}

const COLUMN_INDEX_ENTRY_SIZE: usize = 16; // (offset: u64, size: u64)

// ── Row Map ────────────────────────────────────────────────────────

/// Row Map: MVCC metadata for each row in columnar order.
///
/// Stored as three contiguous arrays:
/// - keys: u64 × num_rows (composite keys, preserves row order)
/// - timestamps: u64 × num_rows (MVCC version)
/// - deleted: bitset (u8 × ceil(num_rows/8))
///
/// For query paths, only `keys` and `deleted` are needed. `timestamps` is
/// only read during merge/compaction (4 call sites). To minimize RSS:
/// - `deleted` is always loaded into heap (small: ~250KB for 2M rows)
/// - `keys` uses the backing SegData (mmap or owned)
/// - `timestamps` uses the same backing SegData (never separately allocated)
/// Sparse fence index with a HARD memory ceiling.
///
/// Keeps at most MAX_FENCE_KEYS keys in memory. The fence interval is
/// computed per-segment as max(2048, num_rows / MAX_FENCE_KEYS), ensuring
/// fence_keys.len() ≤ MAX_FENCE_KEYS regardless of data size.
///
/// Memory: MAX_FENCE_KEYS × 8 bytes = 8192 bytes (8 KB). FIXED FOREVER.
/// For 2M rows: interval=2048, 977 fence keys.
/// For 100M rows: interval=100_000, 1000 fence keys.
/// For 10B rows: interval=10_000_000, 1000 fence keys.
///
/// The block read after fence lookup reads `interval × 8` bytes from disk
/// (at most 80KB for 10B rows), which the OS caches in page cache.
const MAX_FENCE_KEYS: usize = 1024; // 8KB hard ceiling for fence keys

#[derive(Clone, Debug)]
pub struct RowMap {
    pub num_rows: usize,
    /// Sparse fence keys: at most MAX_FENCE_KEYS entries (8KB HARD CEILING).
    /// The fence_interval adapts to data size so this Vec never exceeds 1024.
    fence_keys: Vec<u64>,
    /// Rows per fence entry = max(2048, num_rows / MAX_FENCE_KEYS).
    /// Affects the block read size after fence lookup.
    fence_interval: usize,
    /// File offset where the full keys array starts (for on-demand block reads).
    keys_file_offset: u64,
    /// Full keys data — only populated lazily for scan paths (index build, merge).
    /// Unset for the common case (point queries use fence_keys + block read).
    ///
    /// 🔴 0.18.7: `OnceLock`, 发布与读取都是原子的。此前是 `Option`, 由
    /// [`ColumnarSSTable::load_full_keys`] 经 `unsafe` 指针做"检查后写入": 几个线程
    /// 同时做一张表的第一批扫描时（各自都还没加载过）, 一个线程的写入与另一个
    /// 线程的检查之间没有任何同步 —— ThreadSanitizer 报 data race, 两个都看到空的
    /// 线程会各写一次, 后写的那个把先写的缓冲释放掉。
    keys_data: std::sync::OnceLock<SegData>,
    /// File offset where timestamps start (for lazy-load via ColumnarSSTable).
    timestamps_file_offset: u64,
    /// Lazy-loaded timestamps. Unset until `load_all_timestamps()` (同 `keys_data`).
    timestamps_data: std::sync::OnceLock<Box<[u8]>>,
    #[allow(dead_code)]
    deleted_offset: usize,
    #[allow(dead_code)]
    deleted_len: usize,
    /// Eagerly-loaded deleted bitmap (heap). None when no deletions (common case).
    deleted_bitmap: Option<Box<[u8]>>,
}

impl RowMap {
    fn compute_sizes(num_rows: usize) -> (usize, usize, usize, usize) {
        let keys_size = num_rows * 8;
        let timestamps_size = num_rows * 8;
        let deleted_len = num_rows.div_ceil(8);
        (
            keys_size + timestamps_size + deleted_len,
            keys_size,
            timestamps_size,
            deleted_len,
        )
    }

    /// Compute the fence interval for a given row count. Ensures at most
    /// MAX_FENCE_KEYS fence entries, giving a hard 8KB memory ceiling.
    fn compute_fence_interval(num_rows: usize) -> usize {
        if num_rows <= MAX_FENCE_KEYS * 2048 {
            2048 // Small tables: 1 key per 2048 rows
        } else {
            // Large tables: spread across MAX_FENCE_KEYS entries
            (num_rows / MAX_FENCE_KEYS).max(2048)
        }
    }

    /// Build fence keys from a full keys slice.
    fn build_fence_keys(keys_data: &[u8], num_rows: usize, interval: usize) -> Vec<u64> {
        let mut fence = Vec::with_capacity(num_rows / interval + 1);
        for i in (0..num_rows).step_by(interval) {
            let off = i * 8;
            if off + 8 <= keys_data.len() {
                fence.push(u64::from_le_bytes([
                    keys_data[off],
                    keys_data[off + 1],
                    keys_data[off + 2],
                    keys_data[off + 3],
                    keys_data[off + 4],
                    keys_data[off + 5],
                    keys_data[off + 6],
                    keys_data[off + 7],
                ]));
            }
        }
        fence
    }

    #[allow(dead_code)]
    pub(crate) fn from_bytes(data: Vec<u8>, num_rows: usize) -> Self {
        let (_, keys_size, timestamps_size, deleted_len) = Self::compute_sizes(num_rows);
        let deleted_offset = keys_size + timestamps_size;
        let deleted_bitmap = Self::extract_deleted_bitmap(&data, deleted_offset, deleted_len);
        let interval = Self::compute_fence_interval(num_rows);
        let fence_keys = Self::build_fence_keys(&data, num_rows, interval);
        Self {
            num_rows,
            fence_keys,
            fence_interval: interval,
            keys_file_offset: 0,
            keys_data: std::sync::OnceLock::from(SegData::Owned(data)),
            timestamps_file_offset: keys_size as u64,
            timestamps_data: std::sync::OnceLock::new(),
            deleted_offset,
            deleted_len,
            deleted_bitmap,
        }
    }

    /// Extract the deleted bitmap from raw row_map data. Returns None when the
    /// bitmap is all zeros (no deletions), which makes has_any_deleted() O(1).
    fn extract_deleted_bitmap(data: &[u8], offset: usize, len: usize) -> Option<Box<[u8]>> {
        if offset + len > data.len() {
            return None;
        }
        let slice = &data[offset..offset + len];
        // Check if any byte is non-zero. If all zeros, no deletions — return None.
        let has_any = slice.iter().any(|&b| b != 0);
        if !has_any {
            return None;
        }
        Some(slice.to_vec().into_boxed_slice())
    }

    /// Get a key at the given row index. Requires keys_data to be loaded
    /// (via load_full_keys). For point queries, use ColumnarSSTable::find_row_by_key
    /// which uses the sparse fence index instead.
    #[inline]
    pub fn key(&self, row_idx: usize) -> u64 {
        if let Some(data) = self.keys_data.get() {
            let s = data.slice(row_idx * 8, 8);
            u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]])
        } else {
            // Fallback: try fence_keys (only accurate at fence boundaries).
            // This should not happen in practice — callers should call
            // load_full_keys() before scanning.
            let fence_idx = row_idx / self.fence_interval;
            self.fence_keys.get(fence_idx).copied().unwrap_or(0)
        }
    }

    /// Check if full keys data has been loaded (for scan paths).
    pub fn has_full_keys_loaded(&self) -> bool {
        self.keys_data.get().is_some()
    }

    /// Key by index when the full keys array is resident (None otherwise —
    /// unlike `key()`, never falls back to the inaccurate fence estimate).
    pub fn key_opt(&self, row_idx: usize) -> Option<u64> {
        let data = self.keys_data.get()?;
        let s = data.slice(row_idx * 8, 8);
        Some(u64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    /// Get the file offset where the full keys array starts.
    pub fn keys_file_offset(&self) -> u64 {
        self.keys_file_offset
    }

    /// Get the sparse fence keys for binary search.
    pub fn fence_keys(&self) -> &[u64] {
        &self.fence_keys
    }

    /// Get the fence interval (rows per fence entry).
    pub fn fence_interval(&self) -> usize {
        self.fence_interval
    }

    /// Read a timestamp at the given row index. Timestamps are NOT stored in
    /// the RowMap. Use timestamp_loaded() after load_all_timestamps().
    #[inline]
    pub fn timestamp(&self, _row_idx: usize) -> u64 {
        0
    }

    /// Check if timestamps have been lazy-loaded.
    pub fn has_timestamps_loaded(&self) -> bool {
        self.timestamps_data.get().is_some()
    }

    /// Get a timestamp from the lazy-loaded buffer.
    #[inline]
    pub fn timestamp_loaded(&self, row_idx: usize) -> u64 {
        let ts = self.timestamps_data.get().expect("timestamps not loaded");
        let off = row_idx * 8;
        u64::from_le_bytes([
            ts[off],
            ts[off + 1],
            ts[off + 2],
            ts[off + 3],
            ts[off + 4],
            ts[off + 5],
            ts[off + 6],
            ts[off + 7],
        ])
    }

    /// Binary search using sparse fence index. Returns a row index RANGE
    /// [start, end) where the target key MAY exist. The caller reads a block
    /// of keys from disk to do the final lookup within this range.
    /// Returns None if the key is definitely not present.
    pub fn find_fence_range(&self, target: u64) -> Option<(usize, usize)> {
        if self.fence_keys.is_empty() {
            return if self.num_rows > 0 {
                Some((0, self.num_rows))
            } else {
                None
            };
        }
        // Binary search in fence_keys to find the block.
        let mut lo = 0usize;
        let mut hi = self.fence_keys.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if self.fence_keys[mid] <= target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        // lo is the first fence key > target. The target (if present) is in
        // the block BEFORE lo: [block_start, block_end).
        let block_start = if lo > 0 {
            (lo - 1) * self.fence_interval
        } else {
            0
        };
        let block_end = (block_start + self.fence_interval).min(self.num_rows);
        // Quick check: if block_start fence key > target, not present.
        if lo > 0 && self.fence_keys[lo - 1] > target {
            return None;
        }
        Some((block_start, block_end))
    }

    /// Binary search for a key. Requires full keys to be loaded (scan path).
    /// For point queries, use ColumnarSSTable::find_row_by_key instead.
    pub fn find_key(&self, target: u64) -> Option<usize> {
        if let Some(data) = self.keys_data.get() {
            let mut lo = 0usize;
            let mut hi = self.num_rows;
            while lo < hi {
                let mid = (lo + hi) / 2;
                let off = mid * 8;
                let s = data.slice(off, 8);
                let k = u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
                if k < target {
                    lo = mid + 1;
                } else if k > target {
                    hi = mid;
                } else {
                    return Some(mid);
                }
            }
        }
        None
    }

    #[inline]
    pub fn is_deleted(&self, row_idx: usize) -> bool {
        if let Some(ref bmp) = self.deleted_bitmap {
            (bmp[row_idx / 8] >> (row_idx % 8)) & 1 != 0
        } else {
            false
        }
    }

    /// The row indexes marked deleted, ascending. Walks the bitmap's bytes,
    /// not the rows — cheap when few are.
    pub(crate) fn deleted_indexes(&self) -> impl Iterator<Item = usize> + '_ {
        let n = self.num_rows;
        let bytes: &[u8] = self.deleted_bitmap.as_deref().unwrap_or(&[]);
        bytes.iter().enumerate().flat_map(move |(b, &byte)| {
            let base = b * 8;
            (0..8).filter_map(move |bit| {
                let i = base + bit;
                (byte >> bit & 1 == 1 && i < n).then_some(i)
            })
        })
    }

    /// Check if ANY row is marked deleted. O(1) when deleted_bitmap is None
    /// (the common case — no deletions). Previously this was O(N/8) scanning
    /// the bitmap bytes on every scan.
    pub fn has_any_deleted(&self) -> bool {
        self.deleted_bitmap.is_some()
    }
}

// ── Column Segment Views ───────────────────────────────────────────

/// Bounds-checked u32 read for corrupt-offset tolerance: returns 0 when
/// the 4 bytes fall outside the buffer (disk corruption), never panics.
fn read_u32_safe(buf: &[u8], at: usize) -> u32 {
    match buf.get(at..at + 4) {
        Some(b) => u32::from_le_bytes([b[0], b[1], b[2], b[3]]),
        None => 0,
    }
}

/// Data source for a column segment: owned bytes (legacy) or mmap reference (zero-copy).
#[derive(Clone, Debug)]
enum SegData {
    #[allow(dead_code)]
    Owned(Vec<u8>),
    #[allow(dead_code)]
    Mmap { mmap: Arc<Mmap>, offset: usize },
}

impl SegData {
    /// 🚨 Corruption-safe element access (disk-corruption fuzzing): offsets
    /// come off disk; a flipped bit used to panic here (index 2^30 into a
    /// 1.9KB buffer). Out-of-range reads degrade to 0 / empty — never panic.
    #[inline]
    fn get(&self, idx: usize) -> u8 {
        match self {
            SegData::Owned(v) => v.get(idx).copied().unwrap_or(0),
            SegData::Mmap { mmap, offset } => mmap.get(*offset + idx).copied().unwrap_or(0),
        }
    }
    fn slice(&self, start: usize, len: usize) -> &[u8] {
        match self {
            SegData::Owned(v) => v.get(start..start + len).unwrap_or(&[]),
            SegData::Mmap { mmap, offset } => mmap
                .get(*offset + start..*offset + start + len)
                .unwrap_or(&[]),
        }
    }
    fn len(&self) -> usize {
        match self {
            SegData::Owned(v) => v.len(),
            SegData::Mmap { mmap, offset } => mmap.len().saturating_sub(*offset),
        }
    }
    /// Return the entire backing buffer as &[u8]. Used by batch scans that walk
    /// the raw bytes (e.g. prefix_match_indices) to avoid per-element slice() calls.
    fn as_bytes(&self) -> &[u8] {
        match self {
            SegData::Owned(v) => v.as_slice(),
            SegData::Mmap { mmap, offset } => &mmap[*offset..],
        }
    }
    /// Heap bytes held by this buffer (mmap-backed views hold none).
    fn heap_bytes(&self) -> usize {
        match self {
            SegData::Owned(v) => v.len(),
            SegData::Mmap { .. } => 0,
        }
    }
}

/// Typed view into a fixed-width column segment. Zero-copy from mmap when available.
#[derive(Clone)]
pub struct FixedSegment {
    pub num_rows: usize,
    null_bitmap: SegData,
    data: SegData,
    #[allow(dead_code)]
    elem_size: usize,
    #[allow(dead_code)]
    tag: ColumnTypeTag,
    /// 0.18.8: rows whose bytes are not what was written (a block whose
    /// checksum does not match), and so read as NULL. `None` when every row's
    /// are. Kept apart from the null bitmap: a caller that copies values
    /// onward must refuse these rows, not write NULL over them — see
    /// [`Self::is_unreadable`].
    unreadable: Option<Box<[u8]>>,
}

impl FixedSegment {
    /// Heap bytes held by the decoded buffers (for cache budget accounting).
    pub(crate) fn heap_bytes(&self) -> usize {
        self.null_bitmap.heap_bytes()
            + self.data.heap_bytes()
            + self.unreadable.as_ref().map_or(0, |b| b.len())
            + std::mem::size_of::<Self>()
    }

    /// 0.18.8: this row's bytes are not what was written, so its value cannot
    /// be read (`is_null` is true for it). A caller that copies values onward
    /// refuses such a row instead of writing NULL.
    #[inline]
    pub fn is_unreadable(&self, row_idx: usize) -> bool {
        self.unreadable
            .as_ref()
            .is_some_and(|b| (b[row_idx / 8] >> (row_idx % 8)) & 1 != 0)
    }

    /// 0.18.8: how many rows of the column cannot be read (see
    /// [`Self::is_unreadable`]).
    pub fn unreadable_rows(&self) -> usize {
        self.unreadable
            .as_ref()
            .map_or(0, |b| b.iter().map(|byte| byte.count_ones() as usize).sum())
    }

    /// Mark `rows` (one bit per row) unreadable; their null bits are set
    /// already, this is what tells "cannot be read" from NULL.
    fn with_unreadable(mut self, rows: Box<[u8]>) -> Self {
        self.unreadable = Some(rows);
        self
    }

    #[allow(dead_code)]
    pub(crate) fn from_bytes(data: &[u8], num_rows: usize, tag: ColumnTypeTag) -> Result<Self> {
        let null_bytes = num_rows.div_ceil(8);
        let elem_size = tag.fixed_size();
        let data_size = num_rows * elem_size;
        let expected = null_bytes + data_size;
        if data.len() < expected {
            return Err(StorageError::InvalidData(format!(
                "Fixed segment too short: {} < {}",
                data.len(),
                expected
            )));
        }
        Ok(Self {
            num_rows,
            null_bitmap: SegData::Owned(data[..null_bytes].to_vec()),
            data: SegData::Owned(data[null_bytes..null_bytes + data_size].to_vec()),
            elem_size,
            tag,
            unreadable: None,
        })
    }

    /// Zero-copy constructor from an owned Vec. Avoids the 2× `.to_vec()`
    /// copies of from_bytes by splitting the single buffer in-place.
    /// The null_bitmap is still cloned (small: ~250KB for 2M rows), but the
    /// large data slice (16MB for 2M i64 rows) is moved, not copied.
    pub(crate) fn from_owned(data: Vec<u8>, num_rows: usize, tag: ColumnTypeTag) -> Result<Self> {
        let null_bytes = num_rows.div_ceil(8);
        let elem_size = tag.fixed_size();
        let data_size = num_rows * elem_size;
        let expected = null_bytes + data_size;
        if data.len() < expected {
            return Err(StorageError::InvalidData(format!(
                "Fixed segment too short: {} < {}",
                data.len(),
                expected
            )));
        }
        // Split: null_bitmap is small, clone it. data is large, move the tail.
        let null_bitmap = data[..null_bytes].to_vec();
        // The data Vec is split at null_bytes — the tail (data portion) is moved.
        // We need to keep the full Vec alive and slice into it, OR split.
        // Approach: move the whole Vec into data, adjust offsets conceptually.
        // But SegData::Owned stores the full Vec. We need to store the tail.
        // Since Vec::split_off allocates a new Vec for the tail (copy), we instead
        // use a different approach: store the full owned Vec and use offset-based
        // access. For now, store data portion as a manual split (unsafe move).
        let mut data_vec = data;
        // Drain the null_bitmap portion — this doesn't reallocate.
        data_vec.drain(..null_bytes);
        // 🔑 shrink_to_fit releases the excess capacity from the drain so the
        // Vec only holds the data portion (not the full original allocation).
        data_vec.shrink_to_fit();
        Ok(Self {
            num_rows,
            null_bitmap: SegData::Owned(null_bitmap),
            data: SegData::Owned(data_vec),
            elem_size,
            tag,
            unreadable: None,
        })
    }

    #[inline]
    pub fn is_null(&self, row_idx: usize) -> bool {
        (self.null_bitmap.get(row_idx / 8) >> (row_idx % 8)) & 1 != 0
    }

    /// Returns true if any row in this segment is NULL. O(null_bitmap_size).
    pub fn has_nulls(&self) -> bool {
        let nb = self.null_bitmap.len();
        for i in 0..nb {
            if self.null_bitmap.get(i) != 0 {
                return true;
            }
        }
        false
    }

    /// Returns the raw data bytes (the fixed-width values, after the null
    /// bitmap). Used by batch scans (e.g. top_k) to walk data directly
    /// without per-element slice() calls.
    pub fn raw_f64_slice(&self) -> &[u8] {
        self.data.as_bytes()
    }

    /// Returns the raw data bytes as a typed i64 slice (zero-copy).
    /// Used by aggregate scans to avoid per-row get_i64() overhead.
    #[inline]
    pub fn raw_i64_slice(&self) -> &[i64] {
        debug_assert!(self.elem_size == 8, "raw_i64_slice on non-8-byte column");
        let bytes = self.data.as_bytes();
        // SAFETY: i64 is #[repr(C)] and the data is num_rows*8 bytes aligned
        // within a Vec<u8>. The builder writes i64 in little-endian, which
        // matches the platform native representation.
        unsafe { std::slice::from_raw_parts(bytes.as_ptr() as *const i64, bytes.len() / 8) }
    }

    /// Returns the raw data bytes as a typed f64 slice (zero-copy).
    /// Enables auto-vectorization in float aggregate loops.
    #[inline]
    pub fn raw_f64_typed_slice(&self) -> &[f64] {
        debug_assert!(
            self.elem_size == 8,
            "raw_f64_typed_slice on non-8-byte column"
        );
        let bytes = self.data.as_bytes();
        unsafe { std::slice::from_raw_parts(bytes.as_ptr() as *const f64, bytes.len() / 8) }
    }

    /// Returns the null bitmap as raw bytes for batch null-checking.
    #[inline]
    pub fn null_bitmap_bytes(&self) -> &[u8] {
        self.null_bitmap.as_bytes()
    }

    #[inline]
    pub fn get_i64(&self, row_idx: usize) -> Option<i64> {
        if self.is_null(row_idx) {
            return None;
        }
        let off = row_idx * 8;
        let s = self.data.slice(off, 8);
        Some(i64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    #[inline]
    pub fn get_f64(&self, row_idx: usize) -> Option<f64> {
        if self.is_null(row_idx) {
            return None;
        }
        let off = row_idx * 8;
        let s = self.data.slice(off, 8);
        Some(f64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    #[inline]
    pub fn get_bool(&self, row_idx: usize) -> Option<bool> {
        if self.is_null(row_idx) {
            return None;
        }
        Some(self.data.get(row_idx) != 0)
    }
}

/// Copy little-endian f32 bytes into an aligned f32 buffer. On little-endian
/// targets this is a plain memcpy (f32 has no invalid bit patterns and `dst`
/// is a real `[f32]`, so the byte view is sound); elsewhere it converts.
#[inline]
pub fn copy_le_f32(dst: &mut [f32], src: &[u8]) {
    debug_assert_eq!(dst.len() * 4, src.len());
    #[cfg(target_endian = "little")]
    {
        let bytes =
            unsafe { std::slice::from_raw_parts_mut(dst.as_mut_ptr() as *mut u8, dst.len() * 4) };
        bytes.copy_from_slice(src);
    }
    #[cfg(not(target_endian = "little"))]
    {
        for (d, c) in dst.iter_mut().zip(src.chunks_exact(4)) {
            *d = f32::from_le_bytes([c[0], c[1], c[2], c[3]]);
        }
    }
}

/// Decoded vector column: `dim` f32 per row (zeros for NULL rows), owned and
/// therefore 4-byte aligned, so a row can be handed out as `&[f32]` without
/// a copy. The on-disk payload puts the floats after a null bitmap and a
/// u16 dim header, i.e. at an unaligned offset — reinterpreting it in place
/// as `&[f32]` is UB (and aborts under debug assertions).
#[derive(Clone)]
pub struct VectorSegment {
    pub num_rows: usize,
    pub dim: usize,
    data: Arc<Vec<f32>>,
    nulls: Arc<Vec<u8>>,
}

impl VectorSegment {
    /// Row `i`'s floats, or None when the cell is NULL.
    #[inline]
    pub fn row(&self, i: usize) -> Option<&[f32]> {
        if i >= self.num_rows || (self.nulls[i / 8] >> (i % 8)) & 1 != 0 {
            return None;
        }
        let start = i * self.dim;
        self.data.get(start..start + self.dim)
    }

    pub fn heap_bytes(&self) -> usize {
        self.data.len() * 4 + self.nulls.len()
    }
}

/// Typed view into a text column segment. Zero-copy from mmap when available.
#[derive(Clone)]
pub struct TextSegment {
    pub num_rows: usize,
    null_bitmap: SegData,
    offsets_data: SegData,
    string_data: SegData,
    /// Skip UTF-8 validation — safe because data was encoded by our builder
    /// AND the column is TEXT. A BLOB column rides the same layout with
    /// arbitrary bytes; `read_text` turns the shortcut off for those, and so
    /// does a decode that found anything wrong with the column.
    pub trust_utf8: bool,
    #[allow(dead_code)]
    offsets_start: usize,
    /// 0.18.8: rows whose two offsets do not line up with the string bytes,
    /// and so read as NULL (see `unreadable_text_rows`). `None` when every
    /// row's do. Kept apart from the null bitmap: a caller that copies values
    /// onward must refuse these rows, not write NULL over them.
    unreadable: Option<Box<[u8]>>,
}

// ── Text offset table ──────────────────────────────────────────────

/// What a decode through the text layout checks. Only TEXT and BLOB columns
/// are stored in it (`[flag][null bitmap][offsets u32 × (rows + 1)][bytes]`);
/// VECTOR and SPATIAL columns have layouts of their own, and readers that
/// take any non-fixed column through this one get nothing they can use from
/// such a column — so nothing here is checked, and nothing here counts as
/// damage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TextCheck {
    /// Not a TEXT or BLOB column.
    Nothing,
    /// A BLOB column: the offset table. The bytes are whatever they are.
    Offsets,
    /// A TEXT column: the offset table, and that every value is UTF-8.
    Utf8,
}

/// What a text column's offset table says about its rows: which ones cannot
/// be read. See [`ColumnarSSTable::text_layout`].
#[derive(Debug)]
pub(crate) struct TextLayout {
    unreadable: Option<Box<[u8]>>,
}

impl TextLayout {
    #[inline]
    pub(crate) fn is_unreadable(&self, row_idx: usize) -> bool {
        self.unreadable
            .as_ref()
            .is_some_and(|b| (b[row_idx / 8] >> (row_idx % 8)) & 1 != 0)
    }
}

/// Check a text column's offset table entry by entry: `[u32 × (rows + 1)]`,
/// row `i` being the string bytes at `[offsets[i], offsets[i+1])`. What the
/// writer guarantees: the table starts at 0, ends at the end of the string
/// bytes, no entry lies past them, and no two neighbours run backwards. An
/// entry that breaks a bound is the wrong one itself; of two that run
/// backwards, either may be — so both count. Every row that uses such an
/// entry is unreadable: rows `i - 1` and `i` for entry `i`.
///
/// 🔴 0.18.8: nobody looked at this table before. A payload of the right
/// total length was taken at its word, so a scrambled offset read another
/// row's bytes, an empty string where the offsets ran backwards, or — on the
/// raw-offset scan paths — panicked on a slice.
///
/// Returns `suspect[i]` for entries `0..=num_rows`; the callers turn that
/// into unreadable rows ([`finish_text_rows`]).
fn suspect_text_entries(offsets: &[u8], num_rows: usize, strings_len: usize) -> Vec<bool> {
    let entry = |i: usize| {
        let at = i * 4;
        u32::from_le_bytes([
            offsets[at],
            offsets[at + 1],
            offsets[at + 2],
            offsets[at + 3],
        ]) as usize
    };
    // Wrong by itself, whatever its neighbours say: outside the bytes, or
    // off the end of the table it is — the writer's table starts at 0 and
    // ends exactly at the end of the bytes. A first entry past 0 cuts the
    // first value short; a last entry short of the end cuts the last one.
    let wrong_alone = |i: usize, v: usize| {
        v > strings_len || (i == 0 && v != 0) || (i == num_rows && v != strings_len)
    };
    let mut suspect = vec![false; num_rows + 1];
    for i in 0..num_rows {
        let (a, b) = (entry(i), entry(i + 1));
        let (a_wrong, b_wrong) = (wrong_alone(i, a), wrong_alone(i + 1, b));
        if a_wrong {
            suspect[i] = true;
        }
        if b_wrong {
            suspect[i + 1] = true;
        }
        // Backwards with both entries inside the bytes: either of the two
        // may be the wrong one.
        if !a_wrong && !b_wrong && a > b {
            suspect[i] = true;
            suspect[i + 1] = true;
        }
    }
    suspect
}

/// Turn suspect entries into unreadable rows: row `i` uses entries `i` and
/// `i + 1`. `bad` lists rows that are unreadable on their own account.
fn finish_text_rows(
    suspect: &mut [bool],
    bad: Option<&[usize]>,
    num_rows: usize,
) -> Option<Box<[u8]>> {
    if bad.is_none() && !suspect.iter().any(|&s| s) {
        return None;
    }
    let mut bitmap = vec![0u8; num_rows.div_ceil(8)];
    for row in 0..num_rows {
        // `bad` is sorted (it is built row by row).
        let own = bad.is_some_and(|bad| bad.binary_search(&row).is_ok());
        if own || suspect[row] || suspect[row + 1] {
            bitmap[row / 8] |= 1 << (row % 8);
        }
    }
    Some(bitmap.into_boxed_slice())
}

/// For a TEXT column (not a BLOB one — its bytes are arbitrary): every offset
/// must sit on a UTF-8 character boundary and every row's bytes must be valid
/// UTF-8, because `get_str` hands them out as `&str` unchecked.
///
/// An offset that points into the middle of a character — an offset table
/// that is wrong but still monotonic — cannot be blamed on one of its two
/// neighbours: both count, and they go into `suspect`. The same for a row
/// whose invalid bytes are cut off by one of its edges: the edge may be the
/// entry that is wrong, and the row on the other side of it too. A stretch
/// of invalid bytes that lies whole inside one row is that row's own: it
/// alone is unreadable.
///
/// Returns the rows whose own bytes are not UTF-8; `None` when the whole
/// string region is valid.
fn suspect_utf8_entries(
    strings: &[u8],
    offsets: &[u8],
    num_rows: usize,
    suspect: &mut [bool],
    already: &[usize],
) -> Option<Vec<usize>> {
    let entry = |i: usize| {
        let at = i * 4;
        u32::from_le_bytes([
            offsets[at],
            offsets[at + 1],
            offsets[at + 2],
            offsets[at + 3],
        ]) as usize
    };
    // An offset that points into the middle of a character lands on a
    // continuation byte (10xxxxxx). A row that ends in the middle of one is
    // caught the same way: its end entry is the next row's start.
    for i in 0..=num_rows {
        let at = entry(i);
        if at < strings.len() && strings[at] & 0xC0 == 0x80 {
            suspect[i] = true;
        }
    }
    if std::str::from_utf8(strings).is_ok() {
        return None;
    }
    // The bytes that are not UTF-8, as spans in file order: sorted, not
    // overlapping.
    let mut spans: Vec<(usize, usize)> = Vec::new();
    let mut pos = 0;
    while pos < strings.len() {
        match std::str::from_utf8(&strings[pos..]) {
            Ok(_) => break,
            Err(e) => {
                let start = pos + e.valid_up_to();
                let end = start + e.error_len().unwrap_or(strings.len() - start);
                spans.push((start, end));
                pos = end;
            }
        }
    }
    let mut bad = Vec::new();
    for row in 0..num_rows {
        let (a, b) = (entry(row), entry(row + 1));
        if a > b {
            continue; // already suspect
        }
        // 0.18.8: a row whose bytes are not what was written is unreadable
        // whatever its bytes say — and they do not bear on its neighbours.
        if already.binary_search(&row).is_ok() {
            continue;
        }
        // The first span that ends after `a`; it meets [a, b) when it starts
        // before `b`.
        let first = spans.partition_point(|&(_, end)| end <= a);
        if first == spans.len() {
            continue;
        }
        let (start, _) = spans[first];
        if start >= b {
            continue;
        }
        // All the spans that meet the row, as one stretch.
        let mut last = first;
        while last + 1 < spans.len() && spans[last + 1].0 < b {
            last += 1;
        }
        let (s, e) = (start, spans[last].1);
        let whole_inside = (s == a && e == b) || (s > a && e < b);
        if whole_inside {
            bad.push(row);
        } else {
            suspect[row] = true;
            suspect[row + 1] = true;
        }
    }
    Some(bad)
}

impl TextSegment {
    /// 🔴 0.18.8: a column of `num_rows` NULLs — what stands in for a column
    /// that cannot be read where a result is built column by column, so that
    /// the columns after it keep their place.
    pub(crate) fn all_null(num_rows: usize) -> Self {
        Self {
            num_rows,
            null_bitmap: SegData::Owned(vec![0xFF; num_rows.div_ceil(8)]),
            offsets_data: SegData::Owned(Vec::new()),
            string_data: SegData::Owned(Vec::new()),
            trust_utf8: true,
            offsets_start: 0,
            unreadable: None,
        }
    }

    /// Heap bytes held by the decoded buffers (for cache budget accounting).
    pub(crate) fn heap_bytes(&self) -> usize {
        self.null_bitmap.heap_bytes()
            + self.offsets_data.heap_bytes()
            + self.string_data.heap_bytes()
            + std::mem::size_of::<Self>()
    }

    /// Returns raw offset bytes for fast batch iteration (bypasses per-row slice()).
    pub fn offsets_bytes(&self) -> &[u8] {
        self.offsets_data.as_bytes()
    }

    /// Returns raw string data bytes for fast batch iteration.
    pub fn strings_bytes(&self) -> &[u8] {
        self.string_data.as_bytes()
    }

    #[allow(dead_code)]
    pub(crate) fn from_bytes(data: &[u8], num_rows: usize) -> Result<Self> {
        let null_bytes = num_rows.div_ceil(8);
        let offsets_size = (num_rows + 1) * 4;
        if data.len() < null_bytes + offsets_size {
            return Err(StorageError::InvalidData("Text segment too short".into()));
        }
        Self::build(
            data[..null_bytes].to_vec(),
            data[null_bytes..null_bytes + offsets_size].to_vec(),
            data[null_bytes + offsets_size..].to_vec(),
            num_rows,
            TextCheck::Utf8,
            &[],
            Vec::new(),
        )
    }

    /// Zero-copy constructor from an owned Vec: avoids 3× `.to_vec()` by
    /// splitting the buffer in place (no reallocation). The null bitmap
    /// (~250KB for 2M rows) is cloned; offsets and string bytes are moved.
    ///
    /// `check` says what kind of column the bytes come from, and so what is
    /// checked here (see [`TextCheck`]).
    /// [`Self::from_owned_in_parts`]: `bad` lists, into the payload, the
    /// ranges that are not what was written (see
    /// `ColumnarSSTable::read_column_in_parts`). A row whose null
    /// bit, one of its two offsets or any of its bytes lies in such a range
    /// cannot be read; every other row reads as written.
    pub(crate) fn from_owned_in_parts(
        data: Vec<u8>,
        num_rows: usize,
        check: TextCheck,
        bad: &[(usize, usize)],
    ) -> Result<Self> {
        let null_bytes = num_rows.div_ceil(8);
        let offsets_size = (num_rows + 1) * 4;
        if data.len() < null_bytes + offsets_size {
            return Err(StorageError::InvalidData("Text segment too short".into()));
        }
        if bad.is_empty() {
            return Self::from_owned_in_parts_of(
                data,
                num_rows,
                check,
                null_bytes,
                offsets_size,
                &[],
                Vec::new(),
            );
        }
        if check == TextCheck::Nothing {
            return Err(StorageError::InvalidData(format!(
                "a column with {} byte range(s) that are not what was written cannot be read in \
                 the text layout",
                bad.len()
            )));
        }
        // Rows unreadable on their own account: a null bit that is unknown,
        // or string bytes in such a range.
        let mut own: Vec<usize> = Vec::new();
        let entry = |bytes: &[u8], i: usize| {
            u32::from_le_bytes(
                bytes[i * 4..i * 4 + 4]
                    .try_into()
                    .expect("a whole u32 per entry"),
            ) as usize
        };
        let offsets = &data[null_bytes..null_bytes + offsets_size];
        let strings_len = data.len() - null_bytes - offsets_size;
        let strings_start = null_bytes + offsets_size;
        for row in 0..num_rows {
            let unknown_null = meets_any(bad, row / 8, 1);
            let (a, b) = (entry(offsets, row), entry(offsets, row + 1));
            let bytes_not_written =
                a <= b && b <= strings_len && meets_any(bad, strings_start + a, b - a);
            if unknown_null || bytes_not_written {
                own.push(row);
            }
        }
        let mut suspect: Vec<usize> = (0..=num_rows)
            .filter(|&i| meets_any(bad, null_bytes + i * 4, 4))
            .collect();
        suspect.sort_unstable();
        Self::from_owned_in_parts_of(
            data,
            num_rows,
            check,
            null_bytes,
            offsets_size,
            &suspect,
            own,
        )
    }

    /// [`Self::from_owned_in_parts`], once the layout's sizes are known:
    /// `not_written` lists offset entries that are not what was written,
    /// `own` the rows that cannot be read on their own account (both sorted).
    #[allow(clippy::too_many_arguments)]
    fn from_owned_in_parts_of(
        mut data: Vec<u8>,
        num_rows: usize,
        check: TextCheck,
        null_bytes: usize,
        offsets_size: usize,
        suspect: &[usize],
        own: Vec<usize>,
    ) -> Result<Self> {
        let mut null_bitmap = data[..null_bytes].to_vec();
        for &row in &own {
            null_bitmap[row / 8] |= 1 << (row % 8);
        }
        data.drain(..null_bytes);
        let offsets = data[..offsets_size].to_vec();
        data.drain(..offsets_size);
        data.shrink_to_fit();
        Self::build(null_bitmap, offsets, data, num_rows, check, suspect, own)
    }

    /// Put the three parts together and check the offset table (see
    /// [`unreadable_text_rows`]). Rows whose offsets do not line up become
    /// NULL and are counted in `unreadable`; anything wrong turns the UTF-8
    /// shortcut off, so a value that is not UTF-8 reads as NULL instead of
    /// being handed out as a `&str`.
    #[allow(clippy::too_many_arguments)]
    fn build(
        mut null_bitmap: Vec<u8>,
        offsets: Vec<u8>,
        strings: Vec<u8>,
        num_rows: usize,
        check: TextCheck,
        not_written: &[usize],
        mut own: Vec<usize>,
    ) -> Result<Self> {
        let check_utf8 = check == TextCheck::Utf8;
        let mut suspect = if check == TextCheck::Nothing {
            Vec::new()
        } else {
            let mut suspect = suspect_text_entries(&offsets, num_rows, strings.len());
            // Offset entries that are not what was written (sorted).
            for &i in not_written {
                if i < suspect.len() {
                    suspect[i] = true;
                }
            }
            suspect
        };
        let mut bad: Vec<usize> = if check_utf8 {
            let mut found = suspect_utf8_entries(&strings, &offsets, num_rows, &mut suspect, &own)
                .unwrap_or_default();
            found.sort_unstable();
            found
        } else {
            Vec::new()
        };
        let mut unreadable = if check == TextCheck::Nothing {
            None
        } else {
            bad.append(&mut own);
            bad.sort_unstable();
            bad.dedup();
            // 🔴 0.18.8: `None` when no row is unreadable on its own account.
            // A `Some` holding an empty list made every checked segment carry
            // an all-zero bitmap — none of them was "clean", so none trusted
            // its UTF-8, and every read of every text value checked it again.
            finish_text_rows(
                &mut suspect,
                (!bad.is_empty()).then_some(bad.as_slice()),
                num_rows,
            )
        };
        let clean = unreadable.is_none();
        if let Some(bitmap) = &mut unreadable {
            // Same layout as the null bitmap: one bit per row.
            for (null_byte, &bits) in null_bitmap.iter_mut().zip(bitmap.iter()) {
                *null_byte |= bits;
            }
        }
        Ok(Self {
            num_rows,
            null_bitmap: SegData::Owned(null_bitmap),
            offsets_data: SegData::Owned(offsets),
            string_data: SegData::Owned(strings),
            trust_utf8: check_utf8 && clean && bad.is_empty(),
            offsets_start: 0,
            unreadable,
        })
    }

    /// 0.18.8: this row's offsets do not line up with the string bytes, so
    /// its value cannot be read (`is_null` is true for it). A caller that
    /// copies values onward refuses such a row instead of writing NULL.
    #[inline]
    pub fn is_unreadable(&self, row_idx: usize) -> bool {
        self.unreadable
            .as_ref()
            .is_some_and(|b| (b[row_idx / 8] >> (row_idx % 8)) & 1 != 0)
    }

    /// 0.18.8: how many rows of the column cannot be read (see
    /// [`Self::is_unreadable`]).
    pub fn unreadable_rows(&self) -> usize {
        self.unreadable
            .as_ref()
            .map_or(0, |b| b.iter().map(|byte| byte.count_ones() as usize).sum())
    }

    #[inline]
    pub fn is_null(&self, row_idx: usize) -> bool {
        (self.null_bitmap.get(row_idx / 8) >> (row_idx % 8)) & 1 != 0
    }

    /// 0.18.8: how many rows hold a value.
    fn non_null_count(&self) -> usize {
        let n = self.num_rows;
        let full = n / 8;
        let mut nulls = 0usize;
        for b in 0..full {
            nulls += self.null_bitmap.get(b).count_ones() as usize;
        }
        if !n.is_multiple_of(8) {
            let last = self.null_bitmap.get(full) & ((1u8 << (n % 8)) - 1);
            nulls += last.count_ones() as usize;
        }
        n - nulls
    }

    /// Scan all non-null rows for those whose string starts with `prefix`.
    /// Returns row indices. This is the hot path for `WHERE col LIKE 'prefix%'`.
    ///
    /// 🔑 PERF: avoids the per-row overhead of get_str_fast (3x slice() calls +
    /// bounds checks + UTF-8 validation per row). Instead it walks the raw
    /// offsets buffer once (4 bytes/row, pre-decoded into a contiguous &[u32]
    /// via unsafe when the layout is known) and does a direct byte compare
    /// against string_data without creating a &str. For 300K rows this cuts
    /// the scan from ~174ms to ~8ms.
    ///
    /// A NULL holds no bytes, so it matches no prefix — an empty one neither
    /// (🔴 0.18.8: it used to match every row, NULLs included).
    pub fn prefix_match_indices(&self, prefix: &[u8]) -> Vec<usize> {
        let n = self.num_rows;
        let plen = prefix.len();
        if n == 0 {
            return Vec::new();
        }
        if plen == 0 {
            return (0..n).filter(|&i| !self.is_null(i)).collect();
        }
        let mut result = Vec::with_capacity(n / 4);
        // Fast path: contiguous offsets (the common case), read as a raw byte
        // slice and decoded inline. offsets_data is [u32; num_rows+1],
        // little-endian. A NULL is an empty string here (`end == start`), so
        // a column with NULLs takes this road too (🔴 0.18.8: it went row by
        // row); only rows whose offsets do not line up need the per-row reads.
        let off_bytes = self.offsets_data.as_bytes();
        let str_bytes = self.string_data.as_bytes();
        let has_nulls = self.has_any_null();
        if off_bytes.len() >= (n + 1) * 4 && self.unreadable.is_none() {
            // Decode offset[i] and offset[i+1], compare string_data[off..off+plen].
            // Both offsets are read from the contiguous byte array — no slice()
            // calls, no bounds checks beyond the initial length guard.
            for i in 0..n {
                let ob = i * 4;
                let start = u32::from_le_bytes([
                    off_bytes[ob],
                    off_bytes[ob + 1],
                    off_bytes[ob + 2],
                    off_bytes[ob + 3],
                ]) as usize;
                // Quick length check via next offset (avoids reading past string end).
                let end = u32::from_le_bytes([
                    off_bytes[ob + 4],
                    off_bytes[ob + 5],
                    off_bytes[ob + 6],
                    off_bytes[ob + 7],
                ]) as usize;
                // Direct byte compare against string_data, no &str creation.
                // A prefix is literal bytes. (🔴 0.18.8: a `_` in it used to
                // be taken for any one BYTE here, and for the character `_`
                // on every other prefix path — the callers now hand in a
                // prefix only when the pattern holds no `_`.)
                if end - start >= plen && &str_bytes[start..start + plen] == prefix {
                    result.push(i);
                }
            }
        } else {
            // Fallback: use the safe per-row API (nulls present or non-contiguous).
            for i in 0..n {
                if has_nulls && self.is_null(i) {
                    continue;
                }
                let s = self.get_str_fast(i);
                if s.len() >= plen && &s.as_bytes()[..plen] == prefix {
                    result.push(i);
                }
            }
        }
        result
    }

    /// Count rows whose string starts with `prefix` — no allocation.
    /// Same inner loop as prefix_match_indices but counts instead of pushing.
    pub fn prefix_count_matches(&self, prefix: &[u8]) -> usize {
        let n = self.num_rows;
        let plen = prefix.len();
        if n == 0 {
            return 0;
        }
        if plen == 0 {
            // 🔴 0.18.8: `LIKE '%'` counts the rows that hold a text; this
            // used to answer with every row of the segment, NULLs included.
            return self.non_null_count();
        }
        let mut count = 0usize;
        let off_bytes = self.offsets_data.as_bytes();
        let str_bytes = self.string_data.as_bytes();
        let has_nulls = self.has_any_null();
        // 🚀 Fast path: direct memcmp (a prefix is literal bytes, see
        // prefix_match_indices).
        if off_bytes.len() >= (n + 1) * 4 && self.unreadable.is_none() {
            for i in 0..n {
                let ob = i * 4;
                let start = u32::from_le_bytes([
                    off_bytes[ob],
                    off_bytes[ob + 1],
                    off_bytes[ob + 2],
                    off_bytes[ob + 3],
                ]) as usize;
                let end = u32::from_le_bytes([
                    off_bytes[ob + 4],
                    off_bytes[ob + 5],
                    off_bytes[ob + 6],
                    off_bytes[ob + 7],
                ]) as usize;
                if end - start >= plen && &str_bytes[start..start + plen] == prefix {
                    count += 1;
                }
            }
        } else {
            for i in 0..n {
                if has_nulls && self.is_null(i) {
                    continue;
                }
                let s = self.get_str_fast(i);
                if s.len() >= plen && &s.as_bytes()[..plen] == prefix {
                    count += 1;
                }
            }
        }
        count
    }

    /// directly against string_data without creating &str or Value.
    /// Used by `WHERE text_col = 'literal'` to avoid 300K ArcString allocs.
    pub fn eq_match_indices(&self, target: &[u8]) -> Vec<usize> {
        let n = self.num_rows;
        let tlen = target.len();
        if n == 0 {
            return Vec::new();
        }
        let mut result = Vec::with_capacity(n / 8);
        let off_bytes = self.offsets_data.as_bytes();
        let str_bytes = self.string_data.as_bytes();
        let has_nulls = self.has_any_null();
        if !has_nulls && off_bytes.len() >= (n + 1) * 4 {
            for i in 0..n {
                let ob = i * 4;
                let start = u32::from_le_bytes([
                    off_bytes[ob],
                    off_bytes[ob + 1],
                    off_bytes[ob + 2],
                    off_bytes[ob + 3],
                ]) as usize;
                let end = u32::from_le_bytes([
                    off_bytes[ob + 4],
                    off_bytes[ob + 5],
                    off_bytes[ob + 6],
                    off_bytes[ob + 7],
                ]) as usize;
                // Exact match: length must match AND bytes must match.
                if end - start == tlen && &str_bytes[start..end] == target {
                    result.push(i);
                }
            }
        } else {
            for i in 0..n {
                if has_nulls && self.is_null(i) {
                    continue;
                }
                let s = self.get_str_fast(i);
                if s.as_bytes() == target {
                    result.push(i);
                }
            }
        }
        result
    }

    /// 🚀 Count rows whose string exactly equals target — no Vec allocation.
    /// Same inner loop as eq_match_indices but counts instead of pushing.
    pub fn eq_count_matches(&self, target: &[u8]) -> usize {
        let n = self.num_rows;
        let tlen = target.len();
        if n == 0 {
            return 0;
        }
        let mut count = 0usize;
        let off_bytes = self.offsets_data.as_bytes();
        let str_bytes = self.string_data.as_bytes();
        let has_nulls = self.has_any_null();
        if !has_nulls && off_bytes.len() >= (n + 1) * 4 {
            for i in 0..n {
                let ob = i * 4;
                let start = u32::from_le_bytes([
                    off_bytes[ob],
                    off_bytes[ob + 1],
                    off_bytes[ob + 2],
                    off_bytes[ob + 3],
                ]) as usize;
                let end = u32::from_le_bytes([
                    off_bytes[ob + 4],
                    off_bytes[ob + 5],
                    off_bytes[ob + 6],
                    off_bytes[ob + 7],
                ]) as usize;
                if end - start == tlen && &str_bytes[start..end] == target {
                    count += 1;
                }
            }
        } else {
            for i in 0..n {
                if has_nulls && self.is_null(i) {
                    continue;
                }
                if self.get_str_fast(i).as_bytes() == target {
                    count += 1;
                }
            }
        }
        count
    }

    /// Scan for rows whose string is in the given set of target byte-slices.
    /// Returns row indices. Zero-alloc: walks raw offsets, checks each row's
    /// bytes against the HashSet of target byte-slices.
    /// Used by `WHERE text_col IN (v1, v2, ...)` to avoid per-row Value alloc.
    pub fn in_set_match_indices(&self, targets: &ByteSet) -> Vec<usize> {
        let n = self.num_rows;
        if n == 0 || targets.is_empty() {
            return Vec::new();
        }
        let mut result = Vec::with_capacity(n / 8);
        let off_bytes = self.offsets_data.as_bytes();
        let str_bytes = self.string_data.as_bytes();
        let has_nulls = self.has_any_null();
        if !has_nulls && off_bytes.len() >= (n + 1) * 4 {
            for i in 0..n {
                let ob = i * 4;
                let start = u32::from_le_bytes([
                    off_bytes[ob],
                    off_bytes[ob + 1],
                    off_bytes[ob + 2],
                    off_bytes[ob + 3],
                ]) as usize;
                let end = u32::from_le_bytes([
                    off_bytes[ob + 4],
                    off_bytes[ob + 5],
                    off_bytes[ob + 6],
                    off_bytes[ob + 7],
                ]) as usize;
                let slice = &str_bytes[start..end];
                if targets.contains(slice) {
                    result.push(i);
                }
            }
        } else {
            for i in 0..n {
                if has_nulls && self.is_null(i) {
                    continue;
                }
                let s = self.get_str_fast(i);
                if targets.contains(s.as_bytes()) {
                    result.push(i);
                }
            }
        }
        result
    }

    /// Iterate all non-null strings as &str, calling f for each.
    /// Skips NULL rows. Used by GROUP BY to avoid per-row offset/slice overhead.
    pub fn for_each_str<F: FnMut(&str)>(&self, mut f: F) {
        let n = self.num_rows;
        let has_nulls = self.has_any_null();
        // 🔑 Fast path: no nulls, contiguous offsets — walk raw bytes.
        let off_bytes = self.offsets_data.as_bytes();
        let str_bytes = self.string_data.as_bytes();
        if !has_nulls && off_bytes.len() >= (n + 1) * 4 {
            for i in 0..n {
                let ob = i * 4;
                let start = u32::from_le_bytes([
                    off_bytes[ob],
                    off_bytes[ob + 1],
                    off_bytes[ob + 2],
                    off_bytes[ob + 3],
                ]) as usize;
                let end = u32::from_le_bytes([
                    off_bytes[ob + 4],
                    off_bytes[ob + 5],
                    off_bytes[ob + 6],
                    off_bytes[ob + 7],
                ]) as usize;
                let s = if self.trust_utf8 {
                    unsafe { std::str::from_utf8_unchecked(&str_bytes[start..end]) }
                } else {
                    std::str::from_utf8(&str_bytes[start..end]).unwrap_or("")
                };
                f(s);
            }
        } else {
            for i in 0..n {
                if has_nulls && self.is_null(i) {
                    continue;
                }
                let s = self.get_str_fast(i);
                f(s);
            }
        }
    }

    /// Check if ANY row in this segment has a null value. O(null_bitmap_size)
    /// — typically a few KB. Used to skip per-row null checks when no nulls exist.
    pub fn has_any_null(&self) -> bool {
        let nb = self.null_bitmap.len();
        for i in 0..nb {
            if self.null_bitmap.get(i) != 0 {
                return true;
            }
        }
        false
    }

    #[inline]
    fn get_offset(&self, idx: usize) -> u32 {
        let s = self.offsets_data.slice(idx * 4, 4);
        u32::from_le_bytes([s[0], s[1], s[2], s[3]])
    }

    #[inline]
    pub fn get_str(&self, row_idx: usize) -> Option<&str> {
        if self.is_null(row_idx) {
            return None;
        }
        let start = self.get_offset(row_idx) as usize;
        let end = self.get_offset(row_idx + 1) as usize;
        if start > end {
            return None;
        }
        let bytes = self.string_data.slice(start, end - start);
        if self.trust_utf8 {
            unsafe { Some(std::str::from_utf8_unchecked(bytes)) }
        } else {
            std::str::from_utf8(bytes).ok()
        }
    }

    /// Raw byte access for BLOB columns riding the text layout — no UTF-8
    /// validation (payloads may be arbitrary binary).
    pub fn get_bytes(&self, row_idx: usize) -> Option<&[u8]> {
        if self.is_null(row_idx) {
            return None;
        }
        let start = self.get_offset(row_idx) as usize;
        let end = self.get_offset(row_idx + 1) as usize;
        if start > end {
            return None;
        }
        Some(self.string_data.slice(start, end - start))
    }

    /// Fast string access: skips null check and boundary check.
    /// Only safe when has_any_null() returned false and data was self-encoded.
    /// Reads offsets directly from the slice (inlined, no function call).
    ///
    /// 0.18.8: a row whose offsets do not line up gives `""`, not a slice of
    /// the bytes at an offset nobody wrote — the callers are twenty scan
    /// loops, and an unreadable row is in the null bitmap, so those that
    /// check never get here; this is for the ones that do not.
    #[inline]
    pub fn get_str_fast(&self, row_idx: usize) -> &str {
        if self.unreadable.is_some() && self.is_unreadable(row_idx) {
            return "";
        }
        let off_base = row_idx * 4;
        let start_bytes = self.offsets_data.slice(off_base, 4);
        let end_bytes = self.offsets_data.slice(off_base + 4, 4);
        let start = u32::from_le_bytes([
            start_bytes[0],
            start_bytes[1],
            start_bytes[2],
            start_bytes[3],
        ]) as usize;
        let end =
            u32::from_le_bytes([end_bytes[0], end_bytes[1], end_bytes[2], end_bytes[3]]) as usize;
        let bytes = self.string_data.slice(start, end - start);
        if self.trust_utf8 {
            unsafe { std::str::from_utf8_unchecked(bytes) }
        } else {
            std::str::from_utf8(bytes).unwrap_or("")
        }
    }

    /// 🚀 Check if row's text value equals target bytes, WITHOUT constructing
    /// a &str or going through SegData::slice match. Reads offsets directly
    /// from the raw Owned Vec for maximum throughput in scan loops.
    /// Returns false for NULL rows.
    #[inline]
    pub fn eq_bytes(&self, row_idx: usize, target: &[u8]) -> bool {
        if self.is_null(row_idx) {
            return false;
        }
        // Direct index into Owned Vec — no match/branch per call.
        let off_base = row_idx * 4;
        match (&self.offsets_data, &self.string_data) {
            (SegData::Owned(off), SegData::Owned(s)) => {
                if off_base + 8 > off.len() {
                    return false;
                }
                let start = u32::from_le_bytes([
                    off[off_base],
                    off[off_base + 1],
                    off[off_base + 2],
                    off[off_base + 3],
                ]) as usize;
                let end = u32::from_le_bytes([
                    off[off_base + 4],
                    off[off_base + 5],
                    off[off_base + 6],
                    off[off_base + 7],
                ]) as usize;
                let len = end - start;
                len == target.len() && s[start..start + len] == *target
            }
            _ => {
                // Mmap fallback: use slice.
                let start_bytes = self.offsets_data.slice(off_base, 4);
                let end_bytes = self.offsets_data.slice(off_base + 4, 4);
                let start = u32::from_le_bytes([
                    start_bytes[0],
                    start_bytes[1],
                    start_bytes[2],
                    start_bytes[3],
                ]) as usize;
                let end =
                    u32::from_le_bytes([end_bytes[0], end_bytes[1], end_bytes[2], end_bytes[3]])
                        as usize;
                let bytes = self.string_data.slice(start, end - start);
                bytes == target
            }
        }
    }

    /// 🚀 Parallel batch extract using rayon. Splits rows into chunks and
    /// extracts [u8;64] buffers in parallel threads. Returns Vec<([u8;64], row_idx)>.
    #[cfg(feature = "rayon")]
    pub fn extract_all_raw_keys_par(&self) -> Vec<([u8; 64], usize)> {
        use rayon::prelude::*;
        let n = self.num_rows;
        if self.has_any_null() || n < 50000 {
            return self.extract_all_raw_keys_unchecked();
        }

        // Pre-get raw slices for zero-overhead access in parallel.
        let offsets_len = (n + 1) * 4;
        let offsets_bytes: &[u8] = self.offsets_data.slice(0, offsets_len);
        let total_str_len = self.string_data.len();
        let string_bytes: &[u8] = self.string_data.slice(0, total_str_len);

        // Parallel extraction: each row independently extracts its bytes.
        // 🚨 Corruption guard (disk fuzzing): offsets are off-disk data —
        // clamp/validate instead of panicking on flipped bits.
        (0..n)
            .into_par_iter()
            .map(|i| {
                let off_base = i * 4;
                let start = read_u32_safe(offsets_bytes, off_base) as usize;
                let end = read_u32_safe(offsets_bytes, off_base + 4) as usize;
                let len = end.saturating_sub(start).min(64);
                let mut buf = [0u8; 64];
                if len > 0 {
                    if let Some(src) = string_bytes.get(start..start + len) {
                        buf[..len].copy_from_slice(src);
                    }
                }
                (buf, i)
            })
            .collect()
    }

    /// 🚀 Ultra-fast batch extract: directly copies all string bytes into
    /// [u8;64] buffers using raw slice access. Returns Vec<([u8;64], row_idx)>.
    /// This is the fastest possible path — no per-row function calls, no per-row
    /// bounds checking. Uses unsafe pointer arithmetic for maximum throughput.
    pub fn extract_all_raw_keys_unchecked(&self) -> Vec<([u8; 64], usize)> {
        let n = self.num_rows;
        let mut result: Vec<([u8; 64], usize)> = Vec::with_capacity(n);

        if self.has_any_null() {
            // Fall back to safe path for nullable columns.
            return self.bulk_extract_raw_keys();
        }

        // Access offsets_data and string_data as raw byte slices.
        // The offsets array is n+1 u32 values (LE), 4 bytes each.
        let offsets_len = (n + 1) * 4;
        let offsets_bytes = self.offsets_data.slice(0, offsets_len);
        let string_bytes = self.string_data.slice(0, self.string_data.len());

        for i in 0..n {
            let off_base = i * 4;
            // 🚨 Corruption guard: same clamp/validate as the parallel path.
            let start = read_u32_safe(offsets_bytes, off_base) as usize;
            let end = read_u32_safe(offsets_bytes, off_base + 4) as usize;
            let len = end.saturating_sub(start).min(64);
            let mut buf = [0u8; 64];
            if len > 0 {
                if let Some(src) = string_bytes.get(start..start + len) {
                    buf[..len].copy_from_slice(src);
                }
            }
            result.push((buf, i));
        }
        result
    }

    /// 🚀 Bulk extract raw string bytes directly into [u8; 64] buffers.
    /// Reads offsets + string_data in a tight loop, copying min(len, 64) bytes
    /// per row. Skips &str construction entirely. ~3x faster than per-row
    /// get_str_fast for 300K rows in CREATE INDEX.
    ///
    /// Returns Vec<([u8; 64], row_idx)> for all non-null rows.
    pub fn bulk_extract_raw_keys(&self) -> Vec<([u8; 64], usize)> {
        let n = self.num_rows;
        let mut result: Vec<([u8; 64], usize)> = Vec::with_capacity(n);

        // Fast path: no nulls — extract all rows without null checks.
        if !self.has_any_null() {
            for i in 0..n {
                let off_base = i * 4;
                // Read start/end offsets via slice (single 8-byte read).
                let off_bytes = self.offsets_data.slice(off_base, 8);
                let start =
                    u32::from_le_bytes([off_bytes[0], off_bytes[1], off_bytes[2], off_bytes[3]])
                        as usize;
                let end =
                    u32::from_le_bytes([off_bytes[4], off_bytes[5], off_bytes[6], off_bytes[7]])
                        as usize;
                let len = (end - start).min(64);
                let mut buf = [0u8; 64];
                let src = self.string_data.slice(start, len);
                buf[..len].copy_from_slice(src);
                result.push((buf, i));
            }
        } else {
            for i in 0..n {
                if self.is_null(i) {
                    continue;
                }
                let start = self.get_offset(i) as usize;
                let end = self.get_offset(i + 1) as usize;
                let len = (end - start).min(64);
                let mut buf = [0u8; 64];
                let src = self.string_data.slice(start, len);
                buf[..len].copy_from_slice(src);
                result.push((buf, i));
            }
        }
        result
    }
}

// ── Columnar SSTable ───────────────────────────────────────────────

/// 段文件整个读进堆上的那一份。
///
/// `open` 为不超过 8 MiB 的文件直接读进来; 更大的文件留空, 由
/// [`ColumnarSSTable::ensure_file_data_loaded`] 在第一次用到时补读 —— 几个线程可能同时
/// 走到那一步（各自都看到还没加载）, 所以发布必须是原子的（`OnceLock::set`）: 只有一份
/// 被发布, 其余的随返回值丢掉, 没有读者见过它们。
///
/// 🔴 此前这里是裸 `Vec` 加 `unsafe` 指针写的"再查一次、然后写" —— 与 `load_full_keys`
/// 修复之前是同一种形状: 两个线程同时写入时, 后写的那个先 drop 旧值, 读到写了一半的
/// 字段就把一段陈旧字节当成缓冲去释放（释放的是别的活对象, 之后读到的是垃圾）。
/// 还没加载时解引用成空切片, 各处 `is_empty()` 的判断与以前的空 `Vec` 相同。
#[derive(Default)]
pub(crate) struct FileData(std::sync::OnceLock<Vec<u8>>);

impl FileData {
    fn loaded(data: Vec<u8>) -> Self {
        Self(std::sync::OnceLock::from(data))
    }
}

impl std::ops::Deref for FileData {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        self.0.get().map(std::vec::Vec::as_slice).unwrap_or(&[])
    }
}

/// Read-only columnar SSTable backed by mmap.
/// Column data is accessed via zero-copy slices into the mmap — no heap copies.
pub struct ColumnarSSTable {
    pub path: PathBuf,
    pub(crate) file_data: FileData,
    #[allow(dead_code)]
    mmap: Option<Arc<Mmap>>,
    /// Read-only handle for lazy column reads. 🔑 pread (read_at) — &File,
    /// no cursor — so parallel morsels read WITHOUT a mutex. The old
    /// `Mutex<File>` + seek+read serialized every parallel chunk of a large
    /// lazy-loaded segment onto one lock (single-core bandwidth: 12× slower
    /// brute-force knn on a post-compaction 100K×384 segment).
    file: Option<Arc<File>>,
    #[allow(dead_code)]
    header: ColumnarHeader,
    pub column_index: Vec<ColumnIndexEntry>,
    pub row_map: RowMap,
    pub column_tags: Vec<ColumnTypeTag>,
    pub num_rows: usize,
    /// LRU cache for key blocks (used by find_row_by_key). Each entry is a
    /// ~16KB block of keys. Caching the last 4 blocks covers 8K rows — enough
    /// for sequential PK scans. Total memory: 4 × 16KB = 64KB (FIXED).
    key_block_cache: parking_lot::Mutex<KeyBlockCache>,
    /// 🚀 The flag byte and null bitmap of each column of a lazily loaded file
    /// (over 8 MiB), read by the first point read of that column and kept. A
    /// point read of a fixed column was three reads of the file — the flag,
    /// the null bit, the value — and the first two are the same bytes for
    /// every row. Kept per column actually read by a point query: a null
    /// bitmap is one bit per row, 1/64 of the column's values.
    column_heads: parking_lot::Mutex<Vec<Option<Arc<KeptHead>>>>,
    /// 🚀 0.18.8: the checked offset table of each TEXT / BLOB column, filled
    /// by the first read that needs it (see `text_layout`). One bit per row.
    text_layouts: parking_lot::Mutex<Vec<Option<Arc<TextLayout>>>>,
    /// 🔴 0.18.8: the file's checksum trailer, and which blocks were verified
    /// in this process. `None` for a file written before 0.18.8.
    checksums: Option<Checksums>,
    /// 🔴 0.18.8: why a read found the file damaged, by kind (see
    /// [`DamageKind`] and [`Self::note_damage`]). Read by the store at every
    /// write and at every segment snapshot: from then on the table takes no
    /// new rows, and a segment whose keys are damaged is dropped.
    damage_keys: std::sync::OnceLock<String>,
    damage_other: std::sync::OnceLock<String>,
}

/// 🔴 0.18.8: how a read found a segment file damaged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DamageKind {
    /// The keys of the row map. A row whose key cannot be read cannot be told
    /// from any other, so nothing may be answered from that segment: the
    /// store drops it, as if its file could not be opened, until the file is
    /// restored.
    Keys,
    /// Anything else — a column's bytes, the timestamps. The values affected
    /// read as NULL (an error where they would be written on) and the table
    /// takes no new rows; the rest of the segment is served.
    Other,
}

/// Process-wide count of segment files found damaged. The store looks at its
/// segments again whenever it moved (see `ColSegmentStore::segments_snapshot`),
/// and a statement that was reading while it moved fails instead of answering
/// from rows it could not place.
static DAMAGE_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn damage_epoch() -> u64 {
    DAMAGE_EPOCH.load(std::sync::atomic::Ordering::Acquire)
}

/// The checksum trailer of one segment file and what was verified in this
/// process. Per block: 0 not looked at, 1 what was written, 2 not.
struct Checksums {
    stored: Box<[u8]>,
    /// Where the checksummed data ends and the trailer starts.
    data_end: usize,
    /// 0 = not checked, 1 = what was written, 2 = not. One atomic byte per
    /// block, not a lock: a point read of a lazily loaded file looks here for
    /// every value it reads.
    states: Vec<std::sync::atomic::AtomicU8>,
    /// The blocks found not to be what was written, as found.
    bad: parking_lot::RwLock<Vec<BadBlock>>,
}

/// A block that is not what was written.
#[derive(Clone)]
struct BadBlock {
    block: usize,
    start: usize,
    end: usize,
    computed: u64,
    stored: u64,
}

impl BadBlock {
    fn describe(&self) -> String {
        format!(
            "block {} (bytes {}..{}) is not what was written: its checksum is {:016x}, the \
             file's trailer says {:016x}",
            self.block, self.start, self.end, self.computed, self.stored
        )
    }
}

impl Checksums {
    fn block_count(&self) -> usize {
        self.stored.len() / 8
    }

    /// What was found when block `block` was checked (it was, and it was bad).
    fn known_bad(&self, block: usize) -> BadBlock {
        self.bad
            .read()
            .iter()
            .find(|b| b.block == block)
            .cloned()
            .expect("a block marked bad is remembered with what was found")
    }

    fn block_range(&self, block: usize) -> (usize, usize) {
        (
            block * CHECKSUM_BLOCK,
            ((block + 1) * CHECKSUM_BLOCK).min(self.data_end),
        )
    }

    /// Verify every block that meets `start..end` and was not verified yet.
    /// `Err` names the first bad one. Blocks come from the loaded file, or
    /// from `file`; with neither at hand nothing is verified, and the read
    /// that asked reports why.
    fn verify(
        &self,
        file: Option<&File>,
        file_data: &[u8],
        start: usize,
        end: usize,
    ) -> std::result::Result<(), BadBlock> {
        // The common case first, in the caller: every block of a small read
        // was checked before. A point read of a lazily loaded file comes here
        // for every value.
        if self.all_good(start, end) {
            return Ok(());
        }
        self.check(None, file, file_data, start, end, true)
    }

    /// Whether every block that meets `start..end` was checked already and
    /// is what was written.
    #[inline]
    fn all_good(&self, start: usize, end: usize) -> bool {
        let end = end.min(self.data_end);
        if start >= end {
            return true;
        }
        let (first, last) = (start / CHECKSUM_BLOCK, (end - 1) / CHECKSUM_BLOCK);
        self.states[first..=last]
            .iter()
            .all(|state| state.load(Ordering::Acquire) == 1)
    }

    /// [`Self::verify`] without stopping at the first bad block, over a
    /// range whose bytes the caller has read already: `held` is the file
    /// from `held_start` on, and a block that lies whole in it is checked
    /// from it — no second read of the same bytes. Every block of
    /// `start..end` is checked and every bad one is remembered, so that
    /// [`Self::bad_ranges`] can tell which rows of a column are affected and
    /// which are not. `Err` still names the first.
    fn verify_held_through(
        &self,
        held: &[u8],
        held_start: usize,
        file: Option<&File>,
        start: usize,
        end: usize,
    ) -> std::result::Result<(), BadBlock> {
        self.check(Some((held, held_start)), file, &[], start, end, false)
    }

    /// Whether any block that meets `start..end` was never checked.
    fn unchecked_in(&self, start: usize, end: usize) -> bool {
        if start >= end.min(self.data_end) {
            return false;
        }
        let (first, last) = (start / CHECKSUM_BLOCK, (end - 1) / CHECKSUM_BLOCK);
        self.states[first..=last]
            .iter()
            .any(|state| state.load(Ordering::Acquire) == 0)
    }

    /// The byte ranges, in file order, of the blocks that meet `start..end`
    /// and are known not to be what was written.
    fn bad_ranges(&self, start: usize, end: usize) -> Vec<(usize, usize)> {
        let (first, last) = (start / CHECKSUM_BLOCK, (end - 1) / CHECKSUM_BLOCK);
        (first..=last)
            .filter(|&block| self.states[block].load(Ordering::Acquire) == 2)
            .map(|block| {
                let (block_start, block_end) = self.block_range(block);
                (block_start.max(start), block_end.min(end))
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn check(
        &self,
        held: Option<(&[u8], usize)>,
        file: Option<&File>,
        file_data: &[u8],
        start: usize,
        end: usize,
        stop_early: bool,
    ) -> std::result::Result<(), BadBlock> {
        let end = end.min(self.data_end);
        if start >= end {
            return Ok(());
        }
        let (first, last) = (start / CHECKSUM_BLOCK, (end - 1) / CHECKSUM_BLOCK);
        // Nothing to read: every block was checked before. No allocation on
        // this path — a point read of a lazily loaded file comes here for
        // every value.
        {
            let known = &self.states[first..=last];
            if known.iter().all(|state| state.load(Ordering::Acquire) == 1) {
                return Ok(());
            }
            if !known.iter().any(|state| state.load(Ordering::Acquire) == 0) {
                return match (first..=last)
                    .find(|&block| self.states[block].load(Ordering::Acquire) == 2)
                {
                    Some(block) => Err(self.known_bad(block)),
                    None => Ok(()),
                };
            }
        }
        let known: Vec<u8> = self.states[first..=last]
            .iter()
            .map(|state| state.load(Ordering::Acquire))
            .collect();
        let mut buf = vec![0u8; CHECKSUM_BLOCK];
        let mut verified: Vec<(usize, u8)> = Vec::new();
        let mut bad: Option<BadBlock> = None;
        let mut found: Vec<BadBlock> = Vec::new();
        // (With nothing to read the bytes from, what was checked so far is
        // kept and the rest is left unchecked — `unchecked_in` says so.)
        for (i, state) in known.into_iter().enumerate() {
            let block = first + i;
            if state == 2 {
                // Known to be bad: say so again, with what was found then.
                if bad.is_none() {
                    bad = Some(self.known_bad(block));
                }
                if stop_early {
                    break;
                }
                continue;
            }
            let state = match state {
                0 => {
                    let (block_start, block_end) = self.block_range(block);
                    // Whole in the bytes at hand (the range read may end
                    // inside this block: then it is read from the file).
                    let in_held = held.and_then(|(held, held_start)| {
                        let from = held.get(block_start.checked_sub(held_start)?..)?;
                        from.get(..block_end - block_start)
                    });
                    let bytes: &[u8] = if let Some(bytes) = in_held {
                        bytes
                    } else if !file_data.is_empty() {
                        &file_data[block_start..block_end]
                    } else {
                        let Some(file) = file else {
                            break;
                        };
                        let len = block_end - block_start;
                        if read_exact_at(file, &mut buf[..len], block_start as u64).is_err() {
                            break;
                        }
                        &buf[..len]
                    };
                    let computed = xxhash_rust::xxh3::xxh3_64_with_seed(bytes, block as u64);
                    let stored = u64::from_le_bytes(
                        self.stored[block * 8..block * 8 + 8]
                            .try_into()
                            .expect("a whole u64 per block"),
                    );
                    if computed == stored {
                        1
                    } else {
                        found.push(BadBlock {
                            block,
                            start: block_start,
                            end: block_end,
                            computed,
                            stored,
                        });
                        2
                    }
                }
                state => state,
            };
            verified.push((block, state));
            if !found.is_empty() && stop_early {
                break;
            }
        }
        // What was found goes down before a block says it is bad: a reader
        // that sees the state asks for the finding.
        self.bad.write().extend(found.iter().cloned());
        for (block, state) in verified {
            // Only a block still unchecked: another reader may have got
            // there first, with the same answer.
            let _ =
                self.states[block].compare_exchange(0, state, Ordering::AcqRel, Ordering::Acquire);
        }
        if !found.is_empty() && bad.is_none() {
            bad = found.first().cloned();
        }
        match bad {
            Some(bad) => Err(bad),
            None => Ok(()),
        }
    }
}

/// The flag byte and null bitmap of one column, as a point reader needs them:
/// inside the loaded file, or read once from a lazily loaded one. Starts with
/// the flag; for a vector column the dimension follows the bitmap.
pub(crate) enum ColumnHead<'a> {
    Loaded(&'a [u8]),
    Kept(Arc<KeptHead>),
}

/// A column head read from a lazily loaded file, with the ranges of it (into
/// `bytes`) that were found not to be what was written. 🔴 0.18.8: the null
/// bit of a row inside such a range is unknown — the row cannot be read,
/// and the rows outside it are not affected.
pub(crate) struct KeptHead {
    bytes: Vec<u8>,
    bad: Vec<(usize, usize)>,
}

/// Whether the byte range `at..at+len` meets any of `ranges`.
#[inline]
fn meets_any(ranges: &[(usize, usize)], at: usize, len: usize) -> bool {
    let end = at + len;
    // The ranges are sorted and do not overlap: the first that ends after
    // `at` is the only one that can meet it.
    ranges
        .iter()
        .find(|&&(_, range_end)| range_end > at)
        .is_some_and(|&(range_start, _)| range_start < end)
}

impl ColumnHead<'_> {
    #[inline]
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Loaded(bytes) => bytes,
            Self::Kept(kept) => &kept.bytes,
        }
    }

    #[inline]
    pub(crate) fn flag(&self) -> u8 {
        self.as_bytes()[0]
    }

    #[inline]
    pub(crate) fn is_null(&self, row_idx: usize) -> bool {
        (self.as_bytes()[1 + row_idx / 8] >> (row_idx % 8)) & 1 != 0
    }

    /// Whether row `row_idx` is NULL — `None` when its null bit is not what
    /// was written, and so the row cannot be read.
    #[inline]
    pub(crate) fn null_at(&self, row_idx: usize) -> Option<bool> {
        match self {
            Self::Loaded(_) => Some(self.is_null(row_idx)),
            Self::Kept(kept) => {
                if meets_any(&kept.bad, 1 + row_idx / 8, 1) {
                    None
                } else {
                    Some(self.is_null(row_idx))
                }
            }
        }
    }
}

/// Tiny LRU for key blocks (4 entries, 64KB total).
struct KeyBlockCache {
    entries: [(usize, Vec<u8>); 4], // (block_start_row, key bytes)
    next: usize,
}

impl KeyBlockCache {
    fn new() -> Self {
        Self {
            entries: [
                (0, Vec::new()),
                (0, Vec::new()),
                (0, Vec::new()),
                (0, Vec::new()),
            ],
            next: 0,
        }
    }

    fn get(&self, block_start: usize) -> Option<&[u8]> {
        for (start, data) in &self.entries {
            if *start == block_start && !data.is_empty() {
                return Some(data);
            }
        }
        None
    }

    fn put(&mut self, block_start: usize, data: Vec<u8>) {
        let slot = &mut self.entries[self.next];
        *slot = (block_start, data);
        self.next = (self.next + 1) % 4;
    }
}

/// What a bad block comes to at open: the file is not opened.
fn unopened(bad: &BadBlock) -> StorageError {
    StorageError::InvalidData(format!("{} — the file is not opened", bad.describe()))
}

fn verify_at_open(cs: &Checksums, file: &File, start: usize, end: usize) -> Result<()> {
    cs.verify(Some(file), &[], start, end)
        .map_err(|bad| unopened(&bad))
}

impl ColumnarSSTable {
    /// Unified read accessor: mmap slice when available (zero-copy), else heap Vec.
    #[inline]
    /// Release mmap pages from RSS (MADV_DONTNEED). Pages are re-faulted
    /// on next access. No-op for heap-backed segments.
    pub fn release_pages(&self) {
        #[cfg(unix)]
        if let Some(ref m) = self.mmap {
            unsafe {
                libc::madvise(m.as_ptr() as *mut _, m.len(), libc::MADV_DONTNEED);
            }
        }
        // 🔧 Windows: no madvise — the OS reclaims file-backed pages under
        // pressure on its own; this hint is an optimization only.
        #[cfg(not(unix))]
        let _ = &self.mmap;
    }

    /// Hint OS to read-ahead sequentially (MADV_SEQUENTIAL). Call before bulk
    /// sequential scans (compaction/merge) so the kernel prefetches pages,
    /// reducing page-fault stalls. No-op for heap-backed segments.
    pub fn advise_sequential(&self) {
        #[cfg(unix)]
        if let Some(ref m) = self.mmap {
            unsafe {
                libc::madvise(m.as_ptr() as *mut _, m.len(), libc::MADV_SEQUENTIAL);
            }
        }
        #[cfg(not(unix))]
        let _ = &self.mmap;
    }

    /// Check if a file is a columnar SSTable by reading its magic.
    pub fn is_columnar<P: AsRef<Path>>(path: P) -> bool {
        let path = path.as_ref();
        if let Ok(mut file) = OpenOptions::new().read(true).open(path) {
            if let Ok(metadata) = file.metadata() {
                let file_len = metadata.len();
                if file_len >= FOOTER_SIZE as u64
                    && file.seek(SeekFrom::End(-(FOOTER_SIZE as i64))).is_ok()
                {
                    let mut footer = [0u8; FOOTER_SIZE];
                    if file.read_exact(&mut footer).is_ok() {
                        let magic =
                            u32::from_le_bytes([footer[16], footer[17], footer[18], footer[19]]);
                        return magic == COLUMNAR_MAGIC;
                    }
                }
            }
        }
        false
    }

    /// Open a columnar SSTable file.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new().read(true).open(&path)?;
        let file_len = file.metadata()?.len();

        // Read footer
        if file_len < FOOTER_SIZE as u64 {
            return Err(StorageError::InvalidData(
                "File too small for columnar footer".into(),
            ));
        }
        file.seek(SeekFrom::End(-(FOOTER_SIZE as i64)))?;
        let mut footer_buf = [0u8; FOOTER_SIZE];
        file.read_exact(&mut footer_buf)?;

        let magic = u32::from_le_bytes([
            footer_buf[16],
            footer_buf[17],
            footer_buf[18],
            footer_buf[19],
        ]);
        if magic != COLUMNAR_MAGIC {
            return Err(StorageError::InvalidData("Not a columnar SSTable".into()));
        }
        let _column_index_offset = u64::from_le_bytes([
            footer_buf[0],
            footer_buf[1],
            footer_buf[2],
            footer_buf[3],
            footer_buf[4],
            footer_buf[5],
            footer_buf[6],
            footer_buf[7],
        ]);
        let row_map_offset = u64::from_le_bytes([
            footer_buf[8],
            footer_buf[9],
            footer_buf[10],
            footer_buf[11],
            footer_buf[12],
            footer_buf[13],
            footer_buf[14],
            footer_buf[15],
        ]);

        // 🔥 Memory strategy: NO mmap. On macOS, mmap pages are counted as RSS
        // and the OS doesn't reclaim them aggressively (MADV_DONTNEED is slow).
        // Instead, we load only the row_map metadata (keys + deleted bitmap)
        // into heap, and use seek+read for column data. This gives precise
        // control over memory: column data buffers are freed when the query
        // completes, and only the row_map (~16MB/2M rows for keys) stays
        // resident for fast binary search.
        //
        // 🚀 PERF + MEMORY BALANCE: segments ≤ 8MB are fully loaded into
        // file_data (pure pointer reads, zero syscalls). Segments > 8MB use
        // lazy-load (fence_keys + seek+read for column data). The 8MB threshold
        // balances speed (small/medium tables are fast) with memory (large
        // tables don't consume heap for their entire file_data). Auto-compaction
        // keeps segment count low, and ensure_file_data_loaded covers single-seg.
        let lazy_load = file_len > 8 * 1024 * 1024;
        let mmap: Option<Arc<Mmap>> = None;

        let mut file_data: Vec<u8> = Vec::new();

        if !lazy_load {
            file.seek(SeekFrom::Start(0))?;
            file_data = vec![0u8; file_len as usize];
            file.read_exact(&mut file_data)?;
        }

        // Read header.
        let header = if !file_data.is_empty() {
            ColumnarHeader::deserialize(&file_data[..HEADER_SIZE])?
        } else {
            file.seek(SeekFrom::Start(0))?;
            let mut hb = vec![0u8; HEADER_SIZE];
            file.read_exact(&mut hb)?;
            ColumnarHeader::deserialize(&hb)?
        };

        let num_columns = header.num_columns as usize;
        let num_rows = header.num_rows as usize;

        // 🔴 0.18.7: 头部和页脚里的数此前没有人看。列数超过头部放得下的、行号表落在文件
        // 外面的, 之后在切片上 panic（带着整个进程）; 列的类型标签不认识的, 被转成一个不存在
        // 的枚举值。现在都是"这个段打不开", 由打开它的那一方按打不开的段处理。
        if num_columns > MAX_COLUMNS {
            return Err(StorageError::InvalidData(format!(
                "the segment header describes {num_columns} columns; a header holds at most {MAX_COLUMNS}"
            )));
        }
        if let Some(column) =
            (0..num_columns).find(|&i| ColumnTypeTag::from_byte(header.column_tags[i]).is_none())
        {
            return Err(StorageError::InvalidData(format!(
                "column {column} of the segment has an unknown type tag {}",
                header.column_tags[column]
            )));
        }
        let column_index_end = (HEADER_SIZE + num_columns * COLUMN_INDEX_ENTRY_SIZE) as u64;
        let (_, keys_size, timestamps_size, deleted_len) = RowMap::compute_sizes(num_rows);
        let row_map_len = (keys_size + timestamps_size + deleted_len) as u64;
        let body_end = file_len - FOOTER_SIZE as u64;
        if column_index_end > body_end
            || row_map_offset < column_index_end
            || row_map_offset > body_end
            || row_map_len > body_end - row_map_offset
        {
            return Err(StorageError::InvalidData(format!(
                "the segment's column index or row map lies outside the file \
                 ({num_columns} columns, {num_rows} rows, {file_len} bytes)"
            )));
        }

        // 🔴 0.18.8: the checksum trailer follows the row map. Its length
        // follows from where the row map ends, so the file's length is tied
        // to the header's row count and the footer's row map offset: a file
        // that is not as long as its own header and footer say is not
        // opened. A file that says it has no trailer has to end right after
        // its row map — the flag byte lost in a file that has one turns the
        // trailer into unexplained bytes, not into an unchecked file.
        let row_map_end = row_map_offset + row_map_len;
        let checksums = if header.checksummed {
            let block_count = (row_map_end as usize).div_ceil(CHECKSUM_BLOCK);
            let expected = row_map_end as usize + block_count * 8 + FOOTER_SIZE;
            if file_len as usize != expected {
                return Err(StorageError::InvalidData(format!(
                    "the file is {file_len} bytes; with a checksum trailer for the {} bytes \
                     before it and its footer it is {expected} bytes",
                    row_map_end
                )));
            }
            let mut stored = vec![0u8; block_count * 8];
            file.seek(SeekFrom::Start(row_map_end))?;
            file.read_exact(&mut stored)?;
            Some(Checksums {
                stored: stored.into_boxed_slice(),
                data_end: row_map_end as usize,
                states: (0..block_count)
                    .map(|_| std::sync::atomic::AtomicU8::new(0))
                    .collect(),
                bad: parking_lot::RwLock::new(Vec::new()),
            })
        } else {
            if row_map_end != body_end {
                return Err(StorageError::InvalidData(format!(
                    "the file is {file_len} bytes and its row map ends at byte {row_map_end}: \
                     a file without a checksum trailer ends right after its row map"
                )));
            }
            None
        };
        if !file_data.is_empty() {
            // A file loaded whole is checked whole, here: a block that is not
            // what was written keeps the file from opening at all.
            if let Some(cs) = &checksums {
                if let Err(bad) = cs.verify(None, &file_data, 0, cs.data_end) {
                    return Err(unopened(&bad));
                }
            }
        } else if let Some(cs) = &checksums {
            // A lazily loaded file is checked as it is read; what open()
            // itself reads is checked here.
            let ci_end = column_index_end as usize;
            verify_at_open(cs, &file, 0, ci_end)?;
        }

        // Read column index.
        let ci_size = num_columns * COLUMN_INDEX_ENTRY_SIZE;
        let ci_start = HEADER_SIZE;
        let ci_buf = if !file_data.is_empty() {
            file_data[ci_start..ci_start + ci_size].to_vec()
        } else if let Some(ref m) = mmap {
            m[ci_start..ci_start + ci_size].to_vec()
        } else {
            let mut b = vec![0u8; ci_size];
            file.seek(SeekFrom::Start(ci_start as u64))?;
            file.read_exact(&mut b)?;
            b
        };
        let ci_data: &[u8] = &ci_buf;
        // 🔴 0.18.7: 列索引是文件头里唯一没有校验和覆盖、而每个读取器都直接信的
        // 部分。指向文件之外的条目（撕裂写、位翻转）此前在小文件上直接 panic
        // （`file_data[start..end]`）、在大文件上读失败。现在这样的条目换成空条目:
        // 那一列读出来是错误, 其余列照常可读。
        let column_index: Vec<ColumnIndexEntry> = (0..num_columns)
            .map(|i| {
                let off = i * COLUMN_INDEX_ENTRY_SIZE;
                let entry = ColumnIndexEntry {
                    offset: u64::from_le_bytes([
                        ci_data[off],
                        ci_data[off + 1],
                        ci_data[off + 2],
                        ci_data[off + 3],
                        ci_data[off + 4],
                        ci_data[off + 5],
                        ci_data[off + 6],
                        ci_data[off + 7],
                    ]),
                    size: u64::from_le_bytes([
                        ci_data[off + 8],
                        ci_data[off + 9],
                        ci_data[off + 10],
                        ci_data[off + 11],
                        ci_data[off + 12],
                        ci_data[off + 13],
                        ci_data[off + 14],
                        ci_data[off + 15],
                    ]),
                };
                let inside = entry
                    .offset
                    .checked_add(entry.size)
                    .is_some_and(|end| end <= file_len);
                if inside {
                    entry
                } else {
                    ColumnIndexEntry { offset: 0, size: 0 }
                }
            })
            .collect();

        // Row map: load ONLY sparse fence keys + deleted bitmap into heap.
        // Full keys are loaded lazily (load_full_keys) for scan paths only.
        // Memory: (num_rows/2048+1) × 8 bytes ≈ 8KB for 2M rows. FIXED.
        // Layout: [keys: u64×N][timestamps: u64×N][deleted: u8×ceil(N/8)]
        let (_rm_total, keys_size, timestamps_size, deleted_len) = RowMap::compute_sizes(num_rows);

        // Read deleted bitmap.
        let deleted_file_offset = row_map_offset + keys_size as u64 + timestamps_size as u64;
        let del_bmp = if !file_data.is_empty() {
            RowMap::extract_deleted_bitmap(
                &file_data[..],
                deleted_file_offset as usize,
                deleted_len,
            )
        } else {
            if let Some(cs) = &checksums {
                verify_at_open(
                    cs,
                    &file,
                    deleted_file_offset as usize,
                    deleted_file_offset as usize + deleted_len,
                )?;
            }
            let mut del_raw = vec![0u8; deleted_len];
            file.seek(SeekFrom::Start(deleted_file_offset))?;
            file.read_exact(&mut del_raw)?;
            if del_raw.iter().any(|&b| b != 0) {
                Some(del_raw.into_boxed_slice())
            } else {
                None
            }
        };

        // Build sparse fence keys: at most MAX_FENCE_KEYS entries (8KB ceiling).
        let interval = RowMap::compute_fence_interval(num_rows);
        let fence_count = num_rows / interval + 1;
        let mut fence_keys = Vec::with_capacity(fence_count.min(MAX_FENCE_KEYS + 1));
        if !file_data.is_empty() {
            let keys_start = row_map_offset as usize;
            for i in (0..num_rows).step_by(interval) {
                let off = keys_start + i * 8;
                if off + 8 <= file_data.len() {
                    fence_keys.push(u64::from_le_bytes([
                        file_data[off],
                        file_data[off + 1],
                        file_data[off + 2],
                        file_data[off + 3],
                        file_data[off + 4],
                        file_data[off + 5],
                        file_data[off + 6],
                        file_data[off + 7],
                    ]));
                }
            }
        } else {
            let mut buf = [0u8; 8];
            for i in (0..num_rows).step_by(interval) {
                let off = row_map_offset + (i * 8) as u64;
                if let Some(cs) = &checksums {
                    verify_at_open(cs, &file, off as usize, off as usize + 8)?;
                }
                file.seek(SeekFrom::Start(off))?;
                file.read_exact(&mut buf)?;
                fence_keys.push(u64::from_le_bytes(buf));
            }
        }

        let row_map = RowMap {
            num_rows,
            fence_keys,
            fence_interval: interval,
            keys_file_offset: row_map_offset,
            keys_data: std::sync::OnceLock::new(),
            timestamps_file_offset: row_map_offset + keys_size as u64,
            timestamps_data: std::sync::OnceLock::new(),
            deleted_offset: keys_size + timestamps_size,
            deleted_len,
            deleted_bitmap: del_bmp,
        };

        let column_tags: Vec<ColumnTypeTag> = header.column_tags[..num_columns]
            .iter()
            .map(|&t| ColumnTypeTag::from_byte(t).expect("validated when the header was read"))
            .collect();

        // Cache the file handle for column data reads (seek+read on demand).
        let file = if file_data.is_empty() && mmap.is_none() {
            std::fs::File::open(&path).ok().map(Arc::new)
        } else {
            None
        };

        Ok(Self {
            path,
            file_data: if file_data.is_empty() {
                FileData::default()
            } else {
                FileData::loaded(file_data)
            },
            mmap,
            file,
            header,
            column_index,
            row_map,
            column_tags,
            num_rows,
            key_block_cache: parking_lot::Mutex::new(KeyBlockCache::new()),
            column_heads: parking_lot::Mutex::new(vec![None; num_columns]),
            text_layouts: parking_lot::Mutex::new(vec![None; num_columns]),
            checksums,
            damage_keys: std::sync::OnceLock::new(),
            damage_other: std::sync::OnceLock::new(),
        })
    }

    /// Load all timestamps from the file into the RowMap's lazy buffer.
    /// Called by the merge cursor before reading timestamps. This is the
    /// only time timestamps are read from disk — normal query paths never
    /// touch them, saving 16MB/2M rows of heap.
    pub fn load_all_timestamps(&self) -> Result<()> {
        if self.row_map.timestamps_data.get().is_some() {
            return Ok(()); // already loaded
        }
        let ts_size = self.num_rows * 8;
        let mut buf = vec![0u8; ts_size];
        self.read_raw(self.row_map.timestamps_file_offset as usize, &mut buf)?;
        // `OnceLock::set` 是原子的: 同时走到这里的几个线程只有一份被发布, 其余的
        // `set` 返回 Err, 自己那份随返回值丢掉 —— 没有读者见过它。
        let _ = self.row_map.timestamps_data.set(buf.into_boxed_slice());
        Ok(())
    }

    /// Load full keys array from disk into the RowMap. Required before calling
    /// row_map.key(i) for scan paths (index build, merge). Point queries don't
    /// need this — they use find_row_by_key (sparse fence index).
    /// 🚀 Eagerly load file_data for lazy-load segments (file > threshold).
    /// Called when a segment is the only one (post-compaction) so that point
    /// queries and indexed lookups get pure pointer reads instead of seek+read.
    ///
    /// Diagnostic: heap bytes resident in this SSTable's caches.
    /// Returns (file_data, keys_data, fence_keys). #[doc(hidden)]-level helper
    /// for memory-budget benchmarks; not part of the stable API.
    pub fn debug_resident_bytes(&self) -> (usize, usize, usize) {
        let keys = self.row_map.keys_data.get().map(|d| d.len()).unwrap_or(0);
        let fence = self.row_map.fence_keys.len() * 8;
        (self.file_data.len(), keys, fence)
    }

    /// Like [`Self::ensure_file_data_loaded`], but skips loading when the
    /// file exceeds `max_bytes`. The caller's memory budget decides whether
    /// the single-segment pointer-read fast path is affordable; oversized
    /// segments stay on the lazy seek+read path (bounded RSS, slightly
    /// slower scans). Returns true when file_data is resident after the call.
    /// Whether the whole-file in-heap buffer is resident (diagnostics and
    /// tests: the memory contract is that segments >8MiB stay lazy).
    pub fn file_data_resident(&self) -> bool {
        !self.file_data.is_empty()
    }

    pub fn ensure_file_data_loaded_within(&self, max_bytes: usize) -> bool {
        if !self.file_data.is_empty() {
            return true;
        }
        let file_len = match &self.file {
            Some(f) => f.metadata().map(|m| m.len()).unwrap_or(0),
            None => 0,
        };
        if file_len == 0 || file_len > max_bytes as u64 {
            return false;
        }
        self.ensure_file_data_loaded().is_ok() && !self.file_data.is_empty()
    }

    pub fn ensure_file_data_loaded(&self) -> Result<()> {
        if !self.file_data.is_empty() {
            return Ok(()); // Already loaded (small file or previously called).
        }
        let file_len = match &self.file {
            Some(f) => f.metadata().map(|m| m.len() as usize).unwrap_or(0),
            None => 0,
        };
        if file_len == 0 {
            return Ok(());
        }
        let mut buf = vec![0u8; file_len];

        let ok = match &self.file {
            Some(f) => read_exact_at(f, &mut buf, 0).is_ok(),
            None => false,
        };
        if !ok {
            return Ok(());
        }
        // 🔴 0.18.8: a file is only ever resident with every block verified —
        // the reads that slice `file_data` directly rely on it. One bad block
        // keeps it on the lazily checked path.
        if let Some(cs) = &self.checksums {
            if let Err(bad) = cs.verify(None, &buf, 0, cs.data_end) {
                let what = bad.describe();
                let kind = if bad.start >= self.row_map.keys_file_offset as usize {
                    DamageKind::Keys
                } else {
                    DamageKind::Other
                };
                self.note_damage(kind, what.clone());
                return Err(StorageError::Corruption(what));
            }
        }
        // 🔴 原子发布（同 `load_full_keys`）: 同时走到这里的几个线程只有一份被发布, 其余的
        // `set` 返回 Err, 自己那份随返回值丢掉 —— 没有读者见过它。此前是 `unsafe` 指针写的
        // "再查一次、然后写": 两次之间没有原子性, 两个线程同时写入时后写的先 drop 掉先写
        // 的那份（别的线程正读着它）, 或者读到写了一半的字段、把陈旧字节当成缓冲去释放。
        let _ = self.file_data.0.set(buf);
        Ok(())
    }

    pub fn load_full_keys(&self) -> Result<()> {
        if self.row_map.keys_data.get().is_some() {
            return Ok(());
        }
        let keys_size = self.num_rows * 8;
        let mut buf = vec![0u8; keys_size];
        self.read_raw(self.row_map.keys_file_offset as usize, &mut buf)?;
        // 同 `load_all_timestamps`: 原子发布, 输的一方丢掉自己那份。此前这里是
        // `unsafe` 指针写的"再查一次、然后写" —— 两次之间没有原子性。
        let _ = self.row_map.keys_data.set(SegData::Owned(buf));
        Ok(())
    }

    /// The segment's LARGEST composite key without loading the full keys
    /// array. Keys are stored sorted (the binary-search invariant every point
    /// lookup already relies on), so the last 8 bytes of the keys region are
    /// the maximum — one tiny read instead of an O(N) load. Used by reopen's
    /// next_row_id recovery: full-key loading there was the dominant cost of
    /// cold-boot on large tables (378ms on a 100K-row edge DB).
    pub fn last_key_hint(&self) -> Option<u64> {
        if self.num_rows == 0 {
            return None;
        }
        if let Some(k) = self.row_map.key_opt(self.num_rows - 1) {
            return Some(k);
        }
        let mut buf = [0u8; 8];
        let off = self.row_map.keys_file_offset as usize + (self.num_rows - 1) * 8;
        self.read_raw(off, &mut buf).ok()?;
        Some(u64::from_le_bytes(buf))
    }

    /// Find a row by composite key using the sparse fence index.
    /// 1. Binary search fence_keys (in-memory) → find block [start, end)
    /// 2. Read that block's keys from disk (≤16KB)
    /// 3. Binary search within the block
    /// Returns Some(row_idx) if found, None if not.
    /// This is the O(1)-memory point query path — no full keys loaded.
    pub fn find_row_by_key(&self, key: u64) -> Option<usize> {
        self.try_find_row_by_key(key).unwrap_or(None)
    }

    /// [`Self::find_row_by_key`] for a caller that must not take "the key
    /// block cannot be read" for "no such row" — a primary-key check before
    /// an INSERT above all. 🔴 0.18.8.
    pub fn try_find_row_by_key(&self, key: u64) -> Result<Option<usize>> {
        // Step 1: fence binary search (in-memory, O(log N/FENCE)).
        let Some((block_start, block_end)) = self.row_map.find_fence_range(key) else {
            return Ok(None);
        };
        let block_len = block_end - block_start;

        // Step 2 + 3: fetch the key block, then binary-search it.
        //
        // 🔑 PERF: on a cache hit, run the binary search *under the lock*
        // (lock is never contended — this is the only user). This avoids
        // cloning up to 16KB of key data per point query. The old code did
        // `cached.to_vec()` (16KB alloc + memcpy) on every single cache hit.
        //
        // On a cache miss, we read from mmap/file into a fresh Vec, move it
        // into the cache, then search the same buffer (one read, zero copies).
        let cache = self.key_block_cache.lock();
        if let Some(buf) = cache.get(block_start) {
            return Ok(Self::binary_search_key_block(
                buf,
                block_start,
                block_len,
                key,
            ));
        }
        drop(cache);

        // Cache miss. For mmap-backed SSTables (the common case), the mmap IS
        // the cache — the OS page cache keeps the key block hot across queries.
        // Binary-search the mmap directly: zero alloc, zero memcpy, zero clone.
        // The KeyBlockCache below only helps non-mmap (file-seek) reads.
        if !self.file_data.is_empty() {
            let offset = self.row_map.keys_file_offset as usize + block_start * 8;
            let end = offset + block_len * 8;
            if end <= self.file_data.len() {
                return Ok(Self::binary_search_key_block(
                    &self.file_data[offset..end],
                    block_start,
                    block_len,
                    key,
                ));
            }
        }

        // Non-mmap path: read into a Vec, cache, then search.
        let mut buf = vec![0u8; block_len * 8];
        let offset = self.row_map.keys_file_offset as usize + block_start * 8;
        self.read_raw(offset, &mut buf)?;
        // Insert into cache (moved — no clone), then search. The cache holds
        // a clone so our local `buf` stays valid for the search below.
        self.key_block_cache.lock().put(block_start, buf.clone());
        Ok(Self::binary_search_key_block(
            &buf,
            block_start,
            block_len,
            key,
        ))
    }

    /// Binary search a sorted key block for `key`. Each key is 8 bytes LE.
    /// Returns the absolute row index (block_start + mid) on match.
    #[inline]
    fn binary_search_key_block(
        buf: &[u8],
        block_start: usize,
        block_len: usize,
        key: u64,
    ) -> Option<usize> {
        let mut lo = 0usize;
        let mut hi = block_len;
        while lo < hi {
            let mid = (lo + hi) / 2;
            let off = mid * 8;
            let k = u64::from_le_bytes([
                buf[off],
                buf[off + 1],
                buf[off + 2],
                buf[off + 3],
                buf[off + 4],
                buf[off + 5],
                buf[off + 6],
                buf[off + 7],
            ]);
            if k < key {
                lo = mid + 1;
            } else if k > key {
                hi = mid;
            } else {
                return Some(block_start + mid);
            }
        }
        None
    }

    /// A column's payload without its flag byte, decompressed if the flag says
    /// so. A payload that is not what its flag byte says — compressed bytes
    /// that do not decompress, a paged block with fewer bytes than its page
    /// table promises, an encoded column shorter than its own null bitmap, a
    /// flag nobody writes — is an error. 🔴 0.18.7: 此前这几种都把字节原样交出去,
    /// 压缩后的字节就被当成了值。
    fn decompress_payload<'a>(&self, data: &'a [u8]) -> Result<std::borrow::Cow<'a, [u8]>> {
        use std::borrow::Cow;
        fn undecodable(flag: u8, how: &str, e: impl std::fmt::Display) -> StorageError {
            StorageError::Corruption(format!(
                "its bytes are flagged {flag} ({how}) but do not decode: {e}"
            ))
        }
        let Some((&flag, body)) = data.split_first() else {
            return Err(StorageError::InvalidData("Empty segment".into()));
        };
        Ok(match flag {
            0 => Cow::Borrowed(body),
            1 => Cow::Owned(
                snap::raw::Decoder::new()
                    .decompress_vec(body)
                    .map_err(|e| undecodable(flag, "Snappy", e))?,
            ),
            2 => Cow::Owned(zstd::decode_all(body).map_err(|e| undecodable(flag, "zstd", e))?),
            3 => Cow::Owned(Self::decompress_paged(data)?),
            4..=6 => {
                // 🚀 Timestamp delta-of-delta (4) / Float XOR (5) / Integer
                // delta+varint (6): [flag][null_bitmap][encoded]
                let null_bytes = self.num_rows.div_ceil(8);
                let (bitmap, encoded) = data
                    .get(1..)
                    .and_then(|rest| rest.split_at_checked(null_bytes))
                    .ok_or_else(|| {
                        StorageError::InvalidData(format!(
                            "it holds {} bytes after the flag, fewer than the null bitmap of its {} rows",
                            data.len() - 1,
                            self.num_rows
                        ))
                    })?;
                let vals = match flag {
                    4 => i64_slice_to_bytes(&crate::storage::columnar::gorilla::decode_timestamps(
                        encoded,
                        self.num_rows,
                    )),
                    5 => f64_slice_to_bytes(&crate::storage::columnar::gorilla::decode_floats(
                        encoded,
                        self.num_rows,
                    )),
                    _ => i64_slice_to_bytes(&crate::storage::columnar::gorilla::decode_integers(
                        encoded,
                        self.num_rows,
                    )),
                };
                let mut out = Vec::with_capacity(bitmap.len() + vals.len());
                out.extend_from_slice(bitmap);
                out.extend_from_slice(&vals);
                Cow::Owned(out)
            }
            _ => {
                return Err(StorageError::InvalidData(format!(
                    "its bytes carry compression flag {flag}, which no writer emits"
                )))
            }
        })
    }

    /// Decompress page-level zstd data — `[flag=3][page_count: u32][page sizes:
    /// u32 × count][pages…]` — and concatenate the pages. A block with fewer
    /// bytes than its page table promises, or a page that does not decompress,
    /// is an error.
    fn decompress_paged(data: &[u8]) -> Result<Vec<u8>> {
        let short = || {
            StorageError::InvalidData(format!(
                "it is a paged block of {} bytes, fewer than its page table needs",
                data.len()
            ))
        };
        let count = data.get(1..5).ok_or_else(short)?;
        let page_count = u32::from_le_bytes([count[0], count[1], count[2], count[3]]) as usize;
        let sizes_end = 5 + page_count * 4;
        let sizes = data.get(5..sizes_end).ok_or_else(short)?;
        let mut result = Vec::new();
        let mut offset = sizes_end;
        for size in sizes.chunks_exact(4) {
            let psize = u32::from_le_bytes([size[0], size[1], size[2], size[3]]) as usize;
            let page = data.get(offset..offset + psize).ok_or_else(short)?;
            let decompressed = zstd::decode_all(page).map_err(|e| {
                StorageError::Corruption(format!(
                    "it is a paged zstd block but a page does not decode: {e}"
                ))
            })?;
            result.extend_from_slice(&decompressed);
            offset += psize;
        }
        Ok(result)
    }

    /// [`Self::decompress_paged`] for a reader that takes what it can: `bad`
    /// lists, into `data`, the ranges that are not what was written. A page
    /// whose bytes lie in such a range is not decoded — what it would hold is
    /// not to be known — and its stretch of the payload comes back in the
    /// second element; every other page decodes as usual. The page table
    /// itself in such a range is another matter: nothing says then where the
    /// pages are. Nor does anything say how long the last page is, except
    /// `expected_len` — the length the column's rows need.
    fn decompress_paged_in_parts(
        data: &[u8],
        bad: &[(usize, usize)],
        expected_len: Option<usize>,
    ) -> Result<(Vec<u8>, Vec<(usize, usize)>)> {
        let short = || {
            StorageError::InvalidData(format!(
                "it is a paged block of {} bytes, fewer than its page table needs",
                data.len()
            ))
        };
        let count = data.get(1..5).ok_or_else(short)?;
        let page_count = u32::from_le_bytes([count[0], count[1], count[2], count[3]]) as usize;
        let sizes_end = 5 + page_count * 4;
        let sizes = data.get(5..sizes_end).ok_or_else(short)?;
        if bad.iter().any(|&(a, b)| a < sizes_end && b > 0) {
            return Err(StorageError::Corruption(
                "its page table is not what was written".into(),
            ));
        }
        let mut result = Vec::new();
        let mut not_written = Vec::new();
        let mut offset = sizes_end;
        for (page_no, size) in sizes.chunks_exact(4).enumerate() {
            let psize = u32::from_le_bytes([size[0], size[1], size[2], size[3]]) as usize;
            let page = data.get(offset..offset + psize).ok_or_else(short)?;
            if bad.iter().any(|&(a, b)| a < offset + psize && b > offset) {
                // Every page but the last holds the writer's page size; what
                // is left of the column is the last one's.
                let len = if page_no + 1 < page_count {
                    PAGED_PAGE_TARGET
                } else {
                    match expected_len {
                        Some(total) if total > result.len() => total - result.len(),
                        _ => {
                            return Err(StorageError::Corruption(
                                "its last page is not what was written, and nothing says how \
                                 long it is"
                                    .into(),
                            ))
                        }
                    }
                };
                not_written.push((result.len(), result.len() + len));
                result.resize(result.len() + len, 0);
            } else {
                let decompressed = zstd::decode_all(page).map_err(|e| {
                    StorageError::Corruption(format!(
                        "it is a paged zstd block but page {page_no} does not decode: {e}"
                    ))
                })?;
                if page_no + 1 < page_count && decompressed.len() != PAGED_PAGE_TARGET {
                    return Err(StorageError::Corruption(format!(
                        "its pages are not {PAGED_PAGE_TARGET} bytes each, so the length of a \
                         page that is not what was written is not to be known"
                    )));
                }
                result.extend_from_slice(&decompressed);
            }
            offset += psize;
        }
        Ok((result, not_written))
    }

    /// The flag byte and null bitmap of column `col_idx` (and, for a vector
    /// column, its dimension), inside the column's own entry. From the loaded
    /// file, or read once and kept — see `column_heads`.
    pub(crate) fn column_head(&self, col_idx: usize) -> Result<ColumnHead<'_>> {
        let entry = self
            .column_index
            .get(col_idx)
            .ok_or_else(|| StorageError::InvalidData("column out of range".into()))?;
        let seg_start = entry.offset as usize;
        let seg_end = seg_start + entry.size as usize;
        let null_bytes = self.num_rows.div_ceil(8);
        let is_vector = matches!(self.column_tags.get(col_idx), Some(ColumnTypeTag::Vector));
        let len = 1 + null_bytes + if is_vector { 2 } else { 0 };
        if seg_start + len > seg_end {
            return Err(self.column_too_short(col_idx));
        }
        if !self.file_data.is_empty() {
            return Ok(ColumnHead::Loaded(
                &self.file_data[seg_start..seg_start + len],
            ));
        }
        if let Some(kept) = self
            .column_heads
            .lock()
            .get(col_idx)
            .and_then(|h| h.clone())
        {
            return Ok(ColumnHead::Kept(kept));
        }
        // Read without the lock: a concurrent reader of the same column does
        // the same read once; whoever is second keeps the first one's bytes.
        // 🔴 0.18.8: checked block by block. A bad block takes the rows whose
        // null bits lie in it, not the whole column; the flag byte is another
        // matter — nothing says what the column is when it is not what was
        // written.
        let (buf, mut bad) = self
            .read_raw_partial(seg_start, len)
            .map_err(|_| self.column_too_short(col_idx))?;
        // (The ranges are clipped to the column's entry, so the one holding
        // the flag byte starts exactly there.)
        if bad.iter().any(|&(range_start, _)| range_start == seg_start) {
            return Err(StorageError::Corruption(format!(
                "column {col_idx}: the byte that says how it is stored is not what was written"
            )));
        }
        let compressed = buf[0] != 0;
        for (start, end) in bad.iter_mut() {
            *start -= seg_start;
            *end -= seg_start;
        }
        if compressed {
            // Compressed: the point readers do not read this column by
            // offset, so there is nothing to keep.
            return Ok(ColumnHead::Kept(Arc::new(KeptHead { bytes: buf, bad })));
        }
        let mut heads = self.column_heads.lock();
        let kept = match heads.get_mut(col_idx) {
            Some(slot) => slot
                .get_or_insert(Arc::new(KeptHead {
                    bytes: buf,
                    bad: bad.clone(),
                }))
                .clone(),
            None => Arc::new(KeptHead { bytes: buf, bad }),
        };
        Ok(ColumnHead::Kept(kept))
    }

    /// 🔴 0.18.8: remember why this file is not what it was written as —
    /// text offsets that do not line up, a block whose checksum does not
    /// match. The first reason wins. The values that read as unreadable stay
    /// NULL for a SELECT; the store asks for this before every write and
    /// refuses, so nothing is written over data that cannot be read. Stays
    /// for the life of this handle; restoring the file and reopening is what
    /// clears it.
    pub(crate) fn note_damage(&self, kind: DamageKind, what: impl Into<String>) {
        let slot = match kind {
            DamageKind::Keys => &self.damage_keys,
            DamageKind::Other => &self.damage_other,
        };
        if slot.set(what.into()).is_ok() {
            DAMAGE_EPOCH.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
    }

    /// 0.18.8: why a read found this file damaged, if one did — the row map's
    /// keys first, they are the worse of the two.
    pub fn damage_reason(&self) -> Option<&str> {
        self.damage_keys
            .get()
            .or_else(|| self.damage_other.get())
            .map(String::as_str)
    }

    /// 0.18.8: a read found the row map's keys damaged: nothing can be
    /// answered from this segment (see [`DamageKind::Keys`]).
    pub fn keys_damaged(&self) -> bool {
        self.damage_keys.get().is_some()
    }

    /// 0.18.8: whether the file carries a checksum trailer. A file written
    /// before 0.18.8 does not: nothing checks that it is what was written.
    pub fn has_checksums(&self) -> bool {
        self.checksums.is_some()
    }

    /// 0.18.8: check every block of the file against its checksum — what
    /// `doctor()` does when asked to, since it reads the whole file. A file
    /// without a trailer returns `Ok(0)`. A block that is not what was
    /// written is noted like one a read finds (the table takes no new rows;
    /// one whose keys are damaged is dropped) and named in the error.
    pub fn verify_checksums(&self) -> Result<usize> {
        let Some(cs) = &self.checksums else {
            return Ok(0);
        };
        match cs.verify(self.file.as_deref(), &self.file_data, 0, cs.data_end) {
            Ok(()) => Ok(cs.block_count()),
            Err(bad) => {
                let what = bad.describe();
                let kind = if bad.start >= self.row_map.keys_file_offset as usize {
                    DamageKind::Keys
                } else {
                    DamageKind::Other
                };
                self.note_damage(kind, what.clone());
                Err(StorageError::Corruption(what))
            }
        }
    }

    /// Bytes held by the kept column heads (see `column_heads`). Counted with
    /// the segment's decoded columns against the cache budget.
    pub(crate) fn column_head_bytes(&self) -> usize {
        self.column_heads
            .lock()
            .iter()
            .flatten()
            .map(|head| head.bytes.len() + head.bad.len() * 16)
            .sum()
    }

    /// Drop the kept column heads; the next point read of a column reads its
    /// head again (one read).
    pub(crate) fn clear_column_heads(&self) {
        for head in self.column_heads.lock().iter_mut() {
            *head = None;
        }
    }

    /// Read a single fixed-width column value at a specific row index WITHOUT
    /// decoding the entire column segment. This is the O(1) point-read path —
    /// it seeks directly to the row's byte offset and reads 8 bytes. Avoids the
    /// O(N) full-column decode of read_fixed_i64 (which reads + decompresses
    /// the entire column segment, ~16MB for 2M rows).
    ///
    /// Returns Ok(None) for NULL values, Ok(Some(value)) for non-NULL.
    pub fn read_fixed_i64_at(&self, col_idx: usize, row_idx: usize) -> Result<Option<i64>> {
        let entry = &self.column_index[col_idx];
        let null_bytes = self.num_rows.div_ceil(8);
        // 🔑 Determine element size: Bool is 1 byte, others are 8 bytes.
        // Without this, Bool columns read 8 bytes per row (garbage).
        let col_tag = self.column_tags.get(col_idx).copied();
        let elem_size = col_tag.map(|t| t.fixed_size()).unwrap_or(8);

        // Segment layout: [flag:1B][null_bitmap:null_bytes][data:num_rows*elem_size]
        // returns the decompressed payload. For uncompressed data, the payload
        // is [data after flag]. We need to read the raw segment to access by
        // offset.
        //
        // Strategy: read just the bytes we need via seek+read (bypasses
        // decompression for uncompressed segments, which is the common case).
        let seg_start = entry.offset as usize;
        let seg_end = seg_start + entry.size as usize;

        // The flag byte and the null bitmap come together (kept for a lazily
        // loaded file): one read per column, not two per value.
        let head = self.column_head(col_idx)?;
        let flag = head.flag();

        // 🔑 BUG FIX: 任何压缩格式（flag ≥ 1）的 segment 不能做 O(1) 字节读。
        // 旧代码把 file_data 检查放在 flag 检查之前，导致 compact 模式（flag=3）
        // 的 segment 被当作 flag=0 直接按字节读 → 静默返回压缩字节的垃圾值。
        // 现在在所有字节偏移计算之前就检查 flag，压缩 segment 一律 fallback
        // 到全列解码 + col_cache（首次 ~ms，后续命中零开销）。
        if flag >= 1 {
            return Err(StorageError::InvalidData(
                "compressed segment — use full-column decode".into(),
            ));
        }

        // flag=0: uncompressed — safe to do O(1) byte reads.
        // Data starts after the flag byte.
        let data_start = seg_start + 1;
        // Null bitmap: data_start .. data_start + null_bytes
        // Values: data_start + null_bytes .. end
        let null_offset = data_start + row_idx / 8;
        let value_offset = data_start + null_bytes + row_idx * elem_size;
        // 🔴 0.18.7: 只在本列自己的条目里读。短了一截的列此前读的是邻列的字节 —— 值是
        // 错的, 不报错; 条目落在文件末尾时是 panic。
        if null_offset >= seg_end || value_offset + elem_size > seg_end {
            return Err(self.column_too_short(col_idx));
        }

        match head.null_at(row_idx) {
            // 0.18.8: a null bit that is not what was written cannot say NULL.
            None => return Err(self.cell_not_written(col_idx, row_idx, "its null bit")),
            Some(true) => return Ok(None), // NULL
            Some(false) => {}
        }

        // Read the value (elem_size bytes for Bool, 8 for Integer/Float/Timestamp).
        // flag=0 (uncompressed) guaranteed by the early return above.
        let val = if elem_size == 1 {
            // Bool: read 1 byte (0=false, 1=true).
            let b = if !self.file_data.is_empty() {
                self.file_data.get(value_offset).copied().unwrap_or(0)
            } else {
                let mut buf = [0u8; 1];
                self.read_raw(value_offset, &mut buf)?;
                buf[0]
            };
            b as i64
        } else if !self.file_data.is_empty() {
            let s = &self.file_data[value_offset..value_offset + 8];
            i64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]])
        } else {
            let mut buf = [0u8; 8];
            self.read_raw(value_offset, &mut buf)?;
            i64::from_le_bytes(buf)
        };

        Ok(Some(val))
    }

    /// The error for a cell whose bytes are not what was written.
    fn cell_not_written(&self, col_idx: usize, row_idx: usize, what: &str) -> StorageError {
        StorageError::Corruption(format!(
            "column {col_idx}, row {row_idx}: {what} is not what was written"
        ))
    }

    /// The error for a column whose entry cannot hold what the segment's rows
    /// need. The bytes after the entry belong to the next column.
    fn column_too_short(&self, col_idx: usize) -> StorageError {
        let entry = &self.column_index[col_idx];
        StorageError::InvalidData(format!(
            "column {col_idx} holds {} bytes, fewer than its {} rows need",
            entry.size, self.num_rows
        ))
    }

    /// Read raw bytes from the file at an absolute offset. Uses the cached file
    /// handle (no File::open per call).
    /// 🔴 0.18.8: check that the blocks a read of `len` bytes at `offset`
    /// is about to use are what was written — each block once per process.
    /// A block that is not is remembered with the damage it does: the row
    /// map's keys are the worse kind (see [`DamageKind`]) — and the read
    /// fails. Files written before 0.18.8 have no trailer: nothing to check.
    fn verify(&self, offset: usize, len: usize) -> Result<()> {
        let Some(cs) = &self.checksums else {
            return Ok(());
        };
        match cs.verify(self.file.as_deref(), &self.file_data, offset, offset + len) {
            Ok(()) => Ok(()),
            Err(bad) => {
                self.note_bad(&bad, offset);
                Err(StorageError::Corruption(bad.describe()))
            }
        }
    }

    /// 🔴 0.18.8: [`Self::read_raw`] for a reader that can do something with
    /// the parts of a range that are what was written — a whole-column read
    /// of an uncompressed column. Every block of `offset..offset+len` is
    /// checked, none stops the rest; the bytes come back with the ranges
    /// among them (absolute, in file order) that are not what was written,
    /// and the first of those is noted as damage. A file that is resident or
    /// carries no trailer has no such ranges.
    pub(crate) fn read_raw_partial(
        &self,
        offset: usize,
        len: usize,
    ) -> Result<(Vec<u8>, Vec<(usize, usize)>)> {
        let outside =
            || StorageError::InvalidData(format!("read_raw out of bounds: {offset}+{len}"));
        if !self.file_data.is_empty() {
            let end = offset.checked_add(len).ok_or_else(outside)?;
            let bytes = self
                .file_data
                .get(offset..end)
                .ok_or_else(outside)?
                .to_vec();
            return Ok((bytes, Vec::new()));
        }
        let mut buf = vec![0u8; len];
        let opened;
        let file: &File = match self.file.as_deref() {
            Some(file) => file,
            None => {
                opened = std::fs::File::open(&self.path)?;
                &opened
            }
        };
        read_exact_at(file, &mut buf, offset as u64)?;
        let bad = match &self.checksums {
            Some(cs) => match cs.verify_held_through(
                &buf,
                offset,
                self.file.as_deref(),
                offset,
                offset + len,
            ) {
                Ok(()) if !cs.unchecked_in(offset, offset + len) => Vec::new(),
                Ok(()) => {
                    // Checked as far as the bytes could be read — no further.
                    return Err(StorageError::InvalidData(format!(
                        "bytes {offset}..{} could not all be checked against their checksums",
                        offset + len
                    )));
                }
                Err(first) => {
                    self.note_bad(&first, offset);
                    cs.bad_ranges(offset, offset + len)
                }
            },
            None => Vec::new(),
        };
        Ok((buf, bad))
    }

    /// Note a block that is not what was written: the row map's keys are the
    /// worse kind (see [`DamageKind`]).
    fn note_bad(&self, bad: &BadBlock, offset: usize) {
        let kind = if offset >= self.row_map.keys_file_offset as usize {
            DamageKind::Keys
        } else {
            DamageKind::Other
        };
        let what = bad.describe();
        self.note_damage(kind, what.clone());
    }

    pub(crate) fn read_raw(&self, offset: usize, buf: &mut [u8]) -> Result<()> {
        if !self.file_data.is_empty() {
            // Verified whole before it was loaded (see `open` and
            // `ensure_file_data_loaded`).
            let end = offset + buf.len();
            if end <= self.file_data.len() {
                buf.copy_from_slice(&self.file_data[offset..end]);
                return Ok(());
            }
            return Err(StorageError::InvalidData("read_raw out of bounds".into()));
        }
        self.verify(offset, buf.len())?;
        if let Some(ref cached) = self.file {
            read_exact_at(cached, buf, offset as u64)?;
            Ok(())
        } else {
            Err(StorageError::InvalidData("No file handle".into()))
        }
    }

    /// Bounded byte read at an absolute file offset: resident buffer, then
    /// mmap, then the cached file handle.
    pub fn read_bytes_at(&self, offset: usize, len: usize) -> Result<std::borrow::Cow<'_, [u8]>> {
        let end = offset + len;
        if !self.file_data.is_empty() {
            return self
                .file_data
                .get(offset..end)
                .map(std::borrow::Cow::Borrowed)
                .ok_or_else(|| StorageError::InvalidData("read out of bounds".into()));
        }
        if let Some(ref mmap) = self.mmap {
            if end <= mmap.len() {
                return Ok(std::borrow::Cow::Borrowed(&mmap[offset..end]));
            }
        }
        let mut buf = vec![0u8; len];
        self.read_raw(offset, &mut buf)?;
        Ok(std::borrow::Cow::Owned(buf))
    }

    /// Point-read one row of an UNCOMPRESSED Vector column with two bounded
    /// reads. `Ok(None)` is NULL. Compressed segments (flag ≠ 0) return
    /// `Err`: decoding the whole column per row would cost O(column) each
    /// time, so callers go through the cached full decode instead (see
    /// `Segment::read_vectors_cached`).
    ///
    /// Segment layout (after the flag byte): `[null_bitmap][dim:u16][f32×dim
    /// per row]`.
    pub fn read_vector_at(&self, col_idx: usize, row_idx: usize) -> Result<Option<Vec<f32>>> {
        let entry = self
            .column_index
            .get(col_idx)
            .ok_or_else(|| StorageError::InvalidData("column out of range".into()))?;
        if row_idx >= self.num_rows {
            return Ok(None);
        }
        let null_bytes = self.num_rows.div_ceil(8);
        let seg_start = entry.offset as usize;
        let seg_end = seg_start + entry.size as usize;
        // Flag, null bitmap and dimension — inside this column's entry; then
        // just this row's floats.
        let data_start = seg_start + 1;
        let head = self.column_head(col_idx)?;
        if head.flag() != 0 {
            return Err(StorageError::InvalidData(
                "compressed segment — use full-column decode".into(),
            ));
        }
        match head.null_at(row_idx) {
            None => return Err(self.cell_not_written(col_idx, row_idx, "its null bit")),
            Some(true) => return Ok(None),
            Some(false) => {}
        }
        let bytes = head.as_bytes();
        let dim = u16::from_le_bytes([bytes[1 + null_bytes], bytes[2 + null_bytes]]) as usize;
        if dim == 0 {
            return Ok(None);
        }
        let row_off = data_start + null_bytes + 2 + row_idx * dim * 4;
        if row_off + dim * 4 > seg_end {
            return Err(self.column_too_short(col_idx));
        }
        let bytes = self.read_bytes_at(row_off, dim * 4)?;
        Ok(Some(
            bytes
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect(),
        ))
    }

    /// 这一列上"值不是 NULL、而且没被删除"的条目数 —— 只读列开头的 NULL 位图（每行
    /// 1 位），不读数据。向量索引的新鲜度护栏每次查询都要知道表里有多少行带向量，
    /// 不能为此把整列解码出来。压缩的列（flag ≠ 0）读不了位图，返回 `None`。
    ///
    /// 被 UPDATE / DELETE 盖住的旧版本在段里仍然是一个没标删除的条目, 这里照算; 调用方
    /// （[`crate::storage::col_segment::ColSegmentStore::vector_live_bounds`]）按"新写入
    /// 的条目最多遮蔽同样多的旧条目"去扣。
    pub fn count_non_null_live(&self, col_idx: usize) -> Option<usize> {
        self.column_index.get(col_idx)?;
        if self.num_rows == 0 {
            return Some(0);
        }
        if matches!(self.column_tags.get(col_idx), Some(ColumnTypeTag::Vector)) {
            // a vector column's head carries its dimension: a layout that
            // does not hold is a column that cannot be read
            self.check_vector_column_layout(col_idx).ok()?;
        }
        let head = self.column_head(col_idx).ok()?;
        if head.flag() != 0 {
            return None;
        }
        // 0.18.8: with null bits that are not what was written, the count is
        // not to be had.
        if matches!(&head, ColumnHead::Kept(kept) if !kept.bad.is_empty()) {
            return None;
        }
        let nulls = &head.as_bytes()[1..];
        let deleted = self.row_map.deleted_bitmap.as_deref();
        let full_bytes = self.num_rows / 8;
        let mut count = 0usize;
        for (i, &null_byte) in nulls.iter().take(full_bytes).enumerate() {
            let dead = deleted.map_or(0, |d| d[i]) | null_byte;
            count += (!dead).count_ones() as usize;
        }
        if !self.num_rows.is_multiple_of(8) {
            let i = full_bytes;
            let valid = (1u16 << (self.num_rows % 8)) as u8 - 1;
            let dead = deleted.map_or(0, |d| d[i]) | nulls[i];
            count += (!dead & valid).count_ones() as usize;
        }
        Some(count)
    }

    /// Hint the OS to drop cached pages for this file (Linux: posix_fadvise
    /// DONTNEED). This reduces RSS after heavy column scans. On macOS it's a
    /// no-op (no per-file fadvise), but the OS reclaims pages under pressure.
    pub fn advise_dontneed(&self) {
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::io::AsRawFd;
            if let Some(ref cached) = self.file {
                unsafe {
                    libc::posix_fadvise(cached.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
                }
            }
        }
    }

    /// A whole fixed-width column. One block of it that is not what was
    /// written makes the whole column an error — the form for a caller that
    /// copies the values onward; [`Self::read_fixed_i64_lenient`] is the one
    /// that keeps the rows that can be read.
    pub fn read_fixed_i64(&self, col_idx: usize) -> Result<FixedSegment> {
        let tag = self.column_tags[col_idx];
        if !tag.is_fixed() {
            return Err(StorageError::InvalidData(
                "Column is not fixed-width".into(),
            ));
        }
        let entry = &self.column_index[col_idx];
        let start = entry.offset as usize;
        let end = start + entry.size as usize;
        // 🔑 Read the raw payload (after flag byte) directly into an owned Vec,
        // then use from_owned to split in-place. This avoids the intermediate
        // Cow + into_owned + 2× to_vec copies of the old path.
        let raw = self.read_segment_payload_owned(start, end)?;
        FixedSegment::from_owned(raw, self.num_rows, tag)
    }

    /// [`Self::read_fixed_i64`] for a reader that only hands values out: 🔴
    /// 0.18.8, a block of the column that is not what was written takes the
    /// rows whose null bit or value lies in it, and no others — the same rows
    /// a point read cannot read. They are NULL in the result and say so
    /// through [`FixedSegment::is_unreadable`]; a caller that copies values
    /// onward refuses them (see `Segment::try_read_column_at_idx`). A paged
    /// column (flag 3) is taken apart page by page — the rows whose bytes a
    /// damaged page holds. One stored as a single compressed block cannot be
    /// decoded in part: with such a block it is an error, as it is for
    /// `read_fixed_i64`.
    pub(crate) fn read_fixed_i64_lenient(&self, col_idx: usize) -> Result<FixedSegment> {
        let tag = self.column_tags[col_idx];
        if !tag.is_fixed() {
            return Err(StorageError::InvalidData(
                "Column is not fixed-width".into(),
            ));
        }
        let entry = &self.column_index[col_idx];
        let start = entry.offset as usize;
        let end = start + entry.size as usize;
        let (mut raw, bad) = match self.read_column_in_parts(start, end, col_idx)? {
            Some(parts) => parts,
            None => (self.read_segment_payload_owned(start, end)?, Vec::new()),
        };
        if bad.is_empty() {
            return FixedSegment::from_owned(raw, self.num_rows, tag);
        }
        let null_bytes = self.num_rows.div_ceil(8);
        let elem_size = tag.fixed_size();
        if raw.len() < null_bytes {
            // Too short for its rows: that is the error to give.
            return FixedSegment::from_owned(raw, self.num_rows, tag);
        }
        let mut marks = vec![0u8; null_bytes];
        let mut marked = false;
        for row in 0..self.num_rows {
            let value_at = null_bytes + row * elem_size;
            if meets_any(&bad, row / 8, 1) || meets_any(&bad, value_at, elem_size) {
                marks[row / 8] |= 1 << (row % 8);
                marked = true;
            }
        }
        for (null_byte, &bits) in raw[..null_bytes].iter_mut().zip(marks.iter()) {
            *null_byte |= bits;
        }
        let seg = FixedSegment::from_owned(raw, self.num_rows, tag)?;
        Ok(if marked {
            seg.with_unreadable(marks.into_boxed_slice())
        } else {
            seg
        })
    }

    /// A column's payload — after the flag byte, decoded — for a reader that
    /// takes what it can: with the ranges of it that are not what was
    /// written (into the payload, in file order). `Ok(None)` when there is
    /// nothing to take apart: the file is resident (checked whole before it
    /// was loaded) or carries no trailer; the caller reads the column the
    /// ordinary way. A plain column is taken apart block by block, a paged
    /// one (flag 3) page by page. A column stored as one compressed block
    /// cannot be: with such a range it is an error, as is any column whose
    /// flag byte or page table is in one.
    fn read_column_in_parts(
        &self,
        start: usize,
        end: usize,
        col_idx: usize,
    ) -> Result<Option<(Vec<u8>, Vec<(usize, usize)>)>> {
        if !self.file_data.is_empty() || self.checksums.is_none() {
            return Ok(None);
        }
        if start > end {
            return Err(StorageError::InvalidData(format!(
                "column bytes {start}..{end} are not a range"
            )));
        }
        let (bytes, bad) = self.read_raw_partial(start, end - start)?;
        if bad.is_empty() {
            return Ok(Some((
                self.decompress_payload(&bytes)?.into_owned(),
                Vec::new(),
            )));
        }
        let Some(&flag) = bytes.first() else {
            return Err(StorageError::InvalidData("Empty segment".into()));
        };
        if bad.iter().any(|&(range_start, _)| range_start == start) {
            return Err(StorageError::Corruption(format!(
                "column {col_idx} cannot be decoded: the byte that says how it is stored is \
                 not what was written"
            )));
        }
        let in_column = |(a, b): (usize, usize)| (a - start, b - start);
        match flag {
            0 => {
                let payload = bytes[1..].to_vec();
                let bad = bad
                    .iter()
                    .map(|&(a, b)| (a - start - 1, b - start - 1))
                    .collect();
                Ok(Some((payload, bad)))
            }
            3 => {
                // What the rows of a fixed-width column need; it is what
                // says how long a last page is when its bytes are gone.
                let expected_len = self
                    .column_tags
                    .get(col_idx)
                    .filter(|tag| tag.is_fixed())
                    .map(|tag| self.num_rows.div_ceil(8) + self.num_rows * tag.fixed_size());
                let in_column: Vec<(usize, usize)> = bad.iter().copied().map(in_column).collect();
                let (payload, not_written) = Self::decompress_paged_in_parts(
                    &bytes,
                    &in_column,
                    expected_len,
                )
                .map_err(|what| {
                    StorageError::Corruption(format!("column {col_idx} cannot be decoded: {what}"))
                })?;
                Ok(Some((payload, not_written)))
            }
            _ => Err(StorageError::Corruption(format!(
                "column {col_idx} cannot be decoded: {} of its blocks {} not what was written, \
                 and the column is stored as one compressed block",
                bad.len(),
                if bad.len() == 1 { "is" } else { "are" }
            ))),
        }
    }

    pub fn read_fixed_f64(&self, col_idx: usize) -> Result<FixedSegment> {
        self.read_fixed_i64(col_idx)
    }

    pub fn read_text(&self, col_idx: usize) -> Result<TextSegment> {
        let entry = &self.column_index[col_idx];
        let start = entry.offset as usize;
        let end = start + entry.size as usize;
        // 🔴 0.18.8: 块一块一块地核 —— 坏块里的空值位、偏移项、字符串字节只带走用到
        // 它们的行, 其余的行照常读; 同一行点读也是读不出来。
        let (raw, bad) = match self.read_column_in_parts(start, end, col_idx)? {
            Some(parts) => parts,
            None => (self.read_segment_payload_owned(start, end)?, Vec::new()),
        };
        // 🔴 BLOB 列与 TEXT 同一个布局，字节却是任意的: "builder 已经校验过 UTF-8"
        // 的捷径对它不成立 —— get_str() 会把一段不是 UTF-8 的字节当成 `&str` 交给
        // 调用方（未定义行为）。凡是经由文本访问器读 BLOB 列的路径都踩在这上面
        // （0.18.5 上 `WHERE s IN (SELECT …)` 把 BLOB 列读成 TEXT，拿到的 String
        // 里就不是合法的 UTF-8）。所以只有 TEXT 列按 UTF-8 核对。
        let check = match self.column_tags.get(col_idx) {
            Some(ColumnTypeTag::Text) => TextCheck::Utf8,
            Some(ColumnTypeTag::Blob) => TextCheck::Offsets,
            _ => TextCheck::Nothing,
        };
        let seg = TextSegment::from_owned_in_parts(raw, self.num_rows, check, &bad)?;
        let unreadable = seg.unreadable_rows();
        if unreadable > 0 {
            self.note_damage(
                DamageKind::Other,
                format!(
                    "column {col_idx} holds text values whose offsets do not line up with their \
                 bytes ({unreadable} of {} rows cannot be read)",
                    self.num_rows
                ),
            );
        }
        Ok(seg)
    }

    /// [`Self::read_text`] for a caller that copies the values onward — an
    /// index build. A column with rows that cannot be read is an error: an
    /// index built over it would answer from a text column that is not all
    /// there, and say nothing.
    pub(crate) fn read_text_strict(&self, col_idx: usize) -> Result<TextSegment> {
        let seg = self.read_text(col_idx)?;
        let unreadable = seg.unreadable_rows();
        if unreadable > 0 {
            return Err(StorageError::Corruption(format!(
                "column {col_idx} holds text values whose offsets do not line up with their bytes \
                 ({unreadable} of {} rows cannot be read)",
                self.num_rows
            )));
        }
        Ok(seg)
    }

    /// The offset table of TEXT / BLOB column `col_idx` (stored uncompressed),
    /// checked entry by entry (see `unreadable_text_rows`) on the first read
    /// and kept. The point readers — which read one pair of offsets at a time
    /// — ask it before they trust a pair. Compressed text columns are decoded
    /// whole instead and never get here.
    pub(crate) fn text_layout(&self, col_idx: usize) -> Result<Arc<TextLayout>> {
        if let Some(layout) = self
            .text_layouts
            .lock()
            .get(col_idx)
            .and_then(|layout| layout.clone())
        {
            return Ok(layout);
        }
        let entry = self
            .column_index
            .get(col_idx)
            .ok_or_else(|| StorageError::InvalidData("column out of range".into()))?;
        if !matches!(
            self.column_tags.get(col_idx),
            Some(ColumnTypeTag::Text | ColumnTypeTag::Blob)
        ) {
            return Ok(Arc::new(TextLayout { unreadable: None }));
        }
        let null_bytes = self.num_rows.div_ceil(8);
        let offsets = entry.offset as usize + 1 + null_bytes;
        let end = offsets + (self.num_rows + 1) * 4;
        let seg_end = entry.offset as usize + entry.size as usize;
        if end > seg_end {
            return Err(self.column_too_short(col_idx));
        }
        // 🔴 0.18.8: 块一块一块地核。坏块里的偏移项说不出它那一行的字节在哪里 —— 用它的
        // 行读不出来; 其余的项照常逐项核对。
        let (bytes, bad) = self.read_raw_partial(offsets, (self.num_rows + 1) * 4)?;
        let mut suspect = suspect_text_entries(&bytes, self.num_rows, seg_end - end);
        for i in 0..=self.num_rows {
            if meets_any(&bad, offsets + i * 4, 4) {
                suspect[i] = true;
            }
        }
        let unreadable = finish_text_rows(&mut suspect, None, self.num_rows);
        if let Some(bitmap) = &unreadable {
            self.note_damage(
                DamageKind::Other,
                format!(
                    "column {col_idx} holds text values whose offsets do not line up with their \
                 bytes ({} of {} rows cannot be read)",
                    bitmap
                        .iter()
                        .map(|byte| byte.count_ones() as usize)
                        .sum::<usize>(),
                    self.num_rows
                ),
            );
        }
        let layout = Arc::new(TextLayout { unreadable });
        // Read without the lock: a concurrent reader of the same column does
        // the same read once; whoever is second keeps the first one's result.
        let mut layouts = self.text_layouts.lock();
        Ok(match layouts.get_mut(col_idx) {
            Some(slot) => slot.get_or_insert(layout).clone(),
            None => layout,
        })
    }

    /// Read a BLOB column — identical on-disk layout to text; the bytes are
    /// exposed verbatim (see `TextSegment::get_bytes`).
    pub fn read_binary(&self, col_idx: usize) -> Result<TextSegment> {
        self.read_text(col_idx)
    }

    /// Read a column segment's payload (after the flag byte) into an owned
    /// Vec, decompressed. The returned Vec is the raw segment payload WITHOUT
    /// the flag byte — ready for from_owned.
    fn read_segment_payload_owned(&self, start: usize, end: usize) -> Result<Vec<u8>> {
        // The range comes from the file's column index, which no checksum
        // covers: a torn entry must read as an error, not panic.
        if start > end {
            return Err(StorageError::InvalidData(format!(
                "column bytes {start}..{end} are not a range"
            )));
        }
        let raw = self
            .read_raw_range(start, end)
            .ok_or_else(|| StorageError::InvalidData("read failed".into()))?;
        Ok(self.decompress_payload(&raw)?.into_owned())
    }

    /// Read a single text value at a specific row index WITHOUT decoding the
    /// entire text column. Reads only the offset pair (8 bytes) + the string
    /// bytes. This is the O(1) point-read path for text columns.
    pub fn read_text_at(&self, col_idx: usize, row_idx: usize) -> Result<Option<String>> {
        let entry = &self.column_index[col_idx];
        let null_bytes = self.num_rows.div_ceil(8);

        // 🔑 Check the compression flag BEFORE any offset math — same class of
        // bug as read_fixed_i64_at: compressed segments (flag ≥ 1) can't be
        // read by raw byte offsets. Fall back to full-column decode.
        let seg_start = entry.offset as usize;
        let head = self.column_head(col_idx)?;
        let flag = head.flag();
        if flag >= 1 {
            return Err(StorageError::InvalidData(
                "compressed segment — use full-column decode".into(),
            ));
        }

        let data_base = seg_start + 1; // skip flag byte
        let offsets_region = data_base + null_bytes;
        let strings_region = offsets_region + (self.num_rows + 1) * 4;
        // 🔴 0.18.7: 同 read_fixed_i64_at —— 偏移和字符串都只能落在本列的条目里。
        let seg_end = seg_start + entry.size as usize;
        if strings_region > seg_end {
            return Err(self.column_too_short(col_idx));
        }
        // 0.18.8: the pair of offsets read below is only trusted once the
        // whole table has been checked — a pair on its own cannot say whether
        // it points into another row's bytes.
        if self.text_layout(col_idx)?.is_unreadable(row_idx) {
            return Ok(None);
        }

        // Single read: null byte (1B) + offset pair (8B) = 9 bytes.
        // Read them in one seek+read to minimize syscall count.
        let null_off = data_base + row_idx / 8;
        let off_pos = offsets_region + row_idx * 4;

        // Read null byte + offsets in one combined read if they're close enough.
        // null_off and off_pos may be far apart, so read separately but batch
        // the offset pair (8 bytes) in one read.
        if null_off >= seg_end {
            return Err(self.column_too_short(col_idx));
        }
        match head.null_at(row_idx) {
            None => return Err(self.cell_not_written(col_idx, row_idx, "its null bit")),
            Some(true) => return Ok(None), // NULL
            Some(false) => {}
        }

        // Read offset pair (8 bytes).
        if off_pos + 8 > seg_end {
            return Err(self.column_too_short(col_idx));
        }
        let mut off_buf = [0u8; 8];
        if !self.file_data.is_empty() {
            off_buf.copy_from_slice(&self.file_data[off_pos..off_pos + 8]);
        } else {
            self.read_raw(off_pos, &mut off_buf)?;
        }
        let start = u32::from_le_bytes([off_buf[0], off_buf[1], off_buf[2], off_buf[3]]) as usize;
        let end = u32::from_le_bytes([off_buf[4], off_buf[5], off_buf[6], off_buf[7]]) as usize;
        let len = end.saturating_sub(start);
        if len == 0 {
            return Ok(Some(String::new()));
        }

        // Read string bytes.
        let str_pos = strings_region + start;
        if str_pos + len > seg_end {
            return Err(self.column_too_short(col_idx));
        }
        let mut str_buf = vec![0u8; len];
        if !self.file_data.is_empty() {
            str_buf.copy_from_slice(&self.file_data[str_pos..str_pos + len]);
        } else {
            self.read_raw(str_pos, &mut str_buf)?;
        }
        Ok(Some(String::from_utf8_lossy(&str_buf).into_owned()))
    }

    /// Read a column segment's raw bytes (flag byte included) into an owned
    /// Vec; empty when the range lies outside the file or cannot be read.
    pub fn read_segment_bytes_owned(&self, start: usize, end: usize) -> Vec<u8> {
        // The range comes from the file's column index, which no checksum
        // covers: outside the file there is nothing to return, not a panic.
        let Some(raw) = self.read_raw_range(start, end) else {
            return Vec::new();
        };
        raw
    }

    /// Read column segment bytes via seek+read from file — only this
    /// column's bytes, not the entire file — decompressed. A column that
    /// cannot be read comes back empty; [`Self::try_read_segment_bytes`] is
    /// the form that says so.
    pub fn read_segment_bytes(
        &self,
        start: usize,
        end: usize,
        _col_idx: usize,
    ) -> std::borrow::Cow<'_, [u8]> {
        self.try_read_segment_bytes(start, end)
            .unwrap_or(std::borrow::Cow::Borrowed(&[]))
    }

    /// A column's bytes, flag byte and all, decompressed; an error when they
    /// cannot be read or are not what the flag says (see
    /// [`Self::decompress_payload`]). The callers that copy values onward —
    /// merges, index builds, the scans that refuse to skip — use this one.
    fn try_read_segment_bytes(
        &self,
        start: usize,
        end: usize,
    ) -> Result<std::borrow::Cow<'_, [u8]>> {
        use std::borrow::Cow;
        let outside = || {
            StorageError::InvalidData(format!(
                "column bytes {start}..{end} lie outside the segment file"
            ))
        };
        if !self.file_data.is_empty() {
            return self.decompress_payload(self.file_data.get(start..end).ok_or_else(outside)?);
        }
        if let Some(ref mmap) = self.mmap {
            return self.decompress_payload(mmap.get(start..end).ok_or_else(outside)?);
        }
        let Some(raw) = self.read_raw_range(start, end) else {
            return Err(StorageError::InvalidData("read failed".into()));
        };
        // The bytes live in a local buffer: an uncompressed payload is copied
        // out of it (as before); a decompressed one is owned already.
        self.decompress_payload_owned(raw).map(Cow::Owned)
    }

    /// [`Self::decompress_payload`] over bytes that were read into a buffer of
    /// their own — the result never borrows from it.
    fn decompress_payload_owned(&self, raw: Vec<u8>) -> Result<Vec<u8>> {
        match self.decompress_payload(&raw)? {
            std::borrow::Cow::Borrowed(body) => Ok(body.to_vec()),
            std::borrow::Cow::Owned(decompressed) => Ok(decompressed),
        }
    }

    /// The file's bytes in `start..end` as they are, when the range lies
    /// inside the file and can be read.
    fn read_raw_range(&self, start: usize, end: usize) -> Option<Vec<u8>> {
        if start > end {
            return None;
        }
        if !self.file_data.is_empty() {
            return self.file_data.get(start..end).map(<[u8]>::to_vec);
        }
        self.verify(start, end - start).ok()?;
        if let Some(ref mmap) = self.mmap {
            return (end <= mmap.len()).then(|| mmap[start..end].to_vec());
        }
        let mut buf = vec![0u8; end - start];
        let ok = if let Some(ref cached) = self.file {
            read_exact_at(cached, &mut buf, start as u64).is_ok()
        } else if let Ok(f) = std::fs::File::open(&self.path) {
            read_exact_at(&f, &mut buf, start as u64).is_ok()
        } else {
            false
        };
        ok.then_some(buf)
    }

    /// Read spatial geometries from column segment.
    /// Format: [null_bitmap][len: u16 LE][bincode(Geometry)] per row (variable-length)
    /// Write a spatial value's escape-encoded length prefix:
    /// `u16 LE` normally; `0xFFFF` + `u32 LE` for lengths ≥ 65535.
    /// Backward compatible with pre-escape segments — the old writer
    /// TRUNCATED at 65535 (those rows already failed bincode deserialization
    /// and read back NULL), so a 0xFFFF prefix in old data was always a
    /// corrupt row; treating it as the escape turns nothing valid into NULL.
    pub fn spatial_prefix_write(buf: &mut Vec<u8>, len: usize) {
        if len < 0xFFFF {
            buf.extend_from_slice(&(len as u16).to_le_bytes());
        } else {
            buf.extend_from_slice(&0xFFFFu16.to_le_bytes());
            buf.extend_from_slice(&(len as u32).to_le_bytes());
        }
    }

    /// Read an escape-encoded spatial length prefix at `pos`.
    /// Returns `(payload_len, prefix_width)`, or None when truncated.
    pub fn spatial_prefix_read(data: &[u8], pos: usize) -> Option<(usize, usize)> {
        if pos + 2 > data.len() {
            return None;
        }
        let l0 = u16::from_le_bytes([data[pos], data[pos + 1]]) as usize;
        if l0 == 0xFFFF {
            if pos + 6 > data.len() {
                return None;
            }
            let l = u32::from_le_bytes([data[pos + 2], data[pos + 3], data[pos + 4], data[pos + 5]])
                as usize;
            Some((l, 6))
        } else {
            Some((l0, 2))
        }
    }

    /// Spatial column as `(row id, geometry)`. A column whose bytes cannot be
    /// read gives an empty list — the callers that must not mistake that for
    /// "no geometries" use [`Self::try_read_spatial`].
    pub fn read_spatial(&self, col_idx: usize) -> Result<Vec<(RowId, crate::types::Geometry)>> {
        Ok(self.try_read_spatial(col_idx).unwrap_or_default())
    }

    /// Spatial column as `(row id, geometry)`, or an error when the column's
    /// bytes cannot be read, are shorter than the row count requires, or hold
    /// a geometry that does not decode. Every row has a length prefix on disk
    /// (NULL rows too, since the format's first version), so a non-empty
    /// column is never legitimately too short.
    pub fn try_read_spatial(&self, col_idx: usize) -> Result<Vec<(RowId, crate::types::Geometry)>> {
        let entry = self.column_index.get(col_idx).ok_or_else(|| {
            StorageError::InvalidData(format!("column {col_idx} is not in this segment"))
        })?;
        let seg_start = entry.offset as usize;
        let seg_end = seg_start + entry.size as usize;
        // Decompress the segment (Snappy-flagged) before parsing — the on-disk
        // layout is [flag][compressed or raw bytes], same as Fixed/Text segments.
        let seg_bytes = self.try_read_segment_bytes(seg_start, seg_end)?;
        let data = seg_bytes.as_ref();
        let null_bytes = self.num_rows.div_ceil(8);
        if self.num_rows == 0 {
            return Ok(Vec::new());
        }
        if data.len() < null_bytes + 2 * self.num_rows {
            return Err(StorageError::InvalidData(format!(
                "it holds {} bytes, fewer than its {} rows need",
                data.len(),
                self.num_rows
            )));
        }
        let mut result = Vec::new();
        let mut pos = null_bytes;
        self.load_full_keys()?;
        for i in 0..self.num_rows {
            let Some((len, width)) = Self::spatial_prefix_read(data, pos) else {
                return Err(StorageError::InvalidData(format!(
                    "it ends inside the length prefix of row {i}"
                )));
            };
            // 🔴 每一行都要走过自己的字节 —— 包括墓碑行。此前墓碑行直接
            // `continue`、不前进 pos，段里第一个被删行之后的每个几何体都
            // 顺移到下一行（`SELECT id, loc …` 读到上一行的点）; 走这条路的
            // 还有合并重写（错值被永久写回）与空间索引的构建。
            pos += width;
            let is_null = (data[i / 8] >> (i % 8)) & 1 != 0;
            if pos + len > data.len() {
                return Err(StorageError::InvalidData(format!(
                    "it ends inside the value of row {i}"
                )));
            }
            if !is_null && len > 0 && !self.row_map.is_deleted(i) {
                let geom = bincode::deserialize::<crate::types::Geometry>(&data[pos..pos + len])
                    .map_err(|e| {
                        StorageError::Corruption(format!(
                            "the geometry of row {i} cannot be decoded: {e}"
                        ))
                    })?;
                let row_id = (self.row_map.key(i) & 0xFFFFFFFF) as RowId;
                result.push((row_id, geom));
            }
            pos += len;
        }
        Ok(result)
    }

    /// Point query: find a row by composite key. Binary search O(log N).
    /// Returns row as Vec<Value>, or None if not found or deleted.
    pub fn get_row(&self, key: u64, col_types: &[ColumnType]) -> Option<Vec<Value>> {
        // Binary search in RowMap keys
        let idx = self.row_map.find_key(key)?;
        if self.row_map.is_deleted(idx) {
            return None;
        }
        let mut row = Vec::with_capacity(col_types.len());
        for ci in 0..col_types.len() {
            if self.column_tags[ci].is_fixed() {
                if let Ok(seg) = self.read_fixed_i64_lenient(ci) {
                    match &col_types[ci] {
                        crate::types::ColumnType::Integer => row.push(
                            seg.get_i64(idx)
                                .map(crate::types::Value::Integer)
                                .unwrap_or(crate::types::Value::Null),
                        ),
                        crate::types::ColumnType::Float => row.push(
                            seg.get_f64(idx)
                                .map(crate::types::Value::Float)
                                .unwrap_or(crate::types::Value::Null),
                        ),
                        crate::types::ColumnType::Boolean => row.push(
                            seg.get_bool(idx)
                                .map(crate::types::Value::Bool)
                                .unwrap_or(crate::types::Value::Null),
                        ),
                        crate::types::ColumnType::Timestamp => row.push(
                            seg.get_i64(idx)
                                .map(|v| {
                                    crate::types::Value::Timestamp(
                                        crate::types::Timestamp::from_micros(v),
                                    )
                                })
                                .unwrap_or(crate::types::Value::Null),
                        ),
                        _ => row.push(crate::types::Value::Null),
                    }
                } else {
                    row.push(crate::types::Value::Null);
                }
            } else if let Ok(seg) = self.read_text(ci) {
                row.push(
                    seg.get_str(idx)
                        .map(|s| {
                            crate::types::Value::Text(crate::types::ArcString(
                                std::sync::Arc::from(s),
                            ))
                        })
                        .unwrap_or(crate::types::Value::Null),
                );
            } else {
                row.push(crate::types::Value::Null);
            }
        }
        Some(row)
    }

    /// Whether the entry of vector column `col_idx` holds what it must: a raw
    /// flag, the null bitmap, a dimension, and that many f32 per row. O(1) —
    /// the head of the column, not its values. A caller that would otherwise
    /// skip a segment it cannot decode calls this first, so that it can say so.
    pub fn check_vector_column_layout(&self, col_idx: usize) -> Result<()> {
        if col_idx >= self.column_tags.len() || self.num_rows == 0 {
            return Ok(());
        }
        let entry = &self.column_index[col_idx];
        let seg_start = entry.offset as usize;
        let seg_end = seg_start + entry.size as usize;
        let null_bytes = self.num_rows.div_ceil(8);
        let head = self
            .read_bytes_at(seg_start, 1 + null_bytes + 2)
            .map_err(|_| self.column_too_short(col_idx))?;
        if head[0] != 0 {
            return Err(StorageError::InvalidData(format!(
                "column {col_idx} is a vector column but its bytes carry compression flag {}",
                head[0]
            )));
        }
        let dim = u16::from_le_bytes([head[1 + null_bytes], head[2 + null_bytes]]) as usize;
        if seg_start + 1 + null_bytes + 2 + self.num_rows * dim * 4 > seg_end {
            return Err(self.column_too_short(col_idx));
        }
        Ok(())
    }

    /// Read vector data from column segment.
    /// Format: [flag: u8] [null_bitmap] [dim: u16 LE] [f32×dim per row]
    /// Decode a whole Vector column into an aligned `VectorSegment`
    /// (`[null_bitmap][dim:u16][f32×dim per row]` → owned f32s).
    pub fn read_vector_segment(&self, col_idx: usize) -> Result<VectorSegment> {
        let entry = self
            .column_index
            .get(col_idx)
            .ok_or_else(|| StorageError::InvalidData("column out of range".into()))?;
        let seg_bytes = self
            .try_read_segment_bytes(entry.offset as usize, (entry.offset + entry.size) as usize)?;
        let data = seg_bytes.as_ref();
        let null_bytes = self.num_rows.div_ceil(8);
        if null_bytes + 2 > data.len() {
            return Err(StorageError::InvalidData("vector segment too short".into()));
        }
        let dim = u16::from_le_bytes([data[null_bytes], data[null_bytes + 1]]) as usize;
        let stride = dim * 4;
        let data_start = null_bytes + 2;
        // 🔴 0.18.7: 维数读自没有校验和的字节。先按它核对载荷的长度, 再按它分配 ——
        // 此前一个损坏的维数能让下面这一行去分配几十 GB。
        if stride > 0 && data.len() < data_start + self.num_rows * stride {
            return Err(self.column_too_short(col_idx));
        }
        let n = if stride == 0 { 0 } else { self.num_rows };
        let mut floats = vec![0f32; self.num_rows * dim];
        copy_le_f32(
            &mut floats[..n * dim],
            &data[data_start..data_start + n * stride],
        );
        Ok(VectorSegment {
            num_rows: self.num_rows,
            dim,
            data: Arc::new(floats),
            nulls: Arc::new(data[..null_bytes].to_vec()),
        })
    }

    pub fn read_vectors(&self, col_idx: usize) -> Result<Vec<(RowId, Vec<f32>)>> {
        let entry = &self.column_index[col_idx];
        // Use read_segment_bytes (handles file_data / mmap / seek+read fallbacks
        // and returns empty on failure) rather than slicing self.backing()
        // directly — backing() can be empty (length 0) when the SSTable is opened
        // zero-copy and no backing buffer is resident, which would panic here.
        let seg_bytes = self
            .try_read_segment_bytes(entry.offset as usize, (entry.offset + entry.size) as usize)?;
        let data = seg_bytes.as_ref();
        let null_bytes = self.num_rows.div_ceil(8);
        if null_bytes + 2 > data.len() {
            return Ok(Vec::new());
        }
        let dim = u16::from_le_bytes([data[null_bytes], data[null_bytes + 1]]) as usize;
        if dim == 0 || dim > 65536 {
            return Ok(Vec::new());
        }
        let stride = dim * 4;
        let data_start = null_bytes + 2;
        let n = ((data.len() - data_start) / stride).min(self.num_rows);
        let mut result = Vec::with_capacity(n);
        self.load_full_keys()?;
        for i in 0..n {
            if (data[i / 8] >> (i % 8)) & 1 != 0 {
                continue;
            } // null check
            if self.row_map.is_deleted(i) {
                continue;
            }
            let row_id = (self.row_map.key(i) & 0xFFFFFFFF) as RowId;
            let mut v = Vec::with_capacity(dim);
            let base = data_start + i * stride;
            for j in 0..dim {
                let off = base + j * 4;
                v.push(f32::from_le_bytes([
                    data[off],
                    data[off + 1],
                    data[off + 2],
                    data[off + 3],
                ]));
            }
            result.push((row_id, v));
        }
        Ok(result)
    }

    /// Scatter decoded `(row_id, value)` pairs — as produced by
    /// [`ColumnarSSTable::read_vectors`] / [`ColumnarSSTable::read_spatial`],
    /// which skip NULL and deleted rows — back onto per-row-index slots.
    ///
    /// The forward-only linear merge this replaces silently dropped every
    /// entry after the first NULL cell: searching for the NULL row's key ran
    /// the cursor to the end of the decoded list, so ALL later rows decoded
    /// as None. A table with any NULL vector lost the whole column on plain
    /// scans (`SELECT emb FROM t` with no WHERE), and compaction rewrote that
    /// loss permanently. Row ids are unique within a segment, so a hash
    /// scatter is exact.
    pub fn scatter_by_row_id<T: Clone>(&self, decoded: &[(RowId, T)]) -> Vec<Option<T>> {
        let mut per = vec![None; self.num_rows];
        let by_row: std::collections::HashMap<RowId, &T> =
            decoded.iter().map(|(k, v)| (*k, v)).collect();
        for i in 0..self.num_rows {
            if self.row_map.is_deleted(i) {
                continue;
            }
            let ek = self.row_map.key(i) & 0xFFFFFFFF;
            if let Some(v) = by_row.get(&ek) {
                per[i] = Some((*v).clone());
            }
        }
        per
    }
}

// ── Columnar SSTable Builder ───────────────────────────────────────

/// 🚀 P1: 从 gorilla 解码后的值重建 raw 字节（null_bitmap 后的数据部分）。
fn i64_slice_to_bytes(vals: &[i64]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(vals.len() * 8);
    for v in vals {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    buf
}

fn f64_slice_to_bytes(vals: &[f64]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(vals.len() * 8);
    for v in vals {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    buf
}

/// 1. Create builder with column types
/// 2. Call `add_row()` for each row (key, timestamp, deleted, row bytes)
/// 3. Call `finish()` to write the file
pub struct ColumnarSSTableBuilder {
    pub path: PathBuf,
    pub column_types: Vec<ColumnType>,
    pub column_tags: Vec<ColumnTypeTag>,
    pub num_rows: usize,
    pub(crate) keys: Vec<u64>,
    timestamps: Vec<u64>,
    pub(crate) deleted: Vec<bool>,
    // Buffered column data (one Vec per column)
    pub(crate) column_buffers: Vec<Vec<u8>>,
    // Explicit per-column NULL flags. Tracked at encode time so the NULL
    // bitmap is authoritative — no value sentinel is needed (previously
    // i64::MIN was the Integer NULL sentinel, which collided with the real
    // value i64::MIN, and f64::NAN collided with stored NaN).
    pub(crate) null_flags: Vec<Vec<bool>>,
    finished: bool,
    /// 缓冲区里每个 key 最后一次出现的行号（同一个 key 有多个版本时最新的那个）。
    /// 点查原来是在 `keys` 上从后往前线性找, 缓冲区里有几万行就扫几万行, 而且是在
    /// 写锁里扫 —— 单行 INSERT 的主键检查每行都要来一次。
    key_pos: std::collections::HashMap<u64, usize>,
    /// 🚀 compact_storage: finish() 时对 Fixed/Text 列也 zstd 压缩。
    /// 默认 false（O(1) 点查）。ColSegmentStore 从 DBConfig.compact_storage 传入。
    pub compact_storage: bool,
}

impl ColumnarSSTableBuilder {
    /// 🔒 B3（0.18）: 单趟扫描缓冲中某 **Vector 列**的全部值
    /// （key, Option<ArcVec>）。变宽编码（[dim:u16][f32×dim]，NULL=2B）
    /// 决定必须顺序解码——供向量索引新鲜度合并层使用（图冻结于构建
    /// 时刻，缓冲新行对索引路径不可见）。非 Vector 列返回空（当前无
    /// 消费方）。
    pub fn vector_column_snapshot(&self, col: usize) -> Vec<(u64, Option<crate::types::ArcVec>)> {
        let mut out = Vec::with_capacity(self.num_rows);
        if col >= self.column_buffers.len()
            || !matches!(self.column_tags[col], ColumnTypeTag::Vector)
        {
            return out;
        }
        let buf = &self.column_buffers[col];
        // 🔑 newest-wins 去重: 同一 composite key 可能有多条（原插入 +
        // UPDATE 新版 + DELETE 墓碑，append 语义）。倒序遍历，每 key 只
        // 取最新一条——最新为墓碑/NULL 则整 key 排除。
        let mut off = 0usize;
        let mut dims: Vec<usize> = Vec::with_capacity(self.num_rows);
        let mut starts: Vec<usize> = Vec::with_capacity(self.num_rows);
        for _ in 0..self.num_rows {
            let dim = if off + 2 <= buf.len() {
                u16::from_le_bytes([buf[off], buf[off + 1]]) as usize
            } else {
                0
            };
            starts.push(off);
            dims.push(dim);
            off += 2 + dim * 4;
        }
        // 🔑 append 语义: 最新条目在数组尾部 → last-wins。
        let mut newest: std::collections::HashMap<u64, usize> =
            std::collections::HashMap::with_capacity(self.num_rows);
        for i in 0..self.num_rows {
            newest.insert(self.keys[i], i); // 后见覆盖 = 最新
        }
        // 输出按 key 首见顺序，但取的是各 key 的最新条目。
        let mut seen = std::collections::HashSet::new();
        for i in 0..self.num_rows {
            let key = self.keys[i];
            if !seen.insert(key) {
                continue;
            }
            let i = newest[&key]; // 该 key 的最新条目
            if self.deleted.get(i).copied().unwrap_or(false) {
                continue;
            }
            let is_null = self
                .null_flags
                .get(col)
                .and_then(|f| f.get(i).copied())
                .unwrap_or(true);
            let dim = dims[i];
            let start = starts[i];
            let end = start + 2 + dim * 4;
            let val = if is_null || dim == 0 || end > buf.len() {
                None
            } else {
                let floats: Vec<f32> = (0..dim)
                    .map(|k| {
                        let b = &buf[start + 2 + k * 4..start + 2 + k * 4 + 4];
                        f32::from_le_bytes([b[0], b[1], b[2], b[3]])
                    })
                    .collect();
                Some(crate::types::ArcVec::new(floats))
            };
            if let Some(v) = val {
                out.push((key, Some(v)));
            }
        }
        out
    }

    pub fn new<P: AsRef<Path>>(path: P, column_types: Vec<ColumnType>) -> Self {
        let column_tags: Vec<ColumnTypeTag> = column_types
            .iter()
            .map(ColumnTypeTag::from_column_type)
            .collect();
        let num_cols = column_types.len();
        Self {
            path: path.as_ref().to_path_buf(),
            column_types,
            column_tags,
            num_rows: 0,
            keys: Vec::new(),
            timestamps: Vec::new(),
            deleted: Vec::new(),
            column_buffers: vec![Vec::new(); num_cols],
            null_flags: vec![Vec::new(); num_cols],
            finished: false,
            key_pos: std::collections::HashMap::new(),
            compact_storage: false,
        }
    }

    /// Deep-copy snapshot of the buffered rows (round-9 flush protocol).
    /// `flush_buffer_locked` clones the live buffer, writes the segment file
    /// from the clone with NO locks held, and only then drains the flushed
    /// prefix from the live buffer under the write_buf lock — so the rows
    /// stay continuously visible to readers (never "in flight" between the
    /// buffer and the published segment).
    pub(crate) fn snapshot(&self) -> Self {
        Self {
            path: self.path.clone(),
            column_types: self.column_types.clone(),
            column_tags: self.column_tags.clone(),
            num_rows: self.num_rows,
            keys: self.keys.clone(),
            timestamps: self.timestamps.clone(),
            deleted: self.deleted.clone(),
            column_buffers: self
                .column_buffers
                .iter()
                .map(|b| b.as_slice().to_vec())
                .collect(),
            null_flags: self.null_flags.to_vec(),
            finished: false,
            // 快照只用来写段文件, 不做点查
            key_pos: std::collections::HashMap::new(),
            compact_storage: self.compact_storage,
        }
    }

    /// 缓冲区里 `key` 最新版本的位置; 不在缓冲区里为 `None`
    #[inline]
    pub(crate) fn position_of(&self, key: u64) -> Option<usize> {
        self.key_pos.get(&key).copied()
    }

    /// 记下 `key` 这一次出现的位置（调用时这一行正在入队, 它的行号就是 `num_rows`）
    #[inline]
    fn index_key(&mut self, key: u64) {
        self.key_pos.insert(key, self.num_rows);
    }

    /// Remove the first `n` rows (the flushed prefix) from the live buffer.
    /// Complements `snapshot()`: the snapshot captured exactly the first n
    /// rows in append order (concurrent appends only ever extend the tail).
    /// Variable-length columns (Text/Blob: `[len:u32][bytes]`; Vector:
    /// `[dim:u16][f32×dim]`) are re-parsed to find each prefix entry.
    pub(crate) fn drain_prefix(&mut self, n: usize) {
        let n = n.min(self.num_rows);
        if n == 0 {
            return;
        }
        self.keys.drain(..n);
        self.timestamps.drain(..n);
        self.deleted.drain(..n);
        for flags in self.null_flags.iter_mut() {
            flags.drain(..n);
        }
        for (ci, buf) in self.column_buffers.iter_mut().enumerate() {
            match self.column_tags.get(ci) {
                Some(tag) if tag.is_fixed() => {
                    let es = tag.fixed_size().max(1);
                    buf.drain(..(n * es).min(buf.len()));
                }
                Some(ColumnTypeTag::Text) | Some(ColumnTypeTag::Blob) => {
                    let mut pos = 0usize;
                    for _ in 0..n {
                        if pos + 4 > buf.len() {
                            break;
                        }
                        let len = u32::from_le_bytes([
                            buf[pos],
                            buf[pos + 1],
                            buf[pos + 2],
                            buf[pos + 3],
                        ]) as usize;
                        pos += 4 + len;
                    }
                    buf.drain(..pos.min(buf.len()));
                }
                Some(ColumnTypeTag::Vector) => {
                    let mut pos = 0usize;
                    for _ in 0..n {
                        if pos + 2 > buf.len() {
                            break;
                        }
                        let dim = u16::from_le_bytes([buf[pos], buf[pos + 1]]) as usize;
                        pos += 2 + dim * 4;
                    }
                    buf.drain(..pos.min(buf.len()));
                }
                Some(ColumnTypeTag::Spatial) => {
                    // [escape-encoded len-prefix][bincode(Geometry)] per row
                    // (see spatial_prefix_write / spatial_prefix_read).
                    let mut pos = 0usize;
                    for _ in 0..n {
                        match ColumnarSSTable::spatial_prefix_read(buf, pos) {
                            Some((len, prefix_w)) => pos += prefix_w + len,
                            None => break,
                        }
                    }
                    buf.drain(..pos.min(buf.len()));
                }
                _ => {
                    // Unknown tag — cannot parse; drop everything to avoid
                    // desynchronizing column data from keys/null_flags.
                    buf.clear();
                }
            }
        }
        self.num_rows -= n;
        // 剩下的行都往前挪了 n 格, 位置重算一遍（只在刷盘之后做, 剩下的行很少）
        self.key_pos = self.keys.iter().enumerate().map(|(i, k)| (*k, i)).collect();
    }

    /// Estimated heap bytes consumed by this builder's buffers. Used to trigger
    /// flushes based on memory pressure rather than a fixed row count.
    ///
    /// 按"还留着多少"算, 不按 capacity: `drain_prefix` 只减 len、不还容量, 按
    /// capacity 算的话缓冲区只要涨过阈值一次, 之后哪怕只剩一行也永远"满了" ——
    /// 单行 INSERT / UPDATE / DELETE 每写一行就刷一次盘, 一行一个段文件, 段数
    /// 一路上千（每行的主键检查要把这些段挨个找一遍）。
    pub fn buffered_bytes(&self) -> usize {
        let mut total = 0;
        // keys: u64 per row
        total += self.keys.len() * 8;
        // timestamps: u64 per row
        total += self.timestamps.len() * 8;
        // deleted: bool per row
        total += self.deleted.len();
        // column_buffers: raw bytes
        for buf in &self.column_buffers {
            total += buf.len();
        }
        // null_flags: bool per row per column
        for flags in &self.null_flags {
            total += flags.len();
        }
        total
    }

    /// Reject a row that a column buffer could not hold — before any buffer
    /// is touched. An error from [`Self::add_values`] / [`Self::add_row`]
    /// has to leave the builder exactly as it was: one builder serves a
    /// whole flush batch, and a row that failed halfway (keys pushed, some
    /// columns not) misaligned every row after it.
    fn check_encodable(&self, row: &[Value]) -> Result<()> {
        let unparseable = |column: &str, s: &str, what: &str| {
            let shown: String = s.chars().take(64).collect();
            StorageError::InvalidData(format!(
                "{column} column cannot store the text '{shown}{dot}': not a {what}",
                dot = if s.chars().count() > 64 { "…" } else { "" }
            ))
        };
        for (tag, value) in self.column_tags.iter().zip(row.iter()) {
            match (tag, value) {
                (ColumnTypeTag::Text, Value::Text(t)) if t.as_str().len() > u32::MAX as usize => {
                    return Err(StorageError::InvalidData(format!(
                        "Text value of {} bytes exceeds the u32 length prefix",
                        t.as_str().len()
                    )));
                }
                (ColumnTypeTag::Blob, Value::Blob(b)) if b.len() > u32::MAX as usize => {
                    return Err(StorageError::InvalidData(format!(
                        "Blob value of {} bytes exceeds the u32 length prefix",
                        b.len()
                    )));
                }
                (ColumnTypeTag::Vector, Value::Vector(v)) if v.0.len() > u16::MAX as usize => {
                    return Err(StorageError::InvalidData(format!(
                        "vector dimension {} exceeds the 65535 storage limit",
                        v.0.len()
                    )));
                }
                (ColumnTypeTag::Vector, Value::Tensor(t))
                    if t.as_f32().len() > u16::MAX as usize =>
                {
                    return Err(StorageError::InvalidData(format!(
                        "tensor dimension {} exceeds the 65535 storage limit",
                        t.as_f32().len()
                    )));
                }
                // 🔴 The timestamp / date encoders have nowhere to put a
                // string. The old defence parsed what it could and wrote 0
                // for the rest, so a `'…Z'` literal that nobody had coerced
                // turned into 1970-01-01 on disk. Rows are validated against
                // the schema before they get here; whatever still arrives
                // unparseable is refused.
                (ColumnTypeTag::Timestamp, Value::Text(s))
                    if crate::types::Timestamp::parse_iso(s).is_none() =>
                {
                    return Err(unparseable("TIMESTAMP", s, "timestamp"));
                }
                (ColumnTypeTag::Date, Value::Text(s)) if crate::types::Date::parse(s).is_none() => {
                    return Err(unparseable("DATE", s, "date"));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Add a row to the builder.
    ///
    /// `row_data` is the RawRow-encoded bytes. We parse it to extract per-column data.
    /// Add a row directly from Values — zero encoding overhead.
    /// Pushes each column value directly to the per-column buffer.
    /// No RawRow encoding/decoding needed.
    pub fn add_values(
        &mut self,
        key: u64,
        timestamp: u64,
        deleted: bool,
        row: &[Value],
    ) -> Result<()> {
        self.check_encodable(row)?;
        self.keys.push(key);
        self.index_key(key);
        self.timestamps.push(timestamp);
        self.deleted.push(deleted);

        // 🔴 Iterate the BUILDER's columns, not the row: a row may legitimately
        // be narrower than the current schema (UPDATE of a pre-ALTER row after
        // `ALTER TABLE ADD COLUMN` — the stored old row still has the old
        // width). Per-column padding with the tag's NULL encoding keeps every
        // column buffer exactly num_rows long; iterating the row instead left
        // the new column's null_flags empty and finish() panicked slicing it —
        // in the close/Drop path, aborting the process and stranding a
        // half-written directory that could not be reopened.
        for col_idx in 0..self.column_buffers.len() {
            let value = row.get(col_idx).unwrap_or(&Value::Null);
            let buf = &mut self.column_buffers[col_idx];
            // Track explicit NULL flag (authoritative; no value sentinel needed).
            self.null_flags[col_idx].push(matches!(value, Value::Null));
            match &self.column_tags[col_idx] {
                ColumnTypeTag::Integer => {
                    // An Integer column normally holds Value::Integer. But a
                    // value can be promoted to Value::Float at runtime (e.g. an
                    // arithmetic overflow like i64::MAX + 1 promotes to float).
                    // Storing 0 here (the old `_ => 0` arm) silently lost the
                    // value: after checkpoint/reopen a full scan read back 0.
                    // Store the f64's bit pattern as i64 so the bytes survive;
                    // the full-scan Integer decode then yields a positive value
                    // and the PK/row path (which uses row_format's generic
                    // bincode encoding for Float-in-Integer) recovers the float.
                    let i = match value {
                        Value::Integer(v) => *v,
                        Value::Null => i64::MIN,
                        Value::Float(f) => f.to_bits() as i64,
                        _ => 0,
                    };
                    buf.extend_from_slice(&i.to_le_bytes());
                }
                ColumnTypeTag::Float => {
                    let f = match value {
                        Value::Float(v) => *v,
                        Value::Null => f64::NAN,
                        _ => 0.0,
                    };
                    buf.extend_from_slice(&f.to_le_bytes());
                }
                ColumnTypeTag::Bool => {
                    // 1-byte storage: 0=false, 1=true, 2=NULL sentinel.
                    // (Value::Null must be distinguishable from Bool(false).)
                    let b = match value {
                        Value::Bool(v) => {
                            if *v {
                                1
                            } else {
                                0
                            }
                        }
                        _ => 2,
                    };
                    buf.push(b);
                }
                ColumnTypeTag::Timestamp => {
                    // 🔴 兜底强转（防御层）: Timestamp、整数微秒、DATE（当天
                    // 零点）、ISO 文本。文本解析得出来才进得到这里
                    // （check_encodable）；旧 `_ => 0` 把整数微秒和解析不出
                    // 的文本一样存成 1970-01-01。
                    let ts = match value {
                        Value::Timestamp(t) => t.as_micros(),
                        Value::Null => i64::MIN,
                        Value::Text(s) => crate::types::Timestamp::parse_iso(s)
                            .map(|t| t.as_micros())
                            .unwrap_or(i64::MIN),
                        Value::Integer(us) => *us,
                        Value::Date(d) => d.days() as i64 * 86_400_000_000,
                        _ => i64::MIN,
                    };
                    buf.extend_from_slice(&ts.to_le_bytes());
                }
                ColumnTypeTag::Date => {
                    // 🔴 同上: Date 列兜底接受 'YYYY-MM-DD' 文本、
                    // Timestamp（截到 UTC 日）、Integer（epoch 天数）。
                    let d = match value {
                        Value::Date(d) => d.days() as i64,
                        Value::Null => i64::MIN,
                        Value::Text(s) => crate::types::Date::parse(s)
                            .map(|d| d.days() as i64)
                            .unwrap_or(i64::MIN),
                        Value::Timestamp(t) => t.as_micros().div_euclid(86_400_000_000),
                        Value::Integer(days) => *days,
                        _ => i64::MIN,
                    };
                    buf.extend_from_slice(&d.to_le_bytes());
                }
                ColumnTypeTag::Text => {
                    // 🔑 Builder in-memory format: [len: u32 LE][bytes] per
                    // value (NULL/empty → len 0; NULLness is tracked
                    // authoritatively in null_flags). This prefix NEVER hits
                    // disk — finish() converts to the SST text layout
                    // ([null_bitmap][u32 offsets][strings]). The old u16
                    // prefix capped in-memory text at 65,534 bytes even
                    // though the on-disk format (u32 offsets) supports 4 GiB.
                    let s = match value {
                        Value::Text(t) => t.as_str(),
                        _ => "",
                    };
                    if s.len() > u32::MAX as usize {
                        return Err(StorageError::InvalidData(format!(
                            "Text value of {} bytes exceeds the u32 length prefix",
                            s.len()
                        )));
                    }
                    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
                    buf.extend_from_slice(s.as_bytes());
                }
                ColumnTypeTag::Blob => {
                    // Same builder layout as Text, but the bytes come from
                    // Value::Blob verbatim (no UTF-8 requirement).
                    let b: &[u8] = match value {
                        Value::Blob(b) => b.as_slice(),
                        _ => &[],
                    };
                    if b.len() > u32::MAX as usize {
                        return Err(StorageError::InvalidData(format!(
                            "Blob value of {} bytes exceeds the u32 length prefix",
                            b.len()
                        )));
                    }
                    buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
                    buf.extend_from_slice(b);
                }
                ColumnTypeTag::Vector => {
                    // Vector column: [dim:u16][f32×dim] per row (matches
                    // read_vectors: [null_bitmap][dim:u16][f32×dim per row]).
                    // NULL writes dim=0 so the row decodes as null/empty.
                    match value {
                        Value::Vector(v) => {
                            let floats: &[f32] = &v.0;
                            if floats.len() > u16::MAX as usize {
                                return Err(StorageError::InvalidData(format!(
                                    "vector dimension {} exceeds the 65535 storage limit",
                                    floats.len()
                                )));
                            }
                            buf.extend_from_slice(&(floats.len() as u16).to_le_bytes());
                            for f in floats {
                                buf.extend_from_slice(&f.to_le_bytes());
                            }
                        }
                        Value::Tensor(t) => {
                            let floats = t.as_f32();
                            if floats.len() > u16::MAX as usize {
                                return Err(StorageError::InvalidData(format!(
                                    "tensor dimension {} exceeds the 65535 storage limit",
                                    floats.len()
                                )));
                            }
                            buf.extend_from_slice(&(floats.len() as u16).to_le_bytes());
                            for f in floats {
                                buf.extend_from_slice(&f.to_le_bytes());
                            }
                        }
                        _ => buf.extend_from_slice(&0u16.to_le_bytes()),
                    }
                }
                ColumnTypeTag::Spatial => {
                    // Spatial column: [len-prefix][bincode(Geometry)] per row
                    // (matches read_spatial). NULL writes len=0. The prefix is
                    // escape-encoded (0xFFFF → u32 follows) so geometries
                    // beyond 64KB no longer truncate to NULL — a 70K-point
                    // LineString read back None after checkpoint+reopen.
                    match value {
                        Value::Spatial(g) => {
                            let bytes = bincode::serialize(&**g).unwrap_or_default();
                            ColumnarSSTable::spatial_prefix_write(buf, bytes.len());
                            buf.extend_from_slice(&bytes);
                        }
                        _ => ColumnarSSTable::spatial_prefix_write(buf, 0),
                    }
                }
            }
        }
        self.num_rows += 1;
        Ok(())
    }

    /// Add a row from pre-encoded column bytes (no Value construction).
    /// Each entry is the raw bytes for that column (already in the on-disk format:
    /// i64/LE, f64/LE, bool byte, or u16-len + UTF8 for text). Avoids Vec<Value>
    /// allocation during compaction — the dominant memory cost (was 100MB for 300K rows).
    pub fn add_values_raw(
        &mut self,
        key: u64,
        timestamp: u64,
        deleted: bool,
        col_raw: &[&[u8]],
    ) -> Result<()> {
        self.keys.push(key);
        self.index_key(key);
        self.timestamps.push(timestamp);
        self.deleted.push(deleted);
        for (col_idx, bytes) in col_raw.iter().enumerate() {
            // Infer the NULL flag from the column's encoded bytes so the
            // authoritative null_bitmap stays correct for raw-merge paths
            // (which bypass add_values' per-Value NULL tracking).
            let is_null = match self.column_tags.get(col_idx) {
                Some(crate::storage::lsm::columnar::ColumnTypeTag::Vector) => {
                    // dim:u16 == 0 ⇒ NULL
                    bytes.len() >= 2 && u16::from_le_bytes([bytes[0], bytes[1]]) == 0
                }
                Some(crate::storage::lsm::columnar::ColumnTypeTag::Spatial) => {
                    // len:u16 == 0 ⇒ NULL
                    bytes.len() >= 2 && u16::from_le_bytes([bytes[0], bytes[1]]) == 0
                }
                _ => false,
            };
            self.null_flags[col_idx].push(is_null);
            self.column_buffers[col_idx].extend_from_slice(bytes);
        }
        self.num_rows += 1;
        Ok(())
    }

    /// Like add_values_raw, but accepts explicit per-cell NULL flags.
    ///
    /// The plain add_values_raw can only infer NULL for Vector/Spatial columns
    /// (from dim/len==0); Fixed and Text columns have no in-band NULL marker, so
    /// NULLs written via the raw path were stored as their sentinel bytes
    /// (i64::MIN / empty string) with is_null=false — corrupting NULLs across a
    /// merge. This variant takes the authoritative null flag per column from the
    /// source segment's FixedSegment/TextSegment::is_null(), preserving NULLs.
    pub fn add_values_raw_with_nulls(
        &mut self,
        key: u64,
        timestamp: u64,
        deleted: bool,
        col_raw: &[&[u8]],
        col_nulls: &[bool],
    ) -> Result<()> {
        self.keys.push(key);
        self.index_key(key);
        self.timestamps.push(timestamp);
        self.deleted.push(deleted);
        for (col_idx, bytes) in col_raw.iter().enumerate() {
            // Explicit NULL flag wins; fall back to byte-inference for any
            // column type the caller didn't cover (defensive).
            let inferred = match self.column_tags.get(col_idx) {
                Some(crate::storage::lsm::columnar::ColumnTypeTag::Vector) => {
                    bytes.len() >= 2 && u16::from_le_bytes([bytes[0], bytes[1]]) == 0
                }
                Some(crate::storage::lsm::columnar::ColumnTypeTag::Spatial) => {
                    bytes.len() >= 2 && u16::from_le_bytes([bytes[0], bytes[1]]) == 0
                }
                _ => false,
            };
            let is_null = col_nulls.get(col_idx).copied().unwrap_or(inferred);
            self.null_flags[col_idx].push(is_null);
            self.column_buffers[col_idx].extend_from_slice(bytes);
        }
        self.num_rows += 1;
        Ok(())
    }

    pub fn add_row(
        &mut self,
        key: u64,
        timestamp: u64,
        deleted: bool,
        row_data: &[u8],
    ) -> Result<()> {
        use crate::storage::row_format;
        let col_types = &self.column_types;

        // Decode the row to extract each column's value
        let row: Vec<Value> = row_format::decode(row_data, col_types)?;
        self.check_encodable(&row)?;

        self.keys.push(key);
        self.index_key(key);
        self.timestamps.push(timestamp);
        self.deleted.push(deleted);

        // 🔴 Iterate the BUILDER's columns, not the row: a row may legitimately
        // be narrower than the current schema (UPDATE of a pre-ALTER row after
        // `ALTER TABLE ADD COLUMN` — the stored old row still has the old
        // width). Per-column padding with the tag's NULL encoding keeps every
        // column buffer exactly num_rows long; iterating the row instead left
        // the new column's null_flags empty and finish() panicked slicing it —
        // in the close/Drop path, aborting the process and stranding a
        // half-written directory that could not be reopened.
        for col_idx in 0..self.column_buffers.len() {
            let value = row.get(col_idx).unwrap_or(&Value::Null);
            let buf = &mut self.column_buffers[col_idx];
            // Track explicit NULL flag (authoritative; no value sentinel needed).
            self.null_flags[col_idx].push(matches!(value, Value::Null));
            match &self.column_tags[col_idx] {
                ColumnTypeTag::Integer => {
                    let i = match value {
                        Value::Integer(v) => *v,
                        Value::Null => i64::MIN, // sentinel for null
                        _ => 0,
                    };
                    buf.extend_from_slice(&i.to_le_bytes());
                }
                ColumnTypeTag::Float => {
                    let f = match value {
                        Value::Float(v) => *v,
                        Value::Null => f64::NAN, // sentinel for null
                        _ => 0.0,
                    };
                    buf.extend_from_slice(&f.to_le_bytes());
                }
                ColumnTypeTag::Bool => {
                    let b = match value {
                        Value::Bool(v) => {
                            if *v {
                                1
                            } else {
                                0
                            }
                        }
                        _ => 2, // NULL sentinel
                    };
                    buf.push(b);
                }
                ColumnTypeTag::Timestamp => {
                    // 见 add_values 的同名臂: check_encodable 保证了文本解析得出来。
                    let ts = match value {
                        Value::Timestamp(t) => t.as_micros(),
                        Value::Null => i64::MIN,
                        Value::Text(s) => crate::types::Timestamp::parse_iso(s)
                            .map(|t| t.as_micros())
                            .unwrap_or(i64::MIN),
                        Value::Integer(us) => *us,
                        Value::Date(d) => d.days() as i64 * 86_400_000_000,
                        _ => i64::MIN,
                    };
                    buf.extend_from_slice(&ts.to_le_bytes());
                }
                ColumnTypeTag::Date => {
                    // 🔴 同上: Date 列兜底接受 'YYYY-MM-DD' 文本、
                    // Timestamp（截到 UTC 日）、Integer（epoch 天数）。
                    let d = match value {
                        Value::Date(d) => d.days() as i64,
                        Value::Null => i64::MIN,
                        Value::Text(s) => crate::types::Date::parse(s)
                            .map(|d| d.days() as i64)
                            .unwrap_or(i64::MIN),
                        Value::Timestamp(t) => t.as_micros().div_euclid(86_400_000_000),
                        Value::Integer(days) => *days,
                        _ => i64::MIN,
                    };
                    buf.extend_from_slice(&d.to_le_bytes());
                }
                ColumnTypeTag::Text => {
                    let s = match value {
                        Value::Text(t) => t.as_str().to_string(),
                        Value::Null => String::new(),
                        _ => String::new(),
                    };
                    // Builder format: [len: u32 LE][bytes] (see add_values).
                    if s.len() > u32::MAX as usize {
                        return Err(StorageError::InvalidData(format!(
                            "Text value of {} bytes exceeds the u32 length prefix",
                            s.len()
                        )));
                    }
                    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
                    buf.extend_from_slice(s.as_bytes());
                }
                ColumnTypeTag::Blob => {
                    let b: Vec<u8> = match value {
                        Value::Blob(b) => b.as_slice().to_vec(),
                        _ => Vec::new(),
                    };
                    buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
                    buf.extend_from_slice(&b);
                }
                ColumnTypeTag::Vector => {
                    let bytes = match value {
                        Value::Vector(v) => {
                            let floats: &[f32] = &v.0;
                            if floats.len() > u16::MAX as usize {
                                return Err(StorageError::InvalidData(format!(
                                    "vector dimension {} exceeds the 65535 storage limit",
                                    floats.len()
                                )));
                            }
                            let mut b = Vec::with_capacity(2 + floats.len() * 4);
                            b.extend_from_slice(&(floats.len() as u16).to_le_bytes());
                            for f in floats {
                                b.extend_from_slice(&f.to_le_bytes());
                            }
                            b
                        }
                        _ => vec![0u8; 2],
                    };
                    buf.extend_from_slice(&bytes);
                }
                ColumnTypeTag::Spatial => {
                    // Encode as WKT-like text string to match TextSegment format.
                    let wkt = match value {
                        Value::Spatial(g) => {
                            use crate::types::Geometry;
                            match **g {
                                Geometry::Point3D(ref p) => {
                                    format!("POINT({},{},{})", p.x, p.y, p.z)
                                }

                                _ => String::new(),
                            }
                        }
                        Value::Null => String::new(),
                        _ => String::new(),
                    };
                    let bytes = wkt.as_bytes();
                    let len = bytes.len().min(65535) as u16;
                    buf.extend_from_slice(&len.to_le_bytes());
                    buf.extend_from_slice(bytes);
                }
            }
        }

        self.num_rows += 1;
        Ok(())
    }

    /// Write the columnar SSTable to disk (consumes the builder).
    pub fn finish(mut self) -> Result<()> {
        self.finish_and_reset()
    }

    /// Look up the latest entry for a key in the write buffer.
    /// Returns Some(true) if tombstoned, Some(false) if live, None if not found.
    pub fn check_key(&self, key: u64) -> Option<bool> {
        for i in (0..self.num_rows).rev() {
            if self.keys[i] == key {
                return Some(self.deleted[i]);
            }
        }
        None
    }

    /// Return the newest-write liveness state for every distinct key in the
    /// buffer, as (key, is_tombstone) pairs. Used by count_live_rows to count
    /// live rows correctly (a buffered tombstone suppresses an older live row
    /// with the same key). Newest-version-wins semantics.
    pub fn latest_entries(&self) -> Vec<(u64, bool)> {
        let mut latest: std::collections::HashMap<u64, bool> =
            std::collections::HashMap::with_capacity(self.num_rows);
        for i in 0..self.num_rows {
            latest.insert(self.keys[i], self.deleted[i]);
        }
        latest.into_iter().collect()
    }

    /// Compact the in-memory buffer so each composite key appears at most once,
    /// keeping the NEWEST version (last appended = highest timestamp). Also drops
    /// any key whose newest version is a tombstone (deleted). Rows are in append
    /// order (old→new), so the last occurrence of a key wins. After this, the
    /// SSTable written by finish_and_reset() has unique keys, so find_key()
    /// binary search and single-segment scans return the correct (newest) value.
    ///
    /// This fixes the durability bug where an UPDATE (same key, newer value)
    /// followed by a flush+restart returned the OLD value: without dedup the
    /// segment held both versions and find_key picked the wrong one.
    fn dedup_keys_newest_wins(&mut self) {
        // 1. For each key, find the index of its last (newest) occurrence.
        let mut last_idx: std::collections::HashMap<u64, usize> =
            std::collections::HashMap::with_capacity(self.num_rows);
        for (i, &k) in self.keys.iter().enumerate() {
            last_idx.insert(k, i);
        }
        // 2. Build the keep-list in original order: a row is kept iff it is the
        //    newest version of its key. We DO NOT drop tombstones here — a
        //    tombstone's newest version must be preserved so read paths
        //    (is_deleted checks, newest-version-wins scans) see the deletion.
        //    Dropping them would resurrect deleted rows. Only duplicates of the
        //    SAME key (older versions) are removed.
        let keep: Vec<usize> = (0..self.num_rows)
            .filter(|&i| last_idx.get(&self.keys[i]) == Some(&i))
            .collect();
        let has_dupes = keep.len() != self.num_rows;
        if !has_dupes {
            // No duplicates, but we still need to ensure keys are sorted for
            // binary search (find_row_by_key). Check if already sorted; if so,
            // skip the expensive decode+re-add. If not, fall through to the
            // sort path below.
            let already_sorted = self.keys.windows(2).all(|w| w[0] <= w[1]);
            if already_sorted {
                return;
            }
            // Keys are unsorted — fall through to rebuild with sorting.
        }
        // 3. Decode each kept row into Vec<Value>, then reset buffers and re-add.
        //    We re-add via add_values to reuse the existing layout logic for every
        //    column type (fixed + text). Buffer is small (in-memory), so this is
        //    cheap relative to the SSTable write.
        let col_types = self.column_types.clone();
        // (key, timestamp, deleted, row) — preserve the deleted flag so a
        // tombstone's newest version stays a tombstone after rebuild.
        let mut kept_rows: Vec<(u64, u64, bool, Vec<Value>)> = Vec::with_capacity(keep.len());
        // 每个变长列解析到哪儿了: (缓冲区里的位置, 行号)。`keep` 里的行号是递增的,
        // 所以下一行从上一行停下的地方接着解析。原来每个值都从缓冲区开头重新找起,
        // 变长列上找齐 n 行要 n² 步 —— 十几万行不带序的缓冲区（几个线程同时插入时
        // 就是这样）一次刷盘要十几秒, 而且是在自动提交写锁里。
        let mut cursors: Vec<(usize, usize)> = vec![(0, 0); self.column_tags.len()];
        for &i in &keep {
            let mut row = Vec::with_capacity(col_types.len());
            for (ci, tag) in self.column_tags.iter().enumerate() {
                match tag {
                    ColumnTypeTag::Integer | ColumnTypeTag::Timestamp | ColumnTypeTag::Date => {
                        let buf = &self.column_buffers[ci];
                        let off = i * 8;
                        if off + 8 > buf.len() {
                            row.push(Value::Null);
                            continue;
                        }
                        // Use the authoritative NULL flag (not a value sentinel),
                        // so the real value i64::MIN round-trips correctly.
                        if self.null_flags.get(ci).and_then(|f| f.get(i)) == Some(&true) {
                            row.push(Value::Null);
                            continue;
                        }
                        let val = i64::from_le_bytes([
                            buf[off],
                            buf[off + 1],
                            buf[off + 2],
                            buf[off + 3],
                            buf[off + 4],
                            buf[off + 5],
                            buf[off + 6],
                            buf[off + 7],
                        ]);
                        if matches!(tag, ColumnTypeTag::Timestamp) {
                            row.push(Value::Timestamp(crate::types::Timestamp::from_micros(val)));
                        } else {
                            row.push(Value::Integer(val));
                        }
                    }
                    ColumnTypeTag::Float => {
                        let buf = &self.column_buffers[ci];
                        let off = i * 8;
                        if off + 8 > buf.len() {
                            row.push(Value::Null);
                            continue;
                        }
                        // Authoritative NULL flag (not the NaN sentinel), so a
                        // stored NaN round-trips as Float(NaN) rather than Null.
                        if self.null_flags.get(ci).and_then(|f| f.get(i)) == Some(&true) {
                            row.push(Value::Null);
                            continue;
                        }
                        let bits = u64::from_le_bytes([
                            buf[off],
                            buf[off + 1],
                            buf[off + 2],
                            buf[off + 3],
                            buf[off + 4],
                            buf[off + 5],
                            buf[off + 6],
                            buf[off + 7],
                        ]);
                        row.push(Value::Float(f64::from_bits(bits)));
                    }
                    ColumnTypeTag::Bool => {
                        let buf = &self.column_buffers[ci];
                        // Authoritative NULL flag; Bool has no value sentinel.
                        if self.null_flags.get(ci).and_then(|f| f.get(i)) == Some(&true) {
                            row.push(Value::Null);
                            continue;
                        }
                        row.push(Value::Bool(buf.get(i).copied().unwrap_or(0) != 0));
                    }
                    ColumnTypeTag::Text => {
                        // Builder layout: each row = [u32 len][bytes],
                        // concatenated (NULL = len 0 + null_flags).
                        let buf = &self.column_buffers[ci];
                        let is_null = self.null_flags.get(ci).and_then(|f| f.get(i)) == Some(&true);
                        let mut p = cursors[ci].0;
                        let mut r = cursors[ci].1;
                        let mut found = None;
                        while p + 4 <= buf.len() {
                            let len =
                                u32::from_le_bytes([buf[p], buf[p + 1], buf[p + 2], buf[p + 3]])
                                    as usize;
                            p += 4;
                            if r == i {
                                if is_null {
                                    found = Some(Value::Null);
                                } else if p + len <= buf.len() {
                                    found = Some(Value::text(
                                        String::from_utf8_lossy(&buf[p..p + len]).into_owned(),
                                    ));
                                } else {
                                    found = Some(Value::Null);
                                }
                                // 这一行读过了: 游标越过它, 下一行接着往下解析
                                p += len;
                                r += 1;
                                break;
                            }
                            p += len;
                            r += 1;
                        }
                        cursors[ci] = (p, r);
                        row.push(found.unwrap_or(Value::Null));
                    }
                    ColumnTypeTag::Blob => {
                        // Same builder layout as Text; bytes verbatim (no
                        // UTF-8 lossy conversion).
                        let buf = &self.column_buffers[ci];
                        let is_null = self.null_flags.get(ci).and_then(|f| f.get(i)) == Some(&true);
                        let mut p = cursors[ci].0;
                        let mut r = cursors[ci].1;
                        let mut found = None;
                        while p + 4 <= buf.len() {
                            let len =
                                u32::from_le_bytes([buf[p], buf[p + 1], buf[p + 2], buf[p + 3]])
                                    as usize;
                            p += 4;
                            if r == i {
                                if is_null {
                                    found = Some(Value::Null);
                                } else if p + len <= buf.len() {
                                    found = Some(Value::Blob(crate::types::ArcBytes::new(
                                        buf[p..p + len].to_vec(),
                                    )));
                                } else {
                                    found = Some(Value::Null);
                                }
                                // 这一行读过了: 游标越过它, 下一行接着往下解析
                                p += len;
                                r += 1;
                                break;
                            }
                            p += len;
                            r += 1;
                        }
                        cursors[ci] = (p, r);
                        row.push(found.unwrap_or(Value::Null));
                    }
                    ColumnTypeTag::Vector => {
                        // Vector layout: [dim:u16][f32×dim] per row, concatenated.
                        let buf = &self.column_buffers[ci];
                        let mut p = cursors[ci].0;
                        let mut r = cursors[ci].1;
                        let mut found = None;
                        while p + 2 <= buf.len() {
                            let dim = u16::from_le_bytes([buf[p], buf[p + 1]]) as usize;
                            p += 2;
                            if r == i {
                                if dim == 0 {
                                    found = Some(Value::Null);
                                } else if p + dim * 4 <= buf.len() {
                                    let mut v = Vec::with_capacity(dim);
                                    for j in 0..dim {
                                        let off = p + j * 4;
                                        v.push(f32::from_le_bytes([
                                            buf[off],
                                            buf[off + 1],
                                            buf[off + 2],
                                            buf[off + 3],
                                        ]));
                                    }
                                    found = Some(Value::Vector(crate::types::ArcVec(
                                        std::sync::Arc::from(v),
                                    )));
                                } else {
                                    found = Some(Value::Null);
                                }
                                // 这一行读过了: 游标越过它, 下一行接着往下解析
                                p += dim * 4;
                                r += 1;
                                break;
                            }
                            p += dim * 4;
                            r += 1;
                        }
                        cursors[ci] = (p, r);
                        row.push(found.unwrap_or(Value::Null));
                    }
                    ColumnTypeTag::Spatial => {
                        // Spatial layout: [escape len-prefix][bincode(Geometry)] per row.
                        let buf = &self.column_buffers[ci];
                        let mut p = cursors[ci].0;
                        let mut r = cursors[ci].1;
                        let mut found = None;
                        while p + 2 <= buf.len() {
                            let Some((len, width)) = ColumnarSSTable::spatial_prefix_read(buf, p)
                            else {
                                found = Some(Value::Null);
                                break;
                            };
                            p += width;
                            if r == i {
                                if len == 0 || p + len > buf.len() {
                                    found = Some(Value::Null);
                                } else {
                                    match bincode::deserialize::<crate::types::Geometry>(
                                        &buf[p..p + len],
                                    ) {
                                        Ok(g) => {
                                            found = Some(Value::Spatial(std::boxed::Box::new(g)))
                                        }
                                        Err(_) => found = Some(Value::Null),
                                    }
                                }
                                // 这一行读过了: 游标越过它, 下一行接着往下解析
                                p += len;
                                r += 1;
                                break;
                            }
                            p += len;
                            r += 1;
                        }
                        cursors[ci] = (p, r);
                        row.push(found.unwrap_or(Value::Null));
                    }
                };
            }
            kept_rows.push((self.keys[i], self.timestamps[i], self.deleted[i], row));
        }
        // 4. Reset buffers and re-add the deduplicated rows.
        self.keys.clear();
        self.key_pos.clear();
        self.timestamps.clear();
        self.deleted.clear();
        for b in self.column_buffers.iter_mut() {
            b.clear();
        }
        for f in self.null_flags.iter_mut() {
            f.clear();
        }
        self.num_rows = 0;
        // 🔑 Sort by key (ascending) before re-adding. find_row_by_key and
        // find_fence_range both use binary search, which requires sorted keys.
        // Without sorting, segments in append order (e.g. after UPDATE appends
        // a newer version of an earlier key) would have non-monotonic keys,
        // causing point lookups to miss rows that exist in the segment.
        kept_rows.sort_unstable_by_key(|(key, _, _, _)| *key);
        for (key, ts, deleted, row) in kept_rows {
            // Re-add using the SAME encoding + the preserved deleted flag. A
            // tombstone's newest version must be re-added with deleted=true so
            // read paths (is_deleted, newest-version-wins) still see the deletion.
            let _ = self.add_values(key, ts, deleted, &row);
        }
    }

    pub fn finish_and_reset(&mut self) -> Result<()> {
        if self.finished {
            return Ok(());
        }
        if self.num_rows == 0 {
            return Ok(());
        }

        // 🔑 Dedup same-key rows BEFORE writing (newest-version-wins). An UPDATE
        // appends a newer row with the SAME composite key; if both versions are
        // written to the SSTable, find_key() binary search returns an arbitrary
        // one (often the older), so reads after a flush/restart see stale data.
        // Keep only the LAST occurrence of each key (rows are in append order =
        // old→new, so last is newest). Tombstones count as a version too — if a
        // key's newest version is a tombstone, the key is dropped entirely here
        // (no live row), which is correct for a flushed segment.
        if self.num_rows > 1 {
            self.dedup_keys_newest_wins();
        }
        let num_rows = self.num_rows;
        if num_rows == 0 {
            return Ok(());
        }
        let num_cols = self.column_tags.len();

        // Build column segments with null bitmaps
        let mut segments: Vec<Vec<u8>> = Vec::with_capacity(num_cols);
        for col_idx in 0..num_cols {
            let tag = &self.column_tags[col_idx];
            let raw = &self.column_buffers[col_idx];
            let null_bytes = num_rows.div_ceil(8);
            let mut seg = Vec::with_capacity(null_bytes + raw.len());

            if tag.is_fixed() {
                // Fixed segment: [null_bitmap] [data]
                let mut nulls = vec![0u8; null_bytes];
                let elem_size = tag.fixed_size();
                // NULL bitmap is authoritative (tracked at encode time). This
                // avoids the i64::MIN / f64::NAN value-sentinel collision, so
                // those exact values can be stored without being mistaken for NULL.
                let _ = elem_size;
                let null_flags = &self.null_flags[col_idx];
                for row_idx in 0..num_rows {
                    if row_idx < null_flags.len() && null_flags[row_idx] {
                        nulls[row_idx / 8] |= 1 << (row_idx % 8);
                    }
                }
                seg.extend_from_slice(&nulls);
                seg.extend_from_slice(raw);
            } else if matches!(tag, ColumnTypeTag::Text | ColumnTypeTag::Blob) {
                // Text segment: [null_bitmap] [offsets] [string_data]
                // (Blob rides the same layout — bytes are bytes)
                // Raw buffer format: [(len: u32 LE, bytes)] repeated (the
                // builder's in-memory layout). NULLness is authoritative in
                // null_flags (tracked at add_values/add_row time), so NULL
                // rows carry len 0 with no bytes — preserved regardless of
                // how the raw bytes were produced (dedup re-add, raw merge).
                let mut nulls = vec![0u8; null_bytes];
                let mut offsets = Vec::with_capacity((num_rows + 1) * 4);
                let mut str_data = Vec::new();
                let mut current_offset = 0u32;
                let null_flags = &self.null_flags[col_idx];

                let mut pos = 0usize;
                for row_idx in 0..num_rows {
                    if pos + 4 > raw.len() {
                        break;
                    }
                    let len =
                        u32::from_le_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]])
                            as usize;
                    pos += 4;
                    let is_null = null_flags.get(row_idx).copied().unwrap_or(false);
                    if is_null {
                        nulls[row_idx / 8] |= 1 << (row_idx % 8);
                        offsets.push(current_offset);
                        // NULL rows carry len 0 (no bytes to skip).
                        pos += len;
                        continue;
                    }
                    offsets.push(current_offset);
                    if pos + len <= raw.len() {
                        str_data.extend_from_slice(&raw[pos..pos + len]);
                        current_offset += len as u32;
                    }
                    pos += len;
                }
                offsets.push(current_offset);

                seg.extend_from_slice(&nulls);
                for off in &offsets {
                    seg.extend_from_slice(&off.to_le_bytes());
                }
                seg.extend_from_slice(&str_data);
            } else if matches!(tag, ColumnTypeTag::Vector) {
                // Vector segment: [null_bitmap][dim:u16][f32×dim per row].
                // The raw buffer holds [dim:u16][f32×dim] per row (from
                // add_values). Re-pack to a uniform dim so read_vectors can
                // use a fixed stride. Missing/NULL rows get zero-filled.
                let mut nulls = vec![0u8; null_bytes];
                // First pass: determine the column's dimension (max over rows).
                let mut col_dim: usize = 0;
                let mut row_dims: Vec<usize> = Vec::with_capacity(num_rows);
                {
                    let mut pos = 0usize;
                    for row_idx in 0..num_rows {
                        if pos + 2 > raw.len() {
                            row_dims.push(0);
                            continue;
                        }
                        let d = u16::from_le_bytes([raw[pos], raw[pos + 1]]) as usize;
                        if d == 0 {
                            nulls[row_idx / 8] |= 1 << (row_idx % 8);
                            row_dims.push(0);
                        } else {
                            if d > col_dim {
                                col_dim = d;
                            }
                            row_dims.push(d);
                        }
                        pos += 2 + d * 4;
                    }
                }
                seg.extend_from_slice(&nulls);
                seg.extend_from_slice(&(col_dim as u16).to_le_bytes());
                // Second pass: emit col_dim f32 per row (pad shorter/missing).
                let mut pos = 0usize;
                for row_idx in 0..num_rows {
                    let d = row_dims[row_idx];
                    let mut vals = vec![0f32; col_dim];
                    if d > 0 && pos + 2 <= raw.len() {
                        // raw[pos..pos+2] is dim (already read); data follows.
                        let base = pos + 2;
                        for j in 0..d.min(col_dim) {
                            let off = base + j * 4;
                            if off + 4 <= raw.len() {
                                vals[j] = f32::from_le_bytes([
                                    raw[off],
                                    raw[off + 1],
                                    raw[off + 2],
                                    raw[off + 3],
                                ]);
                            }
                        }
                    }
                    for v in &vals {
                        seg.extend_from_slice(&v.to_le_bytes());
                    }
                    pos += 2 + d * 4;
                }
            } else {
                // Spatial (and any other variable column): [null_bitmap]
                // then [len:u16][bytes] per row. The raw buffer already holds
                // [len:u16][bytes] per row from add_values; copy as-is.
                let nulls = vec![0u8; null_bytes];
                seg.extend_from_slice(&nulls);
                seg.extend_from_slice(raw);
            }

            segments.push(seg);
        }

        // Build row map
        let (rm_size, _, _, _deleted_len) = RowMap::compute_sizes(num_rows);
        let mut row_map = vec![0u8; rm_size];

        // Keys
        for (i, k) in self.keys.iter().enumerate() {
            let off = i * 8;
            row_map[off..off + 8].copy_from_slice(&k.to_le_bytes());
        }
        // Timestamps
        let ts_off = num_rows * 8;
        for (i, ts) in self.timestamps.iter().enumerate() {
            let off = ts_off + i * 8;
            row_map[off..off + 8].copy_from_slice(&ts.to_le_bytes());
        }
        // Deleted bitset
        let del_off = num_rows * 16;
        for (i, d) in self.deleted.iter().enumerate() {
            if *d {
                row_map[del_off + i / 8] |= 1 << (i % 8);
            }
        }

        // Build entire file in memory, then write atomically.
        // Avoids BufWriter + mmap interaction issues on macOS for small files.
        let ci_offset = HEADER_SIZE as u64;
        let ci_size = num_cols * COLUMN_INDEX_ENTRY_SIZE;
        let segments_start = HEADER_SIZE + ci_size;
        // Compress segments + compute column index entries
        let mut compressed_segs: Vec<Vec<u8>> = Vec::with_capacity(num_cols);
        let mut column_entries = Vec::with_capacity(num_cols);
        let mut current_offset = segments_start as u64;
        for (col_idx, seg) in segments.iter().enumerate() {
            // 🔑 Store FIXED and TEXT columns UNCOMPRESSED so that:
            // - read_fixed_i64_at can do O(1) direct byte reads for point queries
            // - read_text_paged can read raw offsets/strings from the file
            //   without Snappy decompression (page-level text cache).
            // Text data doesn't compress well (varied UTF-8), and the page-level
            // cache needs raw bytes. Spatial columns are still compressed.
            let is_fixed = col_idx < self.column_tags.len() && self.column_tags[col_idx].is_fixed();
            let is_text = col_idx < self.column_tags.len()
                && matches!(self.column_tags[col_idx], ColumnTypeTag::Text);
            // Vector columns are always stored raw: f32 embeddings compress by
            // only ~8% (exponent bytes repeat), while whole-column
            // compression turns every point read — PK lookups, ORDER BY …
            // LIMIT, and the ANN re-rank's candidate fetch — into a full
            // decompression (~400ms for a 300MB segment; p95 of indexed
            // vector queries went 33ms → 460ms). Raw keeps read_vector_at O(1).
            let is_vector = col_idx < self.column_tags.len()
                && matches!(self.column_tags[col_idx], ColumnTypeTag::Vector);
            // 🚀 compact_storage 模式：Fixed/Text 列也尝试 Snappy 压缩。
            // 默认 false（高性能 O(1) 点查），for_edge/robotics/embodied 设 true。
            let store_uncompressed = ((is_fixed || is_text) && !self.compact_storage) || is_vector;
            let seg_data: Vec<u8> = if store_uncompressed {
                // Store uncompressed — enables O(1)/page-level reads.
                let mut out = Vec::with_capacity(1 + seg.len());
                out.push(0u8); // flag: uncompressed
                out.extend_from_slice(seg);
                out
            } else if self.compact_storage && is_fixed {
                // 🚀 P1（暂缓 gorilla 编码）: 直接用分页 zstd（flag=3）。
                // gorilla delta/XOR 对 UPDATE 后非单调数据会产生错误解码，
                // 且 compaction/merge 场景下 null_flags 不可靠。
                // 保留 flag=4/5/6 解码路径供未来修复后启用。
                {
                    // Fallback: 分页 zstd（flag=3）
                    // 🚀 分页压缩（flag=3）：Fixed 列按 ~8KB 切 page，每页独立 zstd。
                    // 点读只需解压 1 个 page（~8KB → ~10µs）而非整列（~16MB → ~10ms）。
                    let page_target = PAGED_PAGE_TARGET;
                    let mut pages: Vec<Vec<u8>> = Vec::new();
                    let mut off = 0;
                    while off < seg.len() {
                        let end = (off + page_target).min(seg.len());
                        let chunk = &seg[off..end];
                        pages.push(zstd::encode_all(chunk, 1).unwrap_or_else(|_| chunk.to_vec()));
                        off = end;
                    }
                    let total_compressed: usize = pages.iter().map(|p| p.len()).sum();
                    let overhead = 1 + 4 + pages.len() * 4;
                    if total_compressed + overhead < seg.len() {
                        let mut out = Vec::with_capacity(overhead + total_compressed);
                        out.push(3u8);
                        out.extend_from_slice(&(pages.len() as u32).to_le_bytes());
                        for p in &pages {
                            out.extend_from_slice(&(p.len() as u32).to_le_bytes());
                        }
                        for p in &pages {
                            out.extend_from_slice(p);
                        }
                        out
                    } else {
                        let mut out = Vec::with_capacity(1 + seg.len());
                        out.push(0u8);
                        out.extend_from_slice(seg);
                        out
                    }
                } // end lightweight fallback
            } else if self.compact_storage {
                // compact 模式 Text/Vector/Spatial：整列 zstd
                let compressed =
                    zstd::encode_all(seg.as_slice(), 1).unwrap_or_else(|_| seg.to_vec());
                if compressed.len() + 1 < seg.len() {
                    let mut out = Vec::with_capacity(1 + compressed.len());
                    out.push(2u8);
                    out.extend_from_slice(&compressed);
                    out
                } else {
                    let mut out = Vec::with_capacity(1 + seg.len());
                    out.push(0u8);
                    out.extend_from_slice(seg);
                    out
                }
            } else {
                // Vector/Spatial: Snappy compression
                let compressed = snap::raw::Encoder::new()
                    .compress_vec(seg)
                    .unwrap_or_else(|_| seg.clone());
                if compressed.len() + 1 < seg.len() {
                    let mut out = Vec::with_capacity(1 + compressed.len());
                    out.push(1u8); // flag: Snappy compressed
                    out.extend_from_slice(&compressed);
                    out
                } else {
                    let mut out = Vec::with_capacity(1 + seg.len());
                    out.push(0u8); // flag: uncompressed
                    out.extend_from_slice(seg);
                    out
                }
            };
            let size = seg_data.len() as u64;
            column_entries.push(ColumnIndexEntry {
                offset: current_offset,
                size,
            });
            current_offset += size;
            compressed_segs.push(seg_data);
        }
        let row_map_offset = current_offset;

        // Pre-compute total size and allocate buffer
        let data_end = row_map_offset as usize + row_map.len();
        let block_count = data_end.div_ceil(CHECKSUM_BLOCK);
        let total_size = data_end + block_count * 8 + FOOTER_SIZE;
        let mut buf = Vec::with_capacity(total_size);

        // Header
        let mut header_tags = [0u8; MAX_COLUMNS];
        for (i, tag) in self.column_tags.iter().enumerate() {
            header_tags[i] = *tag as u8;
        }
        let header = ColumnarHeader {
            num_rows: num_rows as u32,
            num_columns: num_cols as u16,
            column_tags: header_tags,
            checksummed: true,
        };
        buf.extend_from_slice(&header.serialize());

        // Column index
        for entry in &column_entries {
            buf.extend_from_slice(&entry.offset.to_le_bytes());
            buf.extend_from_slice(&entry.size.to_le_bytes());
        }

        // Column segments (compressed)
        for seg in &compressed_segs {
            buf.extend_from_slice(seg);
        }

        // Row map
        buf.extend_from_slice(&row_map);

        // 🔴 0.18.8: checksum trailer — one xxh3-64 per 4 KiB block of
        // everything above, seeded with the block's index (see
        // `CHECKSUM_BLOCK`). The footer and the trailer itself are tied to
        // the rest by the file's length and by the header, which is block 0.
        debug_assert_eq!(buf.len(), data_end);
        for block in 0..block_count {
            let start = block * CHECKSUM_BLOCK;
            let end = (start + CHECKSUM_BLOCK).min(data_end);
            let sum = xxhash_rust::xxh3::xxh3_64_with_seed(&buf[start..end], block as u64);
            buf.extend_from_slice(&sum.to_le_bytes());
        }

        // Footer
        let mut footer = [0u8; FOOTER_SIZE];
        footer[0..8].copy_from_slice(&ci_offset.to_le_bytes());
        footer[8..16].copy_from_slice(&row_map_offset.to_le_bytes());
        footer[16..20].copy_from_slice(&COLUMNAR_MAGIC.to_le_bytes());
        buf.extend_from_slice(&footer);

        // Atomic publish via temp-file + rename: write the full buffer to a
        // sibling temp file, fsync it, then atomically rename onto the final
        // path. This guarantees that any concurrent reader (mmap-based) either
        // sees the previous complete file or the new complete file — never a
        // half-written one (which was the root cause of the mmap index-out-of-
        // bounds panics on repeated finalize). Rename also lets us drop the
        // per-finalize fsync of the *live* file: durability is provided by the
        // WAL checkpoint path, and the temp-file fsync is what makes rename
        // crash-safe on POSIX.
        let final_path = self.path.clone();
        let dir = final_path
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."));
        let tmp_path = dir.join(format!(
            ".{}.tmp",
            final_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("col.tmp")
        ));
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(&buf)?;
        writer.flush()?;
        // fsync the temp file so the rename is durable across crashes.
        writer.get_ref().sync_all()?;
        drop(writer);
        // Atomic publish. On POSIX, rename guarantees readers see the new file
        // in its entirety once the syscall returns.
        std::fs::rename(&tmp_path, &final_path)?;
        // 🔑 fsync parent directory to make the rename durable across crashes.
        crate::fsync_dir(&final_path);

        // Success: clear internal state (data is now on disk)
        // Reset finished to false so the builder can be reused for new data.
        self.finished = false;
        self.num_rows = 0;
        self.keys.clear();
        self.key_pos.clear();
        self.timestamps.clear();
        self.deleted.clear();
        self.column_buffers = vec![Vec::new(); num_cols];

        Ok(())
    }
}

// ── Tests ──────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Value;
    use tempfile::TempDir;

    fn make_test_row(id: i64, name: &str, amount: f64, region: &str) -> Vec<Value> {
        vec![
            Value::Integer(id),
            Value::Text(crate::types::ArcString(std::sync::Arc::from(name))),
            Value::Float(amount),
            Value::Text(crate::types::ArcString(std::sync::Arc::from(region))),
        ]
    }

    #[test]
    #[cfg_attr(
        target_os = "macos",
        ignore = "macOS mmap coherence issue with files < page size"
    )]
    fn test_columnar_build_and_read() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.col.sst");

        let col_types = vec![
            ColumnType::Integer,
            ColumnType::Text,
            ColumnType::Float,
            ColumnType::Text,
        ];

        // Build
        let mut builder = ColumnarSSTableBuilder::new(&path, col_types.clone());
        let rows = vec![
            (1u64, 100u64, false, make_test_row(1, "Alice", 99.5, "US")),
            (2, 101, false, make_test_row(2, "Bob", 50.0, "EU")),
            (3, 102, false, make_test_row(3, "Carol", 75.0, "US")),
            (4, 103, true, make_test_row(4, "Dave", 0.0, "EU")), // deleted
        ];

        for (key, ts, del, row) in &rows {
            let encoded = crate::storage::row_format::encode(row, &col_types).unwrap();
            builder.add_row(*key, *ts, *del, &encoded).unwrap();
        }
        builder.finish().unwrap();

        // Verify file exists and is recognized
        assert!(ColumnarSSTable::is_columnar(&path));

        // Read
        let col_sst = ColumnarSSTable::open(&path).unwrap();
        assert_eq!(col_sst.num_rows, 4);
        assert_eq!(col_sst.column_tags.len(), 4);

        // Check row map — load full keys for accurate key() access.
        col_sst.load_full_keys().unwrap();
        assert_eq!(col_sst.row_map.key(0), 1);
        assert_eq!(col_sst.row_map.key(3), 4);
        assert!(!col_sst.row_map.is_deleted(0));
        assert!(col_sst.row_map.is_deleted(3));

        // Read id column (fixed i64)
        let id_seg = col_sst.read_fixed_i64(0).unwrap();
        assert_eq!(id_seg.get_i64(0), Some(1));
        assert_eq!(id_seg.get_i64(1), Some(2));
        assert_eq!(id_seg.get_i64(2), Some(3));
        assert_eq!(id_seg.get_i64(3), Some(4));

        // Read amount column (fixed f64)
        let amt_seg = col_sst.read_fixed_f64(2).unwrap();
        assert_eq!(amt_seg.get_f64(0), Some(99.5));
        assert_eq!(amt_seg.get_f64(1), Some(50.0));

        // Read region column (text)
        let reg_seg = col_sst.read_text(3).unwrap();
        assert_eq!(reg_seg.get_str(0), Some("US"));
        assert_eq!(reg_seg.get_str(1), Some("EU"));
        assert_eq!(reg_seg.get_str(2), Some("US"));
        assert_eq!(reg_seg.get_str(3), Some("EU"));
    }

    #[test]
    fn test_columnar_roundtrip_300k() {
        // Test with a larger dataset to verify no data corruption
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("large.col.sst");

        let col_types = vec![
            ColumnType::Integer,
            ColumnType::Text,
            ColumnType::Float,
            ColumnType::Text,
        ];

        let n = 10000;
        let mut builder = ColumnarSSTableBuilder::new(&path, col_types.clone());

        for i in 0..n {
            let region = if i % 3 == 0 { "US" } else { "EU" };
            let row = vec![
                Value::Integer(i as i64),
                Value::Text(crate::types::ArcString(std::sync::Arc::from(format!(
                    "cust_{}",
                    i % 100
                )))),
                Value::Float(i as f64 * 1.5),
                Value::Text(crate::types::ArcString(std::sync::Arc::from(region))),
            ];
            let encoded = crate::storage::row_format::encode(&row, &col_types).unwrap();
            builder
                .add_row(i as u64, i as u64 + 1000, i % 7 == 0, &encoded)
                .unwrap();
        }
        builder.finish().unwrap();

        let col_sst = ColumnarSSTable::open(&path).unwrap();
        assert_eq!(col_sst.num_rows, n);

        // Spot-check
        let id_seg = col_sst.read_fixed_i64(0).unwrap();
        let amt_seg = col_sst.read_fixed_f64(2).unwrap();
        let reg_seg = col_sst.read_text(3).unwrap();

        for i in 0..n {
            assert_eq!(id_seg.get_i64(i), Some(i as i64), "id mismatch at {}", i);
            let expected_amt = i as f64 * 1.5;
            let got_amt = amt_seg.get_f64(i).unwrap();
            assert!(
                (got_amt - expected_amt).abs() < 0.001,
                "amount mismatch at {}",
                i
            );
            let expected_reg = if i % 3 == 0 { "US" } else { "EU" };
            assert_eq!(
                reg_seg.get_str(i),
                Some(expected_reg),
                "region mismatch at {}",
                i
            );
        }
    }

    /// Round-9 flush protocol: `snapshot()` + `drain_prefix(n)` must keep the
    /// live builder's column buffers exactly in sync with keys/null_flags for
    /// EVERY column layout (fixed, text/blob, vector, spatial). A mis-parsed
    /// prefix in any variable-length column silently shifts that column's
    /// values across rows — data corruption, not an error.
    #[test]
    fn snapshot_and_drain_prefix_preserve_all_column_layouts() {
        use crate::types::{ArcBytes, ArcString, ArcVec};
        let col_types = vec![
            ColumnType::Integer,   // fixed 8B
            ColumnType::Text,      // [len u32][bytes]
            ColumnType::Tensor(3), // [dim u16][f32×dim]
            ColumnType::Blob,      // [len u32][bytes]
            ColumnType::Boolean,   // fixed 1B
        ];
        let mut b = ColumnarSSTableBuilder::new("/tmp/does-not-matter.sst", col_types.clone());
        let rows: Vec<Vec<Value>> = (0..5)
            .map(|i: i64| {
                vec![
                    Value::Integer(i),
                    Value::Text(ArcString(std::sync::Arc::from(format!("row-{i}-tail")))),
                    Value::Vector(ArcVec::new(vec![i as f32, 2.0, 3.0])),
                    Value::Blob(ArcBytes::new(vec![0xAA; (i + 1) as usize])), // variable per row
                    Value::Bool(i % 2 == 0),
                ]
            })
            .collect();
        for (i, row) in rows.iter().enumerate() {
            b.add_values(100 + i as u64, 1000 + i as u64, false, row)
                .unwrap();
        }
        // Concurrent append AFTER the snapshot point (rows the flush must NOT
        // touch — they stay live in the buffer).
        b.add_values(200, 2000, false, &rows[4]).unwrap();

        let n = 5;
        let mut snap = b.snapshot();
        assert_eq!(snap.num_rows, 6, "snapshot must capture the live buffer");
        snap.drain_prefix(1); // snapshot keeps everything; drain only on live
        assert_eq!(snap.num_rows, 5);

        b.drain_prefix(n);
        assert_eq!(b.num_rows, 1, "only the post-snapshot row remains");
        assert_eq!(b.keys, vec![200u64]);
        assert_eq!(b.deleted, vec![false]);
        assert_eq!(b.null_flags[0], vec![false]);

        // Column buffers must still decode the surviving row correctly.
        let key_ts = (b.keys[0], b.timestamps[0]);
        assert_eq!(key_ts, (200, 2000));
        // Integer column: 8 bytes for the one remaining row.
        assert_eq!(b.column_buffers[0].len(), 8);
        let i = i64::from_le_bytes(b.column_buffers[0][0..8].try_into().unwrap());
        assert_eq!(i, 4);
        // Text column: [len][bytes] of "row-4-tail".
        let t = &b.column_buffers[1];
        let len = u32::from_le_bytes(t[0..4].try_into().unwrap()) as usize;
        assert_eq!(len, "row-4-tail".len());
        assert_eq!(&t[4..4 + len], b"row-4-tail");
        // Vector column: [dim=3][12 bytes].
        let v = &b.column_buffers[2];
        assert_eq!(v.len(), 2 + 3 * 4);
        assert_eq!(u16::from_le_bytes(v[0..2].try_into().unwrap()), 3);
        // Blob column: 5 payload bytes (i=4 → i+1).
        let bl = &b.column_buffers[3];
        let blen = u32::from_le_bytes(bl[0..4].try_into().unwrap()) as usize;
        assert_eq!(blen, 5);
        assert_eq!(bl[4..].len(), 5);
        // Bool column: exactly 1 byte.
        assert_eq!(b.column_buffers[4].len(), 1);
        assert_eq!(b.column_buffers[4][0], 1); // i=4 → even → true
    }

    /// Round-11: drain_prefix must parse the degenerate variable-length
    /// entries exactly — a NULL vector (dim=0 → 2 bytes), an empty text
    /// (len=0 → 4 bytes), a NULL text (len=0 + null flag) and a >64KB
    /// spatial geometry (escape-encoded 0xFFFF + u32 length). A one-byte
    /// mis-parse silently shifts that column's values across ALL later rows.
    #[test]
    fn drain_prefix_handles_degenerate_var_entries() {
        use crate::types::{ArcString, ArcVec};
        let col_types = vec![ColumnType::Integer, ColumnType::Text, ColumnType::Tensor(2)];
        let mut b = ColumnarSSTableBuilder::new("/tmp/x.sst", col_types);
        let mk = |id: i64, t: Value, v: Value| vec![Value::Integer(id), t, v];
        // 5 prefix rows with degenerate shapes, then one survivor row.
        let rows = [
            mk(
                1,
                Value::Text(ArcString(std::sync::Arc::from(""))),
                Value::Vector(ArcVec::new(vec![1.0, 2.0])),
            ), // empty text
            mk(2, Value::Null, Value::Null), // NULL text (len 0 + flag) + NULL vector
            mk(
                3,
                Value::Text(ArcString(std::sync::Arc::from("abc"))),
                Value::Null,
            ), // NULL vector after live text
            mk(4, Value::Null, Value::Vector(ArcVec::new(vec![3.0, 4.0]))),
            mk(
                5,
                Value::Text(ArcString(std::sync::Arc::from("hello"))),
                Value::Vector(ArcVec::new(vec![5.0, 6.0])),
            ),
        ];
        for (i, row) in rows.iter().enumerate() {
            b.add_values(10 + i as u64, 100 + i as u64, false, row)
                .unwrap();
        }
        b.add_values(
            99,
            999,
            false,
            &mk(
                9,
                Value::Text(ArcString(std::sync::Arc::from("tail"))),
                Value::Vector(ArcVec::new(vec![9.0, 9.0])),
            ),
        )
        .unwrap();
        assert_eq!(b.num_rows, 6);

        b.drain_prefix(5);
        assert_eq!(b.num_rows, 1, "only the survivor remains");
        assert_eq!(b.keys, vec![99u64]);
        // Integer column: one 8-byte row.
        assert_eq!(b.column_buffers[0].len(), 8);
        // Text column: [len=4]["tail"] — the NULL/empty prefix entries were
        // all parsed and drained exactly (4 + 4 + 4 + 4 + 4 = 20 bytes gone).
        let t = &b.column_buffers[1];
        let len = u32::from_le_bytes(t[0..4].try_into().unwrap()) as usize;
        assert_eq!(len, 4);
        assert_eq!(&t[4..8], b"tail");
        // Vector column: [dim=2][8 bytes].
        let v = &b.column_buffers[2];
        assert_eq!(v.len(), 2 + 2 * 4);
        assert_eq!(u16::from_le_bytes(v[0..2].try_into().unwrap()), 2);
    }

    /// 刚从盘上打开的段, key 数组与时间戳数组都是惰性加载的。8 个线程同时做这个段
    /// 的第一次加载（`KeyOrderCursor::new` 与合并游标 `MergeCursor` 都走这两个加载
    /// 函数）, 每个线程读到的 key 与时间戳都必须是文件里的那一份。
    ///
    /// 竞争本身要 ThreadSanitizer 才看得见（修复前这条测试在普通构建下也通过）:
    /// `RUSTFLAGS="-Zsanitizer=thread" cargo +nightly test --target <主机三元组> --lib
    /// concurrent_first_scans_publish_lazy_arrays_once`
    #[test]
    fn concurrent_first_scans_publish_lazy_arrays_once() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("lazy.col.sst");
        let col_types = vec![ColumnType::Integer, ColumnType::Integer];
        let n = 2_000u64;
        let mut builder = ColumnarSSTableBuilder::new(&path, col_types.clone());
        for i in 0..n {
            let row = vec![Value::Integer(i as i64), Value::Integer((i % 13) as i64)];
            let encoded = crate::storage::row_format::encode(&row, &col_types).unwrap();
            builder
                .add_row(i * 7 + 1, 1_000 + i, false, &encoded)
                .unwrap();
        }
        builder.finish().unwrap();

        let sst = Arc::new(ColumnarSSTable::open(&path).unwrap());
        assert!(
            !sst.row_map.has_full_keys_loaded(),
            "keys load lazily on open"
        );
        assert!(
            !sst.row_map.has_timestamps_loaded(),
            "timestamps load lazily on open"
        );

        let barrier = Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let sst = Arc::clone(&sst);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    sst.load_full_keys().unwrap();
                    sst.load_all_timestamps().unwrap();
                    for i in 0..n as usize {
                        assert_eq!(sst.row_map.key_opt(i), Some(i as u64 * 7 + 1), "key {i}");
                        assert_eq!(sst.row_map.timestamp_loaded(i), 1_000 + i as u64, "ts {i}");
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(sst.debug_resident_bytes().1, n as usize * 8);
    }

    /// 超过 8 MiB 的段文件打开时整个文件的缓冲是空的, `ensure_file_data_loaded` 在第一次
    /// 用到时补读。8 个线程同时触发这一步, 每个线程读到的都必须是文件里的那一份, 而且
    /// 只发布一份。此前这里是 `unsafe` 指针写的"再查一次、然后写", 与 `load_full_keys`
    /// 修复之前是同一种竞争（同时写入时后写的先 drop 掉先写的那份, 或者把陈旧字节当成
    /// 缓冲去释放）。竞争本身要 ThreadSanitizer 才看得见, 整体赋值的那一种它也看不见 ——
    /// 所以这条测试钉住的是结果, 不是竞争。
    #[test]
    fn concurrent_first_loads_publish_file_data_once() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("big.col.sst");
        let col_types = vec![
            ColumnType::Integer,
            ColumnType::Integer,
            ColumnType::Integer,
        ];
        // 每行 3 列 × 8 字节加 key、时间戳各 8 字节: 40 万行约 16 MB, 超过打开时整文件
        // 读入的 8 MiB 阈值
        let n = 400_000u64;
        let mut builder = ColumnarSSTableBuilder::new(&path, col_types.clone());
        for i in 0..n {
            let row = vec![
                Value::Integer(i as i64),
                Value::Integer((i % 1000) as i64),
                Value::Integer((i * 3) as i64),
            ];
            let encoded = crate::storage::row_format::encode(&row, &col_types).unwrap();
            builder.add_row(i + 1, 1_000 + i, false, &encoded).unwrap();
        }
        builder.finish().unwrap();
        let file_len = std::fs::metadata(&path).unwrap().len();
        assert!(file_len > 8 * 1024 * 1024, "{file_len}");
        let file_bytes = std::fs::read(&path).unwrap();

        let sst = Arc::new(ColumnarSSTable::open(&path).unwrap());
        assert!(
            !sst.file_data_resident(),
            "files over the threshold open without the whole-file buffer"
        );
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|t| {
                let sst = Arc::clone(&sst);
                let barrier = Arc::clone(&barrier);
                let want = file_bytes.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    sst.ensure_file_data_loaded().unwrap();
                    assert!(sst.file_data_resident(), "thread {t}");
                    let got = sst.read_bytes_at(0, want.len()).unwrap().into_owned();
                    assert_eq!(&*got, &*want, "thread {t}: whole-file buffer");
                    let col = sst.read_fixed_i64(1).unwrap();
                    for i in [0usize, 1, 12_345, 399_999] {
                        assert_eq!(
                            col.get_i64(i),
                            Some((i as u64 % 1000) as i64),
                            "thread {t}: column 1 row {i}"
                        );
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let (file_data, _, _) = sst.debug_resident_bytes();
        assert_eq!(
            file_data, file_len as usize,
            "exactly one copy is published"
        );
    }
}

/// 0.18.8: 文本 / BLOB 列的偏移表逐项校验（`unreadable_text_rows`）。这里直接喂载荷,
/// 不经过文件 —— BLOB 列默认是压缩存的, 集成测试里改不到它的偏移表。
#[cfg(test)]
mod text_offset_tests {
    use super::*;

    /// 一列的载荷, 按写入端的布局: `[空值位图][偏移 u32 × (行数 + 1)][字节]`。
    fn text_payload(values: &[Option<&[u8]>]) -> Vec<u8> {
        let mut nulls = vec![0u8; values.len().div_ceil(8)];
        let mut offsets = 0u32.to_le_bytes().to_vec();
        let mut strings = Vec::new();
        for (i, v) in values.iter().enumerate() {
            match v {
                Some(bytes) => strings.extend_from_slice(bytes),
                None => nulls[i / 8] |= 1 << (i % 8),
            }
            offsets.extend_from_slice(&(strings.len() as u32).to_le_bytes());
        }
        let mut data = nulls;
        data.extend_from_slice(&offsets);
        data.extend_from_slice(&strings);
        data
    }

    fn set_entry(payload: &mut [u8], rows: usize, entry: usize, value: u32) {
        let at = rows.div_ceil(8) + entry * 4;
        payload[at..at + 4].copy_from_slice(&value.to_le_bytes());
    }

    /// 读不出来的行的下标, 和每一行读出来的字节（NULL 是 `None`）。
    fn decoded(
        payload: Vec<u8>,
        rows: usize,
        check: TextCheck,
    ) -> (Vec<usize>, Vec<Option<Vec<u8>>>) {
        let seg = TextSegment::from_owned_in_parts(payload, rows, check, &[]).unwrap();
        let unreadable = (0..rows).filter(|&i| seg.is_unreadable(i)).collect();
        let values = (0..rows)
            .map(|i| seg.get_bytes(i).map(<[u8]>::to_vec))
            .collect();
        (unreadable, values)
    }

    const VALUES: [Option<&[u8]>; 5] = [
        Some(b"aa"),
        Some(b"bbbb"),
        Some(b"cc"),
        Some(b"dddddd"),
        Some(b"e"),
    ];
    /// `VALUES` 按行读出来的字节。
    fn read() -> Vec<Option<Vec<u8>>> {
        VALUES.iter().map(|v| v.map(<[u8]>::to_vec)).collect()
    }

    /// 写入端保证的四件事: 表从 0 开始、到字节区的末尾结束、没有一项越界、相邻两项不
    /// 倒着走。犯了边界的那一项是自己错了, 用到它的两行读不出来; 倒着走的两项说不清,
    /// 用到它们的三行读不出来。别的行照常。
    #[test]
    fn an_offset_table_is_checked_entry_by_entry() {
        let rows = VALUES.len();
        // 偏移是 0, 2, 6, 8, 14, 15。
        for (entry, value, unreadable) in [
            (2, 9, vec![1, 2, 3]), // 倒着走: 第 2 项挪到第 3 项后面
            (2, 115, vec![1, 2]),  // 中间一项越过字节区的末尾
            (5, 115, vec![4]),     // 最后一项越过末尾
            (5, 13, vec![4]),      // 最后一项没到末尾
            (0, 1, vec![0]),       // 第一项不从 0 开始
        ] {
            let mut payload = text_payload(&VALUES);
            set_entry(&mut payload, rows, entry, value);
            let (got_unreadable, got_values) = decoded(payload, rows, TextCheck::Utf8);
            assert_eq!(got_unreadable, unreadable, "entry {entry} := {value}");
            let read = read();
            for i in 0..rows {
                assert_eq!(
                    got_values[i],
                    if unreadable.contains(&i) {
                        None
                    } else {
                        read[i].clone()
                    },
                    "entry {entry} := {value}, row {i}"
                );
            }
        }

        let (got_unreadable, got_values) = decoded(text_payload(&VALUES), rows, TextCheck::Utf8);
        assert!(got_unreadable.is_empty());
        assert_eq!(got_values, read());
    }

    /// 单调、不越界的偏移表也可以是错的: 一项落在多字节字符的中间。TEXT 列的值是按
    /// `&str` 交出去的, 这样的两项都不可信。
    #[test]
    fn an_offset_inside_a_multibyte_character_makes_the_two_rows_unreadable() {
        let values = [Some(&b"\xc3\xa9"[..]), Some(b"bb"), Some(b"cc")];
        let mut payload = text_payload(&values);
        // 第 1 项从 2 挪到 1: "é" 的第二个字节上。
        set_entry(&mut payload, 3, 1, 1);
        let seg = TextSegment::from_owned_in_parts(payload, 3, TextCheck::Utf8, &[]).unwrap();
        assert!(seg.is_unreadable(0) && seg.is_unreadable(1) && !seg.is_unreadable(2));
        assert_eq!(seg.get_str(0), None);
        assert_eq!(seg.get_str(1), None);
        assert_eq!(seg.get_str(2), Some("cc"));
        // 没动过的表: 三个值都在。
        let seg = TextSegment::from_owned_in_parts(text_payload(&values), 3, TextCheck::Utf8, &[])
            .unwrap();
        assert_eq!(seg.get_str(0), Some("\u{e9}"));
        assert_eq!(seg.unreadable_rows(), 0);
    }

    /// TEXT 列里有一行不是 UTF-8: 只有这一行读不出来, 其余的行逐行校验照常给出。同一个
    /// 载荷放在 BLOB 列里: 字节是任意的, 全都读得出来。
    #[test]
    fn text_that_is_not_utf8_reads_as_null_only_in_the_row_that_holds_it() {
        let values = [
            Some(&b"aa"[..]),
            Some(&[0xFF, 0xFE][..]),
            Some(b"cc"),
            Some(b"dd"),
        ];
        let payload = text_payload(&values);
        let (unreadable, values_read) = decoded(payload.clone(), 4, TextCheck::Utf8);
        assert_eq!(unreadable, vec![1]);
        assert_eq!(
            values_read,
            vec![
                Some(b"aa".to_vec()),
                None,
                Some(b"cc".to_vec()),
                Some(b"dd".to_vec()),
            ]
        );
        assert!(
            !TextSegment::from_owned_in_parts(payload.clone(), 4, TextCheck::Utf8, &[])
                .unwrap()
                .trust_utf8
        );

        let (unreadable, values_read) = decoded(payload, 4, TextCheck::Offsets);
        assert!(unreadable.is_empty());
        assert_eq!(values_read[1], Some(vec![0xFF, 0xFE]));
    }

    /// 0.18.8: a column with nothing wrong in it trusts its UTF-8 once it has
    /// been checked — it did not, because an empty list of bad rows still made
    /// the segment carry an (all-zero) bitmap of unreadable rows.
    #[test]
    fn a_clean_text_segment_trusts_its_utf8() {
        let values = [Some(&b"aa"[..]), Some(&b"cc"[..]), Some(&b"dd"[..])];
        let payload = text_payload(&values);
        let seg =
            TextSegment::from_owned_in_parts(payload.clone(), 3, TextCheck::Utf8, &[]).unwrap();
        assert!(seg.trust_utf8, "nothing is wrong with this column");
        assert_eq!(seg.unreadable_rows(), 0);
        assert!(!seg.has_any_null());
        assert_eq!(seg.get_str(2), Some("dd"));
        // A NULL among sound values changes nothing about that.
        let values = [Some(&b"aa"[..]), None, Some(&b"dd"[..])];
        let payload = text_payload(&values);
        let seg = TextSegment::from_owned_in_parts(payload, 3, TextCheck::Utf8, &[]).unwrap();
        assert!(seg.trust_utf8);
        assert!(seg.has_any_null());
        assert_eq!(seg.get_str(1), None);
        // One row that is not UTF-8: the others still read, the whole is not trusted.
        let values = [Some(&b"aa"[..]), Some(&[0xFF, 0xFE][..]), Some(&b"dd"[..])];
        let payload = text_payload(&values);
        let seg = TextSegment::from_owned_in_parts(payload, 3, TextCheck::Utf8, &[]).unwrap();
        assert!(!seg.trust_utf8);
        assert_eq!(seg.unreadable_rows(), 1);
        assert_eq!(seg.get_str(0), Some("aa"));
        assert_eq!(seg.get_str(1), None);
    }

    /// 不是 TEXT / BLOB 的变长列（向量、空间）有自己的布局, 读它的某些路径图省事从这个
    /// 解码器走一遍: 那些字节在这里什么都不核对 —— 按偏移表去读它们, 每一行都对不上,
    /// 要是算数, 一张健康的表就被判成损坏的了。
    #[test]
    fn a_column_of_another_layout_is_never_judged_by_the_offset_table() {
        // 按文本布局读没有意义的字节: 偏移表倒着走、不从 0 开始、不结束在字节区的末尾。
        let mut bytes = vec![0u8];
        for v in [7u32, 6, 5, 4, 3] {
            bytes.extend_from_slice(&v.to_le_bytes());
        }
        bytes.extend_from_slice(b"wxyz");
        let seg =
            TextSegment::from_owned_in_parts(bytes.clone(), 4, TextCheck::Nothing, &[]).unwrap();
        assert_eq!(seg.unreadable_rows(), 0);
        assert!(!seg.trust_utf8);
        // 同样的字节当成 BLOB 列: 四行都读不出来。
        let seg = TextSegment::from_owned_in_parts(bytes, 4, TextCheck::Offsets, &[]).unwrap();
        assert_eq!(seg.unreadable_rows(), 4);
    }

    /// BLOB 列的偏移表同样核对: 对不上的行读不出来, 不是别的行的字节、不是空串。
    #[test]
    fn a_blob_with_a_scrambled_offset_table_does_not_read_another_rows_bytes() {
        let values = [
            Some(&[0x00, 0x01][..]),
            Some(&[0xFF, 0xFE][..]),
            Some(b"ab"),
            Some(b"c"),
        ];
        let mut payload = text_payload(&values);
        // 偏移是 0, 2, 4, 6, 7; 第 2 项挪到第 3 项后面。
        set_entry(&mut payload, 4, 2, 7);
        let (unreadable, values_read) = decoded(payload, 4, TextCheck::Offsets);
        assert_eq!(unreadable, vec![1, 2, 3]);
        assert_eq!(values_read[0], Some(vec![0x00, 0x01]));
        assert_eq!(values_read[1], None);
        assert_eq!(values_read[2], None);
        assert_eq!(values_read[3], None);
    }
}

#[cfg(test)]
mod write_buffer_tests {
    use super::*;

    fn rows(b: &ColumnarSSTableBuilder, keys: &[u64]) -> Vec<Option<usize>> {
        keys.iter().map(|k| b.position_of(*k)).collect()
    }

    /// 缓冲区里每个 key 记的是它最后一次出现的位置; 刷盘去掉前缀之后位置跟着挪
    #[test]
    fn key_positions_follow_appends_and_drains() {
        let dir = tempfile::tempdir().unwrap();
        let mut b =
            ColumnarSSTableBuilder::new(dir.path().join("b.sst"), vec![ColumnType::Integer]);
        for k in [5u64, 9, 5, 3] {
            b.add_values(k, 1, false, &[crate::types::Value::Integer(1)])
                .unwrap();
        }
        assert_eq!(rows(&b, &[5, 9, 3, 7]), [Some(2), Some(1), Some(3), None]);
        b.drain_prefix(2);
        assert_eq!(rows(&b, &[5, 9, 3]), [Some(0), None, Some(1)]);
        b.add_values(9, 1, true, &[crate::types::Value::Integer(1)])
            .unwrap();
        assert_eq!(rows(&b, &[5, 9, 3]), [Some(0), Some(2), Some(1)]);
        b.drain_prefix(100);
        assert_eq!(rows(&b, &[5, 9, 3]), [None, None, None]);
        b.add_values(3, 1, false, &[crate::types::Value::Integer(1)])
            .unwrap();
        assert_eq!(rows(&b, &[3]), [Some(0)]);
    }

    /// 不带序、有重复 key 的缓冲区重建之后: key 有序、各剩最新的一个版本, 墓碑留着,
    /// 每一种列类型的值都是最新版本的那一个
    #[test]
    fn unsorted_buffer_rebuild_keeps_the_newest_version_of_every_column() {
        use crate::types::{ArcBytes, Date, Geometry, Point, Timestamp};
        let col_types = vec![
            ColumnType::Integer,
            ColumnType::Float,
            ColumnType::Boolean,
            ColumnType::Timestamp,
            ColumnType::Text,
            ColumnType::Tensor(3),
            ColumnType::Spatial,
            ColumnType::Blob,
            ColumnType::Date,
        ];
        let row = |n: i64, text: &str| -> Vec<Value> {
            vec![
                Value::Integer(n),
                Value::Float(n as f64 / 2.0),
                Value::Bool(n % 2 == 0),
                Value::Timestamp(Timestamp::from_micros(n)),
                Value::Text(text.into()),
                Value::Vector(crate::types::ArcVec::new(vec![n as f32, 0.5, -1.0])),
                Value::Spatial(Box::new(Geometry::Point(Point::new(n as f64, 1.0)))),
                Value::Blob(ArcBytes::new(vec![n as u8, 255])),
                Value::Date(Date::from_days(n as i32)),
            ]
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("u.sst");
        let mut b = ColumnarSSTableBuilder::new(&path, col_types.clone());
        // 乱的顺序; 同一个 key 出现两次; 5 被后来的墓碑盖住
        let script: [(u64, i64, &str, bool); 8] = [
            (9, 1, "nine-old", false),
            (3, 2, "three-old", false),
            (7, 3, "seven", false),
            (9, 4, "nine-new", false),
            (5, 5, "five", false),
            (5, 6, "five-deleted", true),
            (3, 7, "three-new", false),
            (1, 8, "one", false),
        ];
        for (k, n, text, deleted) in script {
            b.add_values(k, n as u64, deleted, &row(n, text)).unwrap();
        }
        b.dedup_keys_newest_wins();
        assert_eq!(b.keys, [1, 3, 5, 7, 9]);
        b.finish().unwrap();

        let sst = ColumnarSSTable::open(&path).unwrap();
        sst.load_full_keys().unwrap();
        assert_eq!(sst.num_rows, 5);
        // 墓碑: 这一行在段里标着删除, 旧版本的值读不出来
        assert!(sst.row_map.is_deleted(sst.find_row_by_key(5).unwrap()));
        assert!(sst.get_row(5, &col_types).is_none());
        for (k, n, text) in [
            (9u64, 4i64, "nine-new"),
            (3, 7, "three-new"),
            (7, 3, "seven"),
            (1, 8, "one"),
        ] {
            let i = sst.find_row_by_key(k).unwrap();
            assert_eq!(sst.read_fixed_i64(0).unwrap().get_i64(i), Some(n));
            assert_eq!(
                sst.read_fixed_f64(1).unwrap().get_f64(i),
                Some(n as f64 / 2.0)
            );
            assert_eq!(sst.read_fixed_i64(2).unwrap().get_bool(i), Some(n % 2 == 0));
            assert_eq!(sst.read_fixed_i64(3).unwrap().get_i64(i), Some(n));
            assert_eq!(sst.read_text_at(4, i).unwrap(), Some(text.to_string()));
            assert_eq!(
                sst.read_vector_at(5, i).unwrap(),
                Some(vec![n as f32, 0.5, -1.0])
            );
            assert_eq!(
                sst.read_binary(7).unwrap().get_bytes(i),
                Some(&[n as u8, 255][..])
            );
            assert_eq!(sst.read_fixed_i64(8).unwrap().get_i64(i), Some(n));
        }
        let spatial = sst.read_spatial(6).unwrap();
        let mut xs: Vec<(u64, f64)> = spatial
            .iter()
            .map(|(rid, g)| match g {
                Geometry::Point(p) => (*rid, p.x),
                other => panic!("{other:?}"),
            })
            .collect();
        xs.sort_by_key(|(rid, _)| *rid);
        assert_eq!(xs.len(), 4);
        assert_eq!(
            xs.iter().map(|(_, x)| *x as i64).collect::<Vec<_>>(),
            [8, 7, 3, 4]
        );
    }

    /// 占用的字节按还留着的行算, 不按 capacity
    #[test]
    fn buffered_bytes_counts_what_is_still_buffered() {
        let dir = tempfile::tempdir().unwrap();
        let mut b = ColumnarSSTableBuilder::new(
            dir.path().join("b.sst"),
            vec![ColumnType::Integer, ColumnType::Text],
        );
        let text = crate::types::Value::Text("x".repeat(4096).into());
        for k in 0..3_000u64 {
            b.add_values(
                k,
                1,
                false,
                &[crate::types::Value::Integer(1), text.clone()],
            )
            .unwrap();
        }
        assert!(b.buffered_bytes() > 8 * 1024 * 1024);
        b.drain_prefix(2_999);
        // 只剩一行: 涨到 12 MB 时的容量还在, 但算出来只有这一行的字节
        assert!(b.buffered_bytes() < 8 * 1024, "{}", b.buffered_bytes());
        b.drain_prefix(100);
        assert_eq!(b.buffered_bytes(), 0);
    }
}
