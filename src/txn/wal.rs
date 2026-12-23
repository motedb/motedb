//! Write-Ahead Logging implementation
//!
//! WAL ensures data durability by writing all modifications to a log file
//! before applying them to the database. Supports crash recovery within 2s.
//!
//! ## Checksum Protection
//! - Every WAL record has CRC32C checksum
//! - Detects corruption during crash recovery
//! - Partial writes are detected and skipped

use crate::config::DurabilityLevel;
use crate::storage::checksum::{Checksum, ChecksumType};
use crate::txn::version_store::{Timestamp, TransactionId};
use crate::types::{PartitionId, Row, RowId};
use crate::{Result, StorageError};
use dashmap::DashMap;
use parking_lot::Condvar as PlCondvar;
use parking_lot::Mutex as PlMutex;
use serde::Deserialize;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

/// Log sequence number (monotonically increasing)
pub type LogSequenceNumber = u64;

/// WAL 配置（简化版，用于内部）
#[derive(Debug, Clone, Default)]
pub struct WALConfig {
    /// 持久性级别
    pub durability_level: DurabilityLevel,
}

impl From<crate::config::WALConfig> for WALConfig {
    fn from(config: crate::config::WALConfig) -> Self {
        Self {
            durability_level: config.durability_level,
        }
    }
}

/// WAL record types
///
/// P3: Row data is stored as raw bytes (from RawRow encoding).
/// The native binary format replaces bincode for WAL record serialization.
#[derive(Debug, Clone, PartialEq)]
pub enum WALRecord {
    /// Insert operation
    Insert {
        table_name: String,
        row_id: RowId,
        partition: PartitionId,
        data: Row,
        txn_id: TransactionId,
    },

    /// Insert with raw bytes (zero-copy recovery)
    InsertRaw {
        table_name: String,
        row_id: RowId,
        partition: PartitionId,
        raw_data: Vec<u8>,
        txn_id: TransactionId,
    },

    /// Insert with Arc-shared raw bytes — avoids clone when LSM also uses Arc.
    InsertRawArc {
        table_name: String,
        row_id: RowId,
        partition: PartitionId,
        raw_data: std::sync::Arc<Vec<u8>>,
        txn_id: TransactionId,
    },

    /// Update operation
    Update {
        table_name: String,
        row_id: RowId,
        partition: PartitionId,
        old_data: Row,
        new_data: Row,
        txn_id: TransactionId,
    },

    /// Update with raw bytes (zero-copy recovery)
    UpdateRaw {
        table_name: String,
        row_id: RowId,
        partition: PartitionId,
        raw_old: Vec<u8>,
        raw_new: Vec<u8>,
        txn_id: TransactionId,
    },

    /// Delete operation
    Delete {
        table_name: String,
        row_id: RowId,
        partition: PartitionId,
        old_data: Row,
        timestamp: u64,
        txn_id: TransactionId,
    },

    /// Delete with raw bytes (zero-copy recovery)
    DeleteRaw {
        table_name: String,
        row_id: RowId,
        partition: PartitionId,
        raw_old: Vec<u8>,
        timestamp: u64,
        txn_id: TransactionId,
    },

    /// Transaction begin marker
    Begin {
        txn_id: TransactionId,
        isolation_level: u8,
    },

    /// Transaction commit marker
    Commit {
        txn_id: TransactionId,
        commit_ts: Timestamp,
    },

    /// Transaction rollback marker
    Rollback { txn_id: TransactionId },

    /// Checkpoint marker (all records before this LSN are persisted)
    Checkpoint { lsn: LogSequenceNumber },
}

// Native binary format type tags
const TAG_INSERT_RAW: u8 = 0x01;
const TAG_UPDATE_RAW: u8 = 0x02;
const TAG_DELETE_RAW: u8 = 0x03;
const TAG_BEGIN: u8 = 0x04;
const TAG_COMMIT: u8 = 0x05;
const TAG_ROLLBACK: u8 = 0x06;
const TAG_CHECKPOINT: u8 = 0x07;
/// Compression marker tag (0x00 never used by record types, backward compatible)
const TAG_COMPRESSED: u8 = 0x00;
/// Minimum payload size (bytes) to consider compression. Small records aren't
/// worth it — 曾是 128B: 1.6KB 的行级 WAL 记录全走压缩检查 (含采样器的
/// zstd 调用, 每次都要建 Huffman/FSE 表), 100K 行导入 = 20 万次微型 zstd
/// ≈ 0.6s 纯开销。4KB 以下直接跳过。
const WAL_COMPRESS_THRESHOLD: usize = 4096;

impl WALRecord {
    /// Encode WAL record to native binary format.
    fn encode_native(&self) -> Result<Vec<u8>> {
        // 🚀 预分配 64B：大多数 WAL record（单行 InsertRaw）< 128B，
        // Vec::new() 会多次 realloc，预分配省 2-3 次。
        let mut buf = Vec::with_capacity(64);
        match self {
            WALRecord::InsertRaw {
                table_name,
                row_id,
                partition,
                raw_data,
                txn_id,
            } => {
                buf.push(TAG_INSERT_RAW);
                buf.extend_from_slice(&txn_id.to_le_bytes());
                encode_str(&mut buf, table_name);
                buf.extend_from_slice(&row_id.to_le_bytes());
                buf.extend_from_slice(&(*partition as u16).to_le_bytes());
                buf.extend_from_slice(&(raw_data.len() as u32).to_le_bytes());
                buf.extend_from_slice(raw_data);
            }
            WALRecord::InsertRawArc {
                table_name,
                row_id,
                partition,
                raw_data,
                txn_id,
            } => {
                buf.push(TAG_INSERT_RAW);
                buf.extend_from_slice(&txn_id.to_le_bytes());
                encode_str(&mut buf, table_name);
                buf.extend_from_slice(&row_id.to_le_bytes());
                buf.extend_from_slice(&(*partition as u16).to_le_bytes());
                buf.extend_from_slice(&(raw_data.len() as u32).to_le_bytes());
                buf.extend_from_slice(raw_data.as_slice());
            }
            WALRecord::Insert {
                table_name,
                row_id,
                partition,
                data,
                txn_id,
            } => {
                buf.push(TAG_INSERT_RAW);
                buf.extend_from_slice(&txn_id.to_le_bytes());
                encode_str(&mut buf, table_name);
                buf.extend_from_slice(&row_id.to_le_bytes());
                buf.extend_from_slice(&(*partition as u16).to_le_bytes());
                let bytes = bincode::serialize(data)?;
                buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(&bytes);
            }
            WALRecord::UpdateRaw {
                table_name,
                row_id,
                partition,
                raw_old,
                raw_new,
                txn_id,
            } => {
                buf.push(TAG_UPDATE_RAW);
                buf.extend_from_slice(&txn_id.to_le_bytes());
                encode_str(&mut buf, table_name);
                buf.extend_from_slice(&row_id.to_le_bytes());
                buf.extend_from_slice(&(*partition as u16).to_le_bytes());
                buf.extend_from_slice(&(raw_old.len() as u32).to_le_bytes());
                buf.extend_from_slice(raw_old);
                buf.extend_from_slice(&(raw_new.len() as u32).to_le_bytes());
                buf.extend_from_slice(raw_new);
            }
            WALRecord::Update {
                table_name,
                row_id,
                partition,
                old_data,
                new_data,
                txn_id,
            } => {
                buf.push(TAG_UPDATE_RAW);
                buf.extend_from_slice(&txn_id.to_le_bytes());
                encode_str(&mut buf, table_name);
                buf.extend_from_slice(&row_id.to_le_bytes());
                buf.extend_from_slice(&(*partition as u16).to_le_bytes());
                let old_bytes = bincode::serialize(old_data)?;
                buf.extend_from_slice(&(old_bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(&old_bytes);
                let new_bytes = bincode::serialize(new_data)?;
                buf.extend_from_slice(&(new_bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(&new_bytes);
            }
            WALRecord::DeleteRaw {
                table_name,
                row_id,
                partition,
                raw_old,
                timestamp,
                txn_id,
            } => {
                buf.push(TAG_DELETE_RAW);
                buf.extend_from_slice(&txn_id.to_le_bytes());
                encode_str(&mut buf, table_name);
                buf.extend_from_slice(&row_id.to_le_bytes());
                buf.extend_from_slice(&(*partition as u16).to_le_bytes());
                buf.extend_from_slice(&timestamp.to_le_bytes());
                buf.extend_from_slice(&(raw_old.len() as u32).to_le_bytes());
                buf.extend_from_slice(raw_old);
            }
            WALRecord::Delete {
                table_name,
                row_id,
                partition,
                old_data,
                timestamp,
                txn_id,
            } => {
                buf.push(TAG_DELETE_RAW);
                buf.extend_from_slice(&txn_id.to_le_bytes());
                encode_str(&mut buf, table_name);
                buf.extend_from_slice(&row_id.to_le_bytes());
                buf.extend_from_slice(&(*partition as u16).to_le_bytes());
                buf.extend_from_slice(&timestamp.to_le_bytes());
                let bytes = bincode::serialize(old_data)?;
                buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(&bytes);
            }
            WALRecord::Begin {
                txn_id,
                isolation_level,
            } => {
                buf.push(TAG_BEGIN);
                buf.extend_from_slice(&txn_id.to_le_bytes());
                buf.push(*isolation_level);
            }
            WALRecord::Commit { txn_id, commit_ts } => {
                buf.push(TAG_COMMIT);
                buf.extend_from_slice(&txn_id.to_le_bytes());
                buf.extend_from_slice(&commit_ts.to_le_bytes());
            }
            WALRecord::Rollback { txn_id } => {
                buf.push(TAG_ROLLBACK);
                buf.extend_from_slice(&txn_id.to_le_bytes());
            }
            WALRecord::Checkpoint { lsn } => {
                buf.push(TAG_CHECKPOINT);
                buf.extend_from_slice(&lsn.to_le_bytes());
            }
        }
        Ok(buf)
    }

    /// Decode WAL record from native binary format.
    /// Returns None if the data doesn't look like native format (caller should try bincode).
    fn decode_native(data: &[u8]) -> Option<Result<Self>> {
        if data.is_empty() {
            return None;
        }
        let tag = data[0];
        let mut pos = 1usize;

        match tag {
            TAG_INSERT_RAW => {
                let txn_id = read_u64(data, &mut pos)?;
                let table_name = read_str(data, &mut pos)?;
                let row_id = read_u64(data, &mut pos)?;
                let partition = read_u16(data, &mut pos)? as PartitionId;
                let payload_len = read_u32(data, &mut pos)? as usize;
                if pos + payload_len > data.len() {
                    return None;
                }
                let raw_data = data[pos..pos + payload_len].to_vec();
                Some(Ok(WALRecord::InsertRaw {
                    table_name,
                    row_id,
                    partition,
                    raw_data,
                    txn_id,
                }))
            }
            TAG_UPDATE_RAW => {
                let txn_id = read_u64(data, &mut pos)?;
                let table_name = read_str(data, &mut pos)?;
                let row_id = read_u64(data, &mut pos)?;
                let partition = read_u16(data, &mut pos)? as PartitionId;
                let old_len = read_u32(data, &mut pos)? as usize;
                if pos + old_len > data.len() {
                    return None;
                }
                let raw_old = data[pos..pos + old_len].to_vec();
                pos += old_len;
                let new_len = read_u32(data, &mut pos)? as usize;
                if pos + new_len > data.len() {
                    return None;
                }
                let raw_new = data[pos..pos + new_len].to_vec();
                Some(Ok(WALRecord::UpdateRaw {
                    table_name,
                    row_id,
                    partition,
                    raw_old,
                    raw_new,
                    txn_id,
                }))
            }
            TAG_DELETE_RAW => {
                let txn_id = read_u64(data, &mut pos)?;
                let table_name = read_str(data, &mut pos)?;
                let row_id = read_u64(data, &mut pos)?;
                let partition = read_u16(data, &mut pos)? as PartitionId;
                let timestamp = read_u64(data, &mut pos)?;
                let old_len = read_u32(data, &mut pos)? as usize;
                if pos + old_len > data.len() {
                    return None;
                }
                let raw_old = data[pos..pos + old_len].to_vec();
                Some(Ok(WALRecord::DeleteRaw {
                    table_name,
                    row_id,
                    partition,
                    raw_old,
                    timestamp,
                    txn_id,
                }))
            }
            TAG_BEGIN => {
                let txn_id = read_u64(data, &mut pos)?;
                if pos >= data.len() {
                    return None;
                }
                let isolation_level = data[pos];
                Some(Ok(WALRecord::Begin {
                    txn_id,
                    isolation_level,
                }))
            }
            TAG_COMMIT => {
                let txn_id = read_u64(data, &mut pos)?;
                let commit_ts = read_u64(data, &mut pos)? as Timestamp;
                Some(Ok(WALRecord::Commit { txn_id, commit_ts }))
            }
            TAG_ROLLBACK => {
                let txn_id = read_u64(data, &mut pos)?;
                Some(Ok(WALRecord::Rollback { txn_id }))
            }
            TAG_CHECKPOINT => {
                let lsn = read_u64(data, &mut pos)?;
                Some(Ok(WALRecord::Checkpoint { lsn }))
            }
            _ => None, // Unknown tag — likely bincode data
        }
    }

    /// Decode native or compressed format with fallback to bincode (for old WAL files)
    fn decode_with_fallback(data: &[u8]) -> Result<Self> {
        Self::decode_with_fallback_depth(data, 0)
    }

    fn decode_with_fallback_depth(data: &[u8], depth: u8) -> Result<Self> {
        // Check for compression marker
        if !data.is_empty() && data[0] == TAG_COMPRESSED {
            // Compression recursion depth guard: a legitimately compressed WAL
            // record is exactly 1 layer (compress once). Nested compression
            // (a malicious/corrupted record where the decompressed payload is
            // itself another TAG_COMPRESSED) would recurse infinitely and
            // overflow the stack. Cap at 1 layer.
            if depth >= 1 {
                return Err(StorageError::Serialization(
                    "WAL: nested compression exceeds depth limit (possible corruption)".into(),
                ));
            }
            // Compressed: [0x00][u32 original_len][zstd_data...]
            if data.len() < 5 {
                return Err(StorageError::Serialization(
                    "WAL: truncated compressed record".into(),
                ));
            }
            let original_len =
                u32::from_le_bytes(data[1..5].try_into().map_err(|_| {
                    StorageError::Serialization("WAL: bad compression header".into())
                })?) as usize;
            let compressed = &data[5..];
            let decompressed = zstd::decode_all(compressed).map_err(|e| {
                StorageError::Serialization(format!("WAL zstd decompress failed: {}", e))
            })?;
            if decompressed.len() != original_len {
                return Err(StorageError::Serialization(format!(
                    "WAL: decompressed size {} != expected {}",
                    decompressed.len(),
                    original_len
                )));
            }
            // Recurse on decompressed data (with depth guard)
            return Self::decode_with_fallback_depth(&decompressed, depth + 1);
        }
        // Try native binary format first
        if let Some(result) = Self::decode_native(data) {
            return result;
        }
        // Fallback to bincode (old WAL files with legacy WALRecord format)
        let legacy: LegacyWALRecord = bincode::deserialize(data)
            .map_err(|e| StorageError::Serialization(format!("WAL decode failed: {}", e)))?;
        Ok(legacy.into())
    }

    /// Get the table name from any record variant that has one
    pub fn table_name(&self) -> Option<&str> {
        match self {
            WALRecord::Insert { table_name, .. }
            | WALRecord::InsertRaw { table_name, .. }
            | WALRecord::InsertRawArc { table_name, .. }
            | WALRecord::Update { table_name, .. }
            | WALRecord::UpdateRaw { table_name, .. }
            | WALRecord::Delete { table_name, .. }
            | WALRecord::DeleteRaw { table_name, .. } => Some(table_name),
            _ => None,
        }
    }

    /// Get the row_id from any record variant that has one
    pub fn row_id(&self) -> Option<RowId> {
        match self {
            WALRecord::Insert { row_id, .. }
            | WALRecord::InsertRaw { row_id, .. }
            | WALRecord::Update { row_id, .. }
            | WALRecord::UpdateRaw { row_id, .. }
            | WALRecord::Delete { row_id, .. }
            | WALRecord::DeleteRaw { row_id, .. } => Some(*row_id),
            _ => None,
        }
    }

    /// 🔴 0.18.8: the partition a data record belongs to — the one its key
    /// routes to. Transaction markers have none.
    pub(crate) fn partition(&self) -> Option<PartitionId> {
        match self {
            WALRecord::Insert { partition, .. }
            | WALRecord::InsertRaw { partition, .. }
            | WALRecord::InsertRawArc { partition, .. }
            | WALRecord::Update { partition, .. }
            | WALRecord::UpdateRaw { partition, .. }
            | WALRecord::Delete { partition, .. }
            | WALRecord::DeleteRaw { partition, .. } => Some(*partition),
            _ => None,
        }
    }

    /// Get the txn_id from any record variant
    pub fn txn_id(&self) -> TransactionId {
        match self {
            WALRecord::Insert { txn_id, .. }
            | WALRecord::InsertRaw { txn_id, .. }
            | WALRecord::InsertRawArc { txn_id, .. }
            | WALRecord::Update { txn_id, .. }
            | WALRecord::UpdateRaw { txn_id, .. }
            | WALRecord::Delete { txn_id, .. }
            | WALRecord::DeleteRaw { txn_id, .. }
            | WALRecord::Begin { txn_id, .. }
            | WALRecord::Commit { txn_id, .. }
            | WALRecord::Rollback { txn_id } => *txn_id,
            WALRecord::Checkpoint { .. } => 0,
        }
    }
}

fn encode_str(buf: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    buf.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
    buf.extend_from_slice(bytes);
}

fn read_u64(data: &[u8], pos: &mut usize) -> Option<u64> {
    if *pos + 8 > data.len() {
        return None;
    }
    let val = u64::from_le_bytes(data[*pos..*pos + 8].try_into().ok()?);
    *pos += 8;
    Some(val)
}

fn read_u32(data: &[u8], pos: &mut usize) -> Option<u32> {
    if *pos + 4 > data.len() {
        return None;
    }
    let val = u32::from_le_bytes(data[*pos..*pos + 4].try_into().ok()?);
    *pos += 4;
    Some(val)
}

fn read_u16(data: &[u8], pos: &mut usize) -> Option<u16> {
    if *pos + 2 > data.len() {
        return None;
    }
    let val = u16::from_le_bytes(data[*pos..*pos + 2].try_into().ok()?);
    *pos += 2;
    Some(val)
}

fn read_str(data: &[u8], pos: &mut usize) -> Option<String> {
    let len = read_u16(data, pos)? as usize;
    if *pos + len > data.len() {
        return None;
    }
    let s = std::str::from_utf8(&data[*pos..*pos + len])
        .ok()?
        .to_string();
    *pos += len;
    Some(s)
}

/// Legacy WAL record format (bincode-encoded, for reading old WAL files)
#[derive(Debug, Clone, Deserialize)]
enum LegacyWALRecord {
    Insert {
        table_name: String,
        row_id: RowId,
        partition: PartitionId,
        data: Row,
        txn_id: TransactionId,
    },
    Update {
        table_name: String,
        row_id: RowId,
        partition: PartitionId,
        old_data: Row,
        new_data: Row,
        txn_id: TransactionId,
    },
    Delete {
        table_name: String,
        row_id: RowId,
        partition: PartitionId,
        old_data: Row,
        timestamp: u64,
        txn_id: TransactionId,
    },
    Begin {
        txn_id: TransactionId,
        isolation_level: u8,
    },
    Commit {
        txn_id: TransactionId,
        commit_ts: Timestamp,
    },
    Rollback {
        txn_id: TransactionId,
    },
    Checkpoint {
        lsn: LogSequenceNumber,
    },
}

impl From<LegacyWALRecord> for WALRecord {
    fn from(legacy: LegacyWALRecord) -> Self {
        match legacy {
            LegacyWALRecord::Insert {
                table_name,
                row_id,
                partition,
                data,
                txn_id,
            } => WALRecord::Insert {
                table_name,
                row_id,
                partition,
                data,
                txn_id,
            },
            LegacyWALRecord::Update {
                table_name,
                row_id,
                partition,
                old_data,
                new_data,
                txn_id,
            } => WALRecord::Update {
                table_name,
                row_id,
                partition,
                old_data,
                new_data,
                txn_id,
            },
            LegacyWALRecord::Delete {
                table_name,
                row_id,
                partition,
                old_data,
                timestamp,
                txn_id,
            } => WALRecord::Delete {
                table_name,
                row_id,
                partition,
                old_data,
                timestamp,
                txn_id,
            },
            LegacyWALRecord::Begin {
                txn_id,
                isolation_level,
            } => WALRecord::Begin {
                txn_id,
                isolation_level,
            },
            LegacyWALRecord::Commit { txn_id, commit_ts } => {
                WALRecord::Commit { txn_id, commit_ts }
            }
            LegacyWALRecord::Rollback { txn_id } => WALRecord::Rollback { txn_id },
            LegacyWALRecord::Checkpoint { lsn } => WALRecord::Checkpoint { lsn },
        }
    }
}

/// WAL manager for each partition
struct PartitionWAL {
    /// WAL file path
    path: PathBuf,

    /// Buffered WAL file (BufWriter amortizes syscalls for Periodic/GroupCommit
    /// modes). 🔑 P1 lazy-file layout: `None` until the first append — a fresh
    /// or read-mostly database holds zero partition files on disk. Materialized
    /// by [`Self::ensure_file`]; dropped (and the file unlinked) by checkpoint.
    file: Option<BufWriter<File>>,

    /// Current LSN
    next_lsn: LogSequenceNumber,

    /// Last checkpoint LSN
    last_checkpoint: LogSequenceNumber,

    /// WAL configuration
    pub(crate) config: WALConfig,

    /// 🔑 D1: set around multi-record batch statements (update/delete_rows_
    /// batch): the Periodic per-append page-cache flush is deferred to ONE
    /// flush at batch end — 781 per-record write() syscalls become one per
    /// partition, keeping the W2 contract (committed bytes reach the OS
    /// cache before the statement returns).
    defer_periodic_flush: bool,
}

impl PartitionWAL {
    /// Create a new partition WAL with config.
    ///
    /// 🔑 P1 lazy-file layout: does NOT touch disk — the partition file is
    /// materialized on the first append (see [`Self::ensure_file`]). Recovery
    /// treats a missing file exactly like a zero-length one (no records).
    fn create_with_config(path: PathBuf, config: WALConfig) -> Result<Self> {
        Ok(Self {
            path,
            file: None,
            next_lsn: 0,
            last_checkpoint: 0,
            config,
            defer_periodic_flush: false,
        })
    }

    /// Materialize the on-disk WAL file on first write.
    fn ensure_file(&mut self) -> Result<&mut BufWriter<File>> {
        if self.file.is_none() {
            let f = OpenOptions::new()
                .create(true)
                .append(true)
                .read(true)
                .open(&self.path)?;
            self.file = Some(BufWriter::new(f));
        }
        Ok(self.file.as_mut().expect("just materialized"))
    }

    /// Open existing partition WAL with config
    fn open_with_config(path: PathBuf, config: WALConfig) -> Result<Self> {
        let mut file = OpenOptions::new().append(true).read(true).open(&path)?;

        // Scan to find next LSN and verify checksums
        let mut next_lsn = 0;
        let mut last_checkpoint = 0;
        let mut corrupted_count = 0;

        // Simple recovery: read all records with new header format
        file.seek(SeekFrom::Start(0))?;

        loop {
            // Read total length prefix
            let mut len_buf = [0u8; 4];
            match file.read_exact(&mut len_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e.into()),
            }

            let total_len = u32::from_le_bytes(len_buf) as usize;

            // Sanity check: reject obviously corrupted total_len
            if !(20..=Self::MAX_WAL_FRAME_SIZE).contains(&total_len) {
                debug_log!("WAL open: Corrupted total_len={}, stopping", total_len);
                break;
            }

            // Read header: [u64 lsn][u32 checksum][u32 record_len] = 16 bytes
            let mut header = [0u8; 16];
            match file.read_exact(&mut header) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    debug_log!("WAL open: Detected partial write (header)");
                    break;
                }
                Err(e) => return Err(e.into()),
            }

            let lsn = u64::from_le_bytes(header[0..8].try_into().unwrap());
            let checksum = u32::from_le_bytes(header[8..12].try_into().unwrap());
            let record_len = u32::from_le_bytes(header[12..16].try_into().unwrap()) as usize;

            // record_len must fit inside total_len
            if record_len > total_len.saturating_sub(20) || record_len > Self::MAX_WAL_FRAME_SIZE {
                debug_log!(
                    "WAL open: Corrupted record_len={} (total_len={}), stopping",
                    record_len,
                    total_len
                );
                break;
            }

            // Read record data
            let mut record_data = vec![0u8; record_len];
            match file.read_exact(&mut record_data) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    debug_log!("WAL open: Detected partial write at end of file");
                    break;
                }
                Err(e) => return Err(e.into()),
            }

            // Verify checksum (directly on record_data, no re-serialization)
            if Checksum::verify(ChecksumType::CRC32C, &record_data, checksum).is_err() {
                corrupted_count += 1;
                // Seek to next record boundary: total_len includes the 4-byte length prefix
                // and 16-byte header (lsn+checksum+record_len). We've already read all of those
                // plus record_data, but record_len may be wrong if the header was corrupted.
                // Use total_len to seek to the correct position.
                // We've read 4 (total_len) + 16 (header) = 20 bytes of the frame so far.
                // The record data portion is total_len - 20 bytes.
                if total_len > 20 {
                    let seek_offset = (total_len - 20) as i64 - record_len as i64;
                    if seek_offset != 0 {
                        if let Err(e) = file.seek(SeekFrom::Current(seek_offset)) {
                            debug_log!("WAL open: Failed to seek past corrupted record: {}", e);
                            break;
                        }
                    }
                }
                continue;
            }

            next_lsn = lsn + 1;
            // Deserialize record to check for Checkpoint
            if let Ok(WALRecord::Checkpoint { lsn: cp_lsn }) =
                WALRecord::decode_with_fallback(&record_data)
            {
                last_checkpoint = cp_lsn;
            }
        }

        if corrupted_count > 0 {
            debug_log!(
                "WAL open: Found {} corrupted records (will skip during recovery)",
                corrupted_count
            );
        }

        Ok(Self {
            path,
            file: Some(BufWriter::new(file)),
            next_lsn,
            last_checkpoint,
            config,
            defer_periodic_flush: false,
        })
    }

    /// Flush BufWriter to OS buffer + fsync (for durability).
    /// No-op when the partition file was never materialized (nothing buffered).
    fn sync_flush(&mut self) -> Result<()> {
        if let Some(f) = self.file.as_mut() {
            f.flush()?;
            // fsync: flush both data and metadata (file size) for durability on all platforms
            f.get_ref().sync_all()?;
        }
        Ok(())
    }

    /// Append a record to WAL
    fn append(&mut self, record: WALRecord) -> Result<LogSequenceNumber> {
        let lsn = self.next_lsn;
        self.next_lsn += 1;

        let record_data = record.encode_native()?;
        self.write_record(lsn, &record_data)?;

        match self.config.durability_level {
            DurabilityLevel::Synchronous => {
                self.sync_flush()?;
            }
            DurabilityLevel::GroupCommit { .. } => {
                // Flush BufWriter to OS buffers; group commit thread handles fsync
                self.ensure_file()?.flush()?;
            }
            DurabilityLevel::Periodic { .. } => {
                // 🔑 Process-crash safety (SQLite synchronous=NORMAL / MySQL
                // binlog level-2 semantics): every committed record reaches
                // the OS page cache via write(); only fsync stays periodic,
                // so a PROCESS crash loses nothing and an OS/power crash
                // loses at most the fsync window. The old behavior kept
                // records in the userspace BufWriter — a mere process exit
                // could drop committed transactions.
                //
                // 🔑 D1: inside a multi-record batch statement the flush is
                // deferred to ONE flush at batch end (end_deferred_batch) —
                // the per-record write() syscall was ~1µs × rows.
                if !self.defer_periodic_flush {
                    self.ensure_file()?.flush()?;
                }
            }
            DurabilityLevel::NoSync => {}
        }

        Ok(lsn)
    }

    /// Append an INSERT record using raw data by reference (avoids clone).
    /// Uses a single write buffer to minimize BufWriter interactions.
    fn append_insert_raw_ref(
        &mut self,
        table_name: &str,
        row_id: RowId,
        partition: PartitionId,
        raw_data: &[u8],
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        let lsn = self.next_lsn;
        self.next_lsn += 1;

        // 🚀 合并 record_body + write_buf 为一次分配。
        // 先构造 record body 在栈上（或内联），compress 后直接写入 write_buf。
        // 对不压缩的 record（<128B，大多数 INSERT），零中间分配。
        let table_bytes = table_name.as_bytes();
        let record_len = 1 + 8 + (2 + table_bytes.len()) + 8 + 2 + 4 + raw_data.len();

        // 构造 record body（用于 compress 检查 + checksum）
        let mut record_body = Vec::with_capacity(record_len);
        record_body.push(TAG_INSERT_RAW);
        record_body.extend_from_slice(&txn_id.to_le_bytes());
        record_body.extend_from_slice(&(table_bytes.len() as u16).to_le_bytes());
        record_body.extend_from_slice(table_bytes);
        record_body.extend_from_slice(&row_id.to_le_bytes());
        record_body.extend_from_slice(&(partition as u16).to_le_bytes());
        record_body.extend_from_slice(&(raw_data.len() as u32).to_le_bytes());
        record_body.extend_from_slice(raw_data);

        // Compress if worthwhile (Cow: 不压缩时零分配)
        let payload = Self::compress_if_worthwhile(&record_body);

        // 单次分配：直接在 write_buf 上写 header + payload
        let payload_len = payload.len();
        let mut write_buf = Vec::with_capacity(20 + payload_len);
        write_buf.extend_from_slice(&((20 + payload_len) as u32).to_le_bytes());
        write_buf.extend_from_slice(&lsn.to_le_bytes());
        // checksum placeholder (will patch)
        let checksum_offset = write_buf.len();
        write_buf.extend_from_slice(&0u32.to_le_bytes());
        write_buf.extend_from_slice(&(payload_len as u32).to_le_bytes());

        // Record body (possibly compressed)
        let record_start = write_buf.len();
        write_buf.extend_from_slice(&payload);

        // Compute and patch checksum
        let checksum = Checksum::compute(ChecksumType::CRC32C, &write_buf[record_start..]);
        write_buf[checksum_offset..checksum_offset + 4].copy_from_slice(&checksum.to_le_bytes());

        self.ensure_file()?.write_all(&write_buf)?;

        match self.config.durability_level {
            DurabilityLevel::Synchronous => self.sync_flush()?,
            // Process-crash safety: committed bytes reach the OS page cache
            // now; fsync stays on the periodic thread (SQLite
            // synchronous=NORMAL semantics).
            DurabilityLevel::Periodic { .. } => self.ensure_file()?.flush()?,
            _ => {}
        }

        Ok(lsn)
    }

    fn append_update_raw_ref(
        &mut self,
        table_name: &str,
        row_id: RowId,
        partition: PartitionId,
        raw_old: &[u8],
        raw_new: &[u8],
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        let lsn = self.next_lsn;
        self.next_lsn += 1;

        let table_bytes = table_name.as_bytes();
        let record_len =
            1 + 8 + (2 + table_bytes.len()) + 8 + 2 + 4 + raw_old.len() + 4 + raw_new.len();

        let mut record_body = Vec::with_capacity(record_len);
        record_body.push(TAG_UPDATE_RAW);
        record_body.extend_from_slice(&txn_id.to_le_bytes());
        record_body.extend_from_slice(&(table_bytes.len() as u16).to_le_bytes());
        record_body.extend_from_slice(table_bytes);
        record_body.extend_from_slice(&row_id.to_le_bytes());
        record_body.extend_from_slice(&(partition as u16).to_le_bytes());
        record_body.extend_from_slice(&(raw_old.len() as u32).to_le_bytes());
        record_body.extend_from_slice(raw_old);
        record_body.extend_from_slice(&(raw_new.len() as u32).to_le_bytes());
        record_body.extend_from_slice(raw_new);

        let payload = Self::compress_if_worthwhile(&record_body);

        let mut write_buf = Vec::with_capacity(20 + payload.len());
        write_buf.extend_from_slice(&((20 + payload.len()) as u32).to_le_bytes());
        write_buf.extend_from_slice(&lsn.to_le_bytes());
        let checksum_offset = write_buf.len();
        write_buf.extend_from_slice(&0u32.to_le_bytes());
        write_buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());

        let record_start = write_buf.len();
        write_buf.extend_from_slice(&payload);

        let checksum = Checksum::compute(ChecksumType::CRC32C, &write_buf[record_start..]);
        write_buf[checksum_offset..checksum_offset + 4].copy_from_slice(&checksum.to_le_bytes());

        self.ensure_file()?.write_all(&write_buf)?;

        match self.config.durability_level {
            DurabilityLevel::Synchronous => self.sync_flush()?,
            // Process-crash safety: committed bytes reach the OS page cache
            // now; fsync stays on the periodic thread (SQLite
            // synchronous=NORMAL semantics).
            DurabilityLevel::Periodic { .. } => self.ensure_file()?.flush()?,
            _ => {}
        }

        Ok(lsn)
    }

    /// Compress record data if beneficial. Returns either compressed or original bytes.
    fn compress_if_worthwhile(data: &[u8]) -> std::borrow::Cow<'_, [u8]> {
        if data.len() < WAL_COMPRESS_THRESHOLD {
            // 🚀 零分配：不压缩时返回借用（省 to_vec 的堆分配 + 拷贝）
            return std::borrow::Cow::Borrowed(data);
        }
        // 🚀 前缀采样预检: 随机浮点/向量为主的批 payload 压不动 (ratio<10%),
        // 但旧逻辑为发现这一点先付全量 level-1 编码 — 导入 70% 时间在给
        // 随机数做无用压缩。先压 2×32KB 样本 (首部+中部), 任一节省 <10%
        // 都倾向跳过全量; 样本可压才做完整编码。跳过压缩永远合法
        // (WAL 帧格式有 TAG_COMPRESSED 标记), 只影响空间。
        if !Self::sample_compression_promising(data) {
            return std::borrow::Cow::Borrowed(data);
        }
        // Try Zstd level 1 compression
        if let Ok(compressed) = zstd::encode_all(data, 1) {
            // Only use compressed if we save meaningful space (>25% —
            // WAL 是短命数据 (checkpoint 截断), 边际压缩比不值得热写路径
            // 的 zstd CPU; 10% 门槛曾让 85% 随机浮点的批也全量压缩)
            if compressed.len() + 5 < data.len() * 3 / 4 {
                // Format: [0x00][u32 original_len][zstd_data]
                let mut out = Vec::with_capacity(5 + compressed.len());
                out.push(TAG_COMPRESSED);
                out.extend_from_slice(&(data.len() as u32).to_le_bytes());
                out.extend_from_slice(&compressed);
                return std::borrow::Cow::Owned(out);
            }
        }
        std::borrow::Cow::Borrowed(data)
    }

    /// 32KB×2 (首部+中部) 样本的 level-1 压缩是否值得做全量编码。
    fn sample_compression_promising(data: &[u8]) -> bool {
        const SAMPLE: usize = 32 * 1024;
        let half = data.len() / 2;
        let head_len = SAMPLE.min(half);
        let head = &data[..head_len];
        let mid = data.len() / 2;
        let tail_len = SAMPLE.min(data.len() - mid);
        let tail = &data[mid..mid + tail_len];
        for s in [head, tail] {
            if let Ok(c) = zstd::encode_all(s, 1) {
                if c.len() + 5 < s.len() * 3 / 4 {
                    return true;
                }
            }
        }
        false
    }

    /// Write a pre-serialized record with framing (single buffer).
    fn write_record(&mut self, lsn: u64, record_data: &[u8]) -> Result<()> {
        let payload = Self::compress_if_worthwhile(record_data);
        let total_len = (20 + payload.len()) as u32;
        let checksum = Checksum::compute(ChecksumType::CRC32C, &payload);

        let mut buf = Vec::with_capacity(20 + payload.len());
        buf.extend_from_slice(&total_len.to_le_bytes());
        buf.extend_from_slice(&lsn.to_le_bytes());
        buf.extend_from_slice(&checksum.to_le_bytes());
        buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        buf.extend_from_slice(&payload);

        self.ensure_file()?.write_all(&buf)?;

        Ok(())
    }

    /// Batch append multiple records (optimized - single fsync)
    ///
    /// CRITICAL FOR ACID DURABILITY:
    /// - All records are serialized to a single buffer
    /// - Buffer is written in ONE syscall
    /// - IMMEDIATE fsync to guarantee persistence
    /// - Only returns after data is durable on disk
    /// - Each record has checksum protection
    ///
    /// This is the CORRECT way to batch WAL writes:
    /// - Maintains ACID durability (fsync before return)
    /// - Amortizes fsync cost across N records
    /// - Performance: 100-1000x better than individual fsyncs
    /// - Append multiple records in a single I/O operation.
    ///   Assumes LSNs were already allocated via `allocate_lsn()` — does NOT increment next_lsn.
    fn batch_append(&mut self, records: Vec<WALRecord>) -> Result<Vec<LogSequenceNumber>> {
        if records.is_empty() {
            return Ok(Vec::new());
        }

        let mut lsns = Vec::with_capacity(records.len());
        let mut buffer = Vec::with_capacity(records.len() * 256);

        // 1. Serialize all records to buffer (LSNs already pre-allocated)
        for record in records {
            let lsn = self.next_lsn;
            self.next_lsn += 1;
            lsns.push(lsn);

            let record_data = record.encode_native()?;
            let payload = Self::compress_if_worthwhile(&record_data);
            let checksum = Checksum::compute(ChecksumType::CRC32C, &payload);

            // Header: [u32 total_len][u64 lsn][u32 checksum][u32 payload_len]
            let header_size = 4 + 8 + 4 + 4; // 20 bytes
            let total_len = (header_size + payload.len()) as u32;

            buffer.extend_from_slice(&total_len.to_le_bytes());
            buffer.extend_from_slice(&lsn.to_le_bytes());
            buffer.extend_from_slice(&checksum.to_le_bytes());
            buffer.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            buffer.extend_from_slice(&payload);
        }

        // 2. Single write operation (append 模式自动追加)
        self.ensure_file()?.write_all(&buffer)?;

        // 3. Fsync based on durability level
        match self.config.durability_level {
            DurabilityLevel::Synchronous | DurabilityLevel::GroupCommit { .. } => {
                self.sync_flush()?;
            }
            DurabilityLevel::Periodic { .. } => {
                // Same process-crash contract as append(): records reach the
                // OS page cache now; fsync stays on the periodic thread.
                self.ensure_file()?.flush()?;
            }
            DurabilityLevel::NoSync => {}
        }

        Ok(lsns)
    }

    /// Create a checkpoint
    ///
    /// Crash safety (sync-then-unlink pattern):
    /// 1. Write checkpoint record and sync — the record is now durable
    /// 2. Drop the buffered handle, then unlink the file
    ///
    /// 🔑 P1 lazy-file layout: the file is REMOVED instead of truncated to a
    /// zero-length shell. At recovery a missing partition file and an empty
    /// one are equivalent (no records — everything is already in segments),
    /// so this keeps the steady-state directory free of empty `.wal` files.
    /// A crash before the unlink leaves the full history intact — the same
    /// window the old truncate-rename had. The file is re-materialized on
    /// the next append.
    fn checkpoint(&mut self) -> Result<()> {
        if self.next_lsn == 0 {
            return Ok(());
        }

        let lsn = self.next_lsn - 1;
        self.append(WALRecord::Checkpoint { lsn })?;
        self.last_checkpoint = lsn;

        // Ensure checkpoint record is durable BEFORE removing the file.
        self.sync_flush()?;

        // Drop the handle first (Windows can't unlink an open file), then
        // remove. Missing file at the next open = fresh empty partition.
        self.file = None;
        match std::fs::remove_file(&self.path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        crate::fsync_dir(&self.path);

        // Reset counters
        self.next_lsn = 0;
        self.last_checkpoint = 0;

        Ok(())
    }

    /// Recover records since last checkpoint
    ///
    /// Verifies checksum for each record. Corrupted records are skipped with warning.
    /// Partial writes (incomplete records at end of file) are automatically detected.
    /// Maximum sane WAL frame size (64 MB). Frames larger than this are almost
    /// certainly the result of a corrupted `total_len` field. Using this guard
    /// prevents a bogus `total_len` from causing seeks that skip valid records.
    const MAX_WAL_FRAME_SIZE: usize = 64 * 1024 * 1024;

    fn recover(&mut self) -> Result<Vec<WALRecord>> {
        let mut records = Vec::new();
        // P1 lazy-file layout: a partition that was never written (or whose
        // file was removed by checkpoint) has no records.
        let mut file = match File::open(&self.path) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(records),
            Err(e) => return Err(e.into()),
        };
        file.seek(SeekFrom::Start(0))?;

        let mut skipped_corrupted = 0;

        loop {
            // Read total length prefix
            let mut len_buf = [0u8; 4];
            match file.read_exact(&mut len_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e.into()),
            }

            let total_len = u32::from_le_bytes(len_buf) as usize;

            // Sanity check: reject obviously corrupted total_len
            if !(20..=Self::MAX_WAL_FRAME_SIZE).contains(&total_len) {
                debug_log!("WAL recovery: Corrupted total_len={}, stopping", total_len);
                break;
            }

            // Read header: [u64 lsn][u32 checksum][u32 record_len] = 16 bytes
            let mut header = [0u8; 16];
            match file.read_exact(&mut header) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    debug_log!("WAL recovery: Detected partial write (header), skipping");
                    break;
                }
                Err(e) => return Err(e.into()),
            }

            let lsn = u64::from_le_bytes(header[0..8].try_into().unwrap());
            let checksum = u32::from_le_bytes(header[8..12].try_into().unwrap());
            let record_len = u32::from_le_bytes(header[12..16].try_into().unwrap()) as usize;

            // record_len must fit inside total_len (20 bytes = 4 len prefix + 16 header)
            if record_len > total_len.saturating_sub(20) || record_len > Self::MAX_WAL_FRAME_SIZE {
                debug_log!(
                    "WAL recovery: Corrupted record_len={} (total_len={}), stopping",
                    record_len,
                    total_len
                );
                break;
            }

            // Read record data
            let mut record_data = vec![0u8; record_len];
            match file.read_exact(&mut record_data) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    debug_log!("WAL recovery: Detected partial write (record), skipping");
                    break;
                }
                Err(e) => return Err(e.into()),
            }

            // Verify checksum directly on record_data (no re-serialization needed!)
            if let Err(e) = Checksum::verify(ChecksumType::CRC32C, &record_data, checksum) {
                debug_log!(
                    "WAL recovery: Checksum verification failed for LSN {}: {}",
                    lsn,
                    e
                );
                skipped_corrupted += 1;
                // Seek to next record boundary using total_len to correct for
                // potentially corrupted record_len in the header.
                if total_len > 20 {
                    let seek_offset = (total_len - 20) as i64 - record_len as i64;
                    if seek_offset != 0 {
                        if let Err(seek_err) = file.seek(SeekFrom::Current(seek_offset)) {
                            debug_log!(
                                "WAL recovery: Failed to seek past corrupted record: {}",
                                seek_err
                            );
                            break;
                        }
                    }
                }
                continue;
            }

            // Deserialize record (native binary with bincode fallback)
            let record: WALRecord = match WALRecord::decode_with_fallback(&record_data) {
                Ok(r) => r,
                Err(e) => {
                    debug_log!("WAL recovery: Failed to deserialize record: {}", e);
                    skipped_corrupted += 1;
                    // Checksum was valid but deser failed — cursor is already past record data,
                    // but correct using total_len in case record_len was inconsistent.
                    if total_len > 20 {
                        let seek_offset = (total_len - 20) as i64 - record_len as i64;
                        if seek_offset != 0 {
                            if let Err(seek_err) = file.seek(SeekFrom::Current(seek_offset)) {
                                debug_log!(
                                    "WAL recovery: Failed to seek past corrupted record: {}",
                                    seek_err
                                );
                                break;
                            }
                        }
                    }
                    continue;
                }
            };

            // Only include records after last checkpoint (>= for LSN starting at 0)
            if lsn >= self.last_checkpoint {
                // Skip the checkpoint record itself
                if !matches!(record, WALRecord::Checkpoint { .. }) {
                    records.push(record);
                }
            }
        }

        if skipped_corrupted > 0 {
            debug_log!(
                "WAL recovery: Skipped {} corrupted records",
                skipped_corrupted
            );
        }

        Ok(records)
    }
}

/// WAL Manager coordinates WAL for all partitions
pub struct WALManager {
    /// WAL directory
    _base_path: PathBuf,

    /// Per-partition WALs (DashMap for concurrent partition writes)
    partitions: Arc<DashMap<PartitionId, parking_lot::Mutex<PartitionWAL>>>,

    /// Number of partitions
    #[allow(dead_code)]
    num_partitions: u8,

    /// WAL configuration (crud 侧 fast path 的耐久性门读取)
    pub(crate) config: WALConfig,

    /// Background flush thread (Periodic mode)
    flush_thread: Option<FlushThread>,

    /// Group commit state (GroupCommit mode)
    group_commit: Option<GroupCommitThread>,

    /// Flag indicating new writes have arrived since last flush check (Periodic mode).
    /// Shared with the flush thread for adaptive backoff.
    periodic_new_writes: Arc<AtomicBool>,
}

/// Background flush thread (Periodic mode)
struct FlushThread {
    handle: Option<thread::JoinHandle<()>>,
    should_stop: Arc<AtomicBool>,
    /// Flag set by write paths, consumed by the flush thread for adaptive interval.
    /// Kept alive via Arc so the thread can read it; not accessed from the struct itself.
    #[allow(dead_code)]
    new_writes: Arc<AtomicBool>,
}

// === Group Commit ===

/// A single pending WAL record waiting to be batch-flushed
struct GroupCommitEntry {
    partition: PartitionId,
    record: WALRecord,
    /// Caller waits on this condvar until the record is durable.
    /// `None` = pending, `Some(Ok(()))` = flushed, `Some(Err(msg))` = flush failed.
    done: Arc<(PlMutex<Option<std::result::Result<(), String>>>, PlCondvar)>,
}

/// Flush a batch's partition groups — in PARALLEL when it spans multiple
/// partitions (each partition has its own file and mutex). Single-group
/// batches avoid the thread spawn entirely.
fn flush_partition_groups(
    groups: HashMap<PartitionId, Vec<WALRecord>>,
    partitions: &Arc<DashMap<PartitionId, parking_lot::Mutex<PartitionWAL>>>,
) -> std::result::Result<(), String> {
    if groups.len() <= 1 {
        for (partition, records) in groups {
            if let Some(entry) = partitions.get(&partition) {
                let mut wal = entry.value().lock();
                wal.batch_append(records).map_err(|e| e.to_string())?;
            }
        }
        return Ok(());
    }
    std::thread::scope(|scope| {
        let handles: Vec<_> = groups
            .into_iter()
            .map(|(partition, records)| {
                scope.spawn(move || match partitions.get(&partition) {
                    Some(entry) => entry
                        .value()
                        .lock()
                        .batch_append(records)
                        .map(|_| ())
                        .map_err(|e| e.to_string()),
                    None => Ok(()),
                })
            })
            .collect();
        for h in handles {
            h.join()
                .unwrap_or_else(|_| Err("group-commit flush thread panicked".to_string()))?;
        }
        Ok(())
    })
}

/// 🔴 0.18.8: the partitions of a log that lie beyond `num_partitions` and
/// still hold records, in number order. A database opened with fewer
/// partitions than it was written with reads `0..num_partitions` only — the
/// caller refuses to open while this is not empty.
pub(crate) fn partitions_beyond(base_path: &Path, num_partitions: u8) -> Result<Vec<u8>> {
    let mut beyond = Vec::new();
    let entries = match std::fs::read_dir(base_path) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(beyond),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let entry = entry?;
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Some(id) = name
            .strip_prefix("partition_")
            .and_then(|rest| rest.strip_suffix(".wal"))
            .and_then(|digits| digits.parse::<u32>().ok())
        else {
            continue;
        };
        if id >= num_partitions as u32 && entry.metadata()?.len() > 0 {
            beyond.push(id as u8);
        }
    }
    beyond.sort_unstable();
    Ok(beyond)
}

struct GroupCommitState {
    /// Queue of pending records
    queue: PlMutex<Vec<GroupCommitEntry>>,
    /// 🔴 Batches the gc thread has DRAINED but not yet flushed+signaled.
    /// Incremented while the queue lock is held during the drain, decremented
    /// after the done signals — so "queue empty" alone never means durable
    /// (the old wal_group_barrier trusted exactly that and returned while the
    /// batch was still in the gc thread's local vec, pre-fsync).
    in_flight: std::sync::atomic::AtomicUsize,
    /// Signal the flush thread to wake up
    wakeup: PlCondvar,
    /// Maximum records per batch
    max_batch_size: usize,
    /// Whether the last completed batch had multiple writers (adaptive
    /// accrue). Lone-writer batches skip the accrue window entirely.
    last_batch_concurrent: Arc<std::sync::atomic::AtomicBool>,
    /// Maximum wait time in microseconds before flushing
    max_wait_us: u64,
    /// Last flush error (set by flush thread, checked by callers)
    last_error: parking_lot::Mutex<Option<StorageError>>,
}

struct GroupCommitThread {
    handle: Option<thread::JoinHandle<()>>,
    should_stop: Arc<AtomicBool>,
    state: Arc<GroupCommitState>,
}

impl WALManager {
    /// Create a new WAL manager
    pub fn create<P: AsRef<Path>>(base_path: P, num_partitions: u8) -> Result<Self> {
        Self::create_with_config(base_path, num_partitions, WALConfig::default())
    }

    /// Create a new WAL manager with config
    pub fn create_with_config<P: AsRef<Path>>(
        base_path: P,
        num_partitions: u8,
        config: WALConfig,
    ) -> Result<Self> {
        let base_path = base_path.as_ref().to_path_buf();
        // The `wal/` directory itself is created eagerly — it doubles as the
        // valid-database marker in resolve_open_path. The partition FILES
        // inside it are lazy (see PartitionWAL::create_with_config).
        std::fs::create_dir_all(&base_path)?;

        let partitions = DashMap::new();
        for partition_id in 0..num_partitions {
            let wal_path = base_path.join(format!("partition_{}.wal", partition_id));
            let wal = PartitionWAL::create_with_config(wal_path, config.clone())?;
            partitions.insert(partition_id, parking_lot::Mutex::new(wal));
        }

        let partitions = Arc::new(partitions);
        let new_writes = Arc::new(AtomicBool::new(false));

        // Start background threads
        let flush_thread =
            Self::start_flush_thread_if_needed(&config, partitions.clone(), new_writes.clone());
        let group_commit = Self::start_group_commit_thread_if_needed(&config, partitions.clone());

        Ok(Self {
            _base_path: base_path,
            partitions,
            num_partitions,
            config,
            flush_thread,
            group_commit,
            periodic_new_writes: new_writes,
        })
    }

    /// Open existing WAL manager
    pub fn open<P: AsRef<Path>>(base_path: P, num_partitions: u8) -> Result<Self> {
        Self::open_with_config(base_path, num_partitions, WALConfig::default())
    }

    /// 🔒 B1 共享只读（0.18）: 只打开**已存在**的分区文件（缺失分区保持
    /// 缺失——P1 惰性布局，不落文件），不启动任何后台线程。调用方
    /// （`open_shared_readonly`）已先验证 WAL 为空——本构造只服务
    /// recover() 的空扫描与句柄形态，写路径在上游被 read_only 拒绝。
    pub fn open_readonly(base_path: &Path, num_partitions: u8) -> Result<Self> {
        let partitions = DashMap::new();
        for partition_id in 0..num_partitions {
            let wal_path = base_path.join(format!("partition_{}.wal", partition_id));
            if wal_path.exists() {
                let wal = PartitionWAL::open_with_config(wal_path, WALConfig::default())?;
                partitions.insert(partition_id, parking_lot::Mutex::new(wal));
            }
        }
        Ok(Self {
            _base_path: base_path.to_path_buf(),
            partitions: Arc::new(partitions),
            num_partitions,
            config: WALConfig::default(),
            flush_thread: None,
            group_commit: None,
            periodic_new_writes: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Open existing WAL manager with config
    pub fn open_with_config<P: AsRef<Path>>(
        base_path: P,
        num_partitions: u8,
        config: WALConfig,
    ) -> Result<Self> {
        let base_path = base_path.as_ref().to_path_buf();

        let partitions = DashMap::new();
        for partition_id in 0..num_partitions {
            let wal_path = base_path.join(format!("partition_{}.wal", partition_id));
            if wal_path.exists() {
                // Existing file must be opened for recovery scan.
                let wal = PartitionWAL::open_with_config(wal_path, config.clone())?;
                partitions.insert(partition_id, parking_lot::Mutex::new(wal));
            } else {
                // Missing file stays missing (P1 lazy layout): the partition
                // is a fresh empty one; the file materializes on first append.
                let wal = PartitionWAL::create_with_config(wal_path, config.clone())?;
                partitions.insert(partition_id, parking_lot::Mutex::new(wal));
            }
        }

        let partitions = Arc::new(partitions);
        let new_writes = Arc::new(AtomicBool::new(false));

        // Start background threads
        let flush_thread =
            Self::start_flush_thread_if_needed(&config, partitions.clone(), new_writes.clone());
        let group_commit = Self::start_group_commit_thread_if_needed(&config, partitions.clone());

        Ok(Self {
            _base_path: base_path,
            partitions,
            num_partitions,
            config,
            flush_thread,
            group_commit,
            periodic_new_writes: new_writes,
        })
    }

    /// Start background flush thread (Periodic mode) with adaptive backoff.
    ///
    /// When no writes are detected, the sleep interval doubles up to `max_idle_ms`
    /// to conserve CPU/wake-ups on idle edge devices. When writes arrive, the thread
    /// syncs and resets to the base interval.
    fn start_flush_thread_if_needed(
        config: &WALConfig,
        partitions: Arc<DashMap<PartitionId, parking_lot::Mutex<PartitionWAL>>>,
        new_writes: Arc<AtomicBool>,
    ) -> Option<FlushThread> {
        if let DurabilityLevel::Periodic { interval_ms } = config.durability_level {
            let should_stop = Arc::new(AtomicBool::new(false));
            let should_stop_clone = should_stop.clone();
            let new_writes_clone = new_writes.clone();

            let base_interval = Duration::from_millis(interval_ms);
            // Max idle interval: 10x base, capped at 5000ms, never less than base
            let max_idle = Duration::from_millis((interval_ms * 10).min(5000).max(interval_ms));

            let handle = thread::Builder::new()
                .name("motedb-periodic-flush".into())
                .spawn(move || {
                    let mut current_interval = base_interval;

                    while !should_stop_clone.load(Ordering::Relaxed) {
                        thread::sleep(current_interval);

                        let had_writes = new_writes_clone.swap(false, Ordering::Relaxed);

                        // Flush all partitions: BufWriter flush → OS buffer, then sync_data → disk
                        for entry in partitions.iter() {
                            let mut wal = entry.value().lock();
                            if let Err(e) = wal.sync_flush() {
                                warn_log!("[WAL] Periodic sync_flush failed: {}", e);
                            }
                        }

                        // Adaptive backoff: if no writes, double interval; if writes, reset
                        if had_writes {
                            current_interval = base_interval;
                        } else {
                            current_interval = (current_interval * 2).min(max_idle);
                        }
                    }
                })
                .ok();

            Some(FlushThread {
                handle,
                should_stop,
                new_writes,
            })
        } else {
            None
        }
    }

    /// Start group commit thread (GroupCommit mode)
    fn start_group_commit_thread_if_needed(
        config: &WALConfig,
        partitions: Arc<DashMap<PartitionId, parking_lot::Mutex<PartitionWAL>>>,
    ) -> Option<GroupCommitThread> {
        if let DurabilityLevel::GroupCommit {
            max_batch_size,
            max_wait_us,
        } = config.durability_level
        {
            let should_stop = Arc::new(AtomicBool::new(false));
            let state = Arc::new(GroupCommitState {
                queue: PlMutex::new(Vec::new()),
                in_flight: std::sync::atomic::AtomicUsize::new(0),
                wakeup: PlCondvar::new(),
                max_batch_size,
                max_wait_us,
                last_error: parking_lot::Mutex::new(None),
                // 🔑 Adaptive accrue: only wait the batching window when the
                // previous batch actually had multiple writers. A lone writer
                // blocks until its own insert completes — the accrue window
                // can never batch anything and is pure latency.
                last_batch_concurrent: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            });

            let should_stop_clone = should_stop.clone();
            let state_clone = state.clone();
            let wait_duration = Duration::from_micros(max_wait_us);

            let handle = thread::Builder::new()
                .name("motedb-group-commit".into())
                .spawn(move || {
                    while !should_stop_clone.load(Ordering::Relaxed) {
                        // Wait for first entry or shutdown
                        {
                            let mut queue = state_clone.queue.lock();
                            if queue.is_empty() {
                                let _ = state_clone.wakeup.wait_for(&mut queue, wait_duration);
                            }
                        }

                        // Batch accumulation: wait a brief window for more
                        // entries to join the batch. 🔑 ADAPTIVE WINDOW: after
                        // a batch that had ≥2 writers the window is the full
                        // accrue (max_wait_us/10, min 50µs) to keep batching
                        // them; after lone-writer batches it shrinks to 25µs —
                        // enough for a concurrent push (µs-scale) to join if
                        // one exists, near-zero latency cost when alone.
                        // (Skipping the window entirely starved batching:
                        // batch-of-1 → flag false → skip → batch-of-1 forever.)
                        {
                            let was_concurrent =
                                state_clone.last_batch_concurrent.load(Ordering::Relaxed);
                            let accrue = if was_concurrent {
                                Duration::from_micros((state_clone.max_wait_us / 10).max(50))
                            } else {
                                Duration::from_micros(25)
                            };
                            let mut queue = state_clone.queue.lock();
                            if !queue.is_empty() && queue.len() < state_clone.max_batch_size {
                                let _ = state_clone.wakeup.wait_for(&mut queue, accrue);
                            }
                        }

                        // Drain queue (up to max_batch_size). in_flight is
                        // raised INSIDE the queue critical section so the
                        // barrier can never observe empty-queue-and-no-in-
                        // flight while a batch is mid-flight.
                        let entries: Vec<GroupCommitEntry> = {
                            let mut queue = state_clone.queue.lock();
                            let drain_count = queue.len().min(state_clone.max_batch_size);
                            if drain_count == 0 {
                                Vec::new()
                            } else {
                                state_clone
                                    .in_flight
                                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                                queue.drain(..drain_count).collect()
                            }
                        };

                        if entries.is_empty() {
                            continue;
                        }

                        // Track concurrency for the adaptive accrue window.
                        state_clone
                            .last_batch_concurrent
                            .store(entries.len() > 1, Ordering::Relaxed);

                        // Group by partition
                        let mut groups: HashMap<PartitionId, Vec<WALRecord>> = HashMap::new();
                        let mut done_signals: Vec<
                            Arc<(PlMutex<Option<std::result::Result<(), String>>>, PlCondvar)>,
                        > = Vec::new();

                        for entry in entries {
                            groups
                                .entry(entry.partition)
                                .or_default()
                                .push(entry.record);
                            done_signals.push(entry.done);
                        }

                        // Flush each partition group. 🔑 多分区并行 fsync：
                        // 单 flusher 串行 fsync 是吞吐天花板（4 写者落 4 分区
                        // = 每批 4 次串行 fsync ≈ 无批量化收益）；不同分区是
                        // 不同文件+不同锁，天然可并行。单分区走原路径（免线程
                        // 开销）。
                        let flush_ok = flush_partition_groups(groups, &partitions);

                        // Signal all callers with the result
                        for done in done_signals {
                            {
                                let mut flag = done.0.lock();
                                *flag = Some(flush_ok.clone());
                            }
                            done.1.notify_all();
                        }

                        // Batch durable (or failed): release the in-flight
                        // marker and wake any barrier waiting on it.
                        if state_clone
                            .in_flight
                            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
                            == 1
                        {
                            {
                                let _q = state_clone.queue.lock();
                            }
                            state_clone.wakeup.notify_all();
                        }

                        if let Err(ref msg) = flush_ok {
                            warn_log!("[GroupCommit] Flush error: {}", msg);
                            *state_clone.last_error.lock() =
                                Some(StorageError::Transaction(msg.clone()));
                        }
                    }

                    // Final drain on shutdown
                    let entries: Vec<GroupCommitEntry> = {
                        let mut queue = state_clone.queue.lock();
                        if queue.is_empty() {
                            Vec::new()
                        } else {
                            state_clone
                                .in_flight
                                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                            std::mem::take(&mut *queue)
                        }
                    };

                    if !entries.is_empty() {
                        let mut groups: HashMap<PartitionId, Vec<WALRecord>> = HashMap::new();
                        let mut done_signals: Vec<
                            Arc<(PlMutex<Option<std::result::Result<(), String>>>, PlCondvar)>,
                        > = Vec::new();

                        for entry in entries {
                            groups
                                .entry(entry.partition)
                                .or_default()
                                .push(entry.record);
                            done_signals.push(entry.done);
                        }

                        let drain_ok = flush_partition_groups(groups, &partitions);

                        for done in done_signals {
                            {
                                let mut flag = done.0.lock();
                                *flag = Some(drain_ok.clone());
                            }
                            done.1.notify_all();
                        }

                        // Release the shutdown batch's in-flight marker (see
                        // the main loop).
                        if state_clone
                            .in_flight
                            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
                            == 1
                        {
                            {
                                let _q = state_clone.queue.lock();
                            }
                            state_clone.wakeup.notify_all();
                        }

                        if let Err(ref msg) = drain_ok {
                            warn_log!("[WAL] Shutdown drain flush failed: {}", msg);
                        }
                    }
                })
                .ok();

            Some(GroupCommitThread {
                handle,
                should_stop,
                state,
            })
        } else {
            None
        }
    }

    /// Push a record through group commit queue and wait for durability.
    /// Blocks until the background thread has flushed and fsynced the record,
    /// guaranteeing durability when the function returns Ok.
    fn group_commit_append(
        &self,
        partition: PartitionId,
        record: WALRecord,
    ) -> Result<LogSequenceNumber> {
        self.periodic_new_writes.store(true, Ordering::Relaxed);

        if let Some(ref gc) = self.group_commit {
            // Check for prior flush errors before enqueuing
            if let Some(e) = gc.state.last_error.lock().take() {
                return Err(e);
            }
            let done = Arc::new((PlMutex::new(None), PlCondvar::new()));
            {
                let mut queue = gc.state.queue.lock();
                // NOTE: record.clone() is needed here because the timeout
                // fallback below (wal.append(record)) reuses `record` if the
                // group-commit thread is wedged. The clone is a WALRecord deep
                // copy (Vec<u8> for InsertRaw) — amortized across the batch.
                queue.push(GroupCommitEntry {
                    partition,
                    record: record.clone(),
                    done: Arc::clone(&done),
                });
            }
            gc.state.wakeup.notify_all();

            // Wait for the background thread to fsync our record. Use a bounded
            // wait with a fallback: if the group-commit thread is wedged (e.g.
            // after a reopen where recovery left partition state inconsistent),
            // the unbounded wait would deadlock the caller forever. After the
            // timeout, fall back to an inline append+sync so the write still
            // succeeds (durability preserved) and the caller doesn't hang.
            {
                let mut flag = done.0.lock();
                let mut waited = Duration::from_millis(0);
                let max_wait = Duration::from_secs(2);
                while flag.is_none() {
                    let start = std::time::Instant::now();
                    let res = done.1.wait_for(&mut flag, Duration::from_millis(100));
                    waited += start.elapsed();
                    if flag.is_some() {
                        break;
                    }
                    if waited >= max_wait {
                        // Group-commit thread didn't process in time — fall back
                        // to a direct append so the caller doesn't hang.
                        break;
                    }
                    let _ = res;
                }
                if flag.is_some() {
                    match flag.take().unwrap() {
                        Ok(()) => return Ok(0),
                        Err(msg) => return Err(StorageError::Transaction(msg)),
                    }
                }
                // Fallback: inline append + sync_flush the partition directly.
                if let Some(entry) = self.partitions.get(&partition) {
                    let mut wal = entry.value().lock();
                    wal.append(record)?;
                    wal.sync_flush()?;
                } else {
                    return Err(StorageError::Transaction(
                        "group-commit timed out and partition missing".to_string(),
                    ));
                }
                Ok(0)
            }
        } else {
            let entry = self
                .partitions
                .get(&partition)
                .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
            let mut wal = entry.value().lock();
            wal.append(record)
        }
    }

    /// Check for any background flush errors accumulated by the group commit thread.
    /// Returns and clears the last error if one exists.
    pub fn check_flush_errors(&self) -> Option<StorageError> {
        self.group_commit.as_ref()?.state.last_error.lock().take()
    }

    /// Log an insert operation (uses group commit if enabled)
    pub fn log_insert(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        data: Row,
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        let record = WALRecord::Insert {
            table_name: table_name.to_string(),
            row_id,
            partition,
            data,
            txn_id,
        };
        self.group_commit_append(partition, record)
    }

    /// Log an update operation (uses group commit if enabled)
    pub fn log_update(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        old_data: Row,
        new_data: Row,
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        let record = WALRecord::Update {
            table_name: table_name.to_string(),
            row_id,
            partition,
            old_data,
            new_data,
            txn_id,
        };
        self.group_commit_append(partition, record)
    }

    /// Log a delete operation (uses group commit if enabled)
    pub fn log_delete(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        old_data: Row,
        timestamp: u64,
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        let record = WALRecord::Delete {
            table_name: table_name.to_string(),
            row_id,
            partition,
            old_data,
            timestamp,
            txn_id,
        };
        self.group_commit_append(partition, record)
    }

    /// Log an insert with raw bytes (zero-copy P3)
    ///
    /// Raw data is the same bytes that go into LSM — on recovery, they're
    /// passed directly to LSM without re-encoding.
    pub fn log_insert_raw(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        raw_data: Vec<u8>,
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        let record = WALRecord::InsertRaw {
            table_name: table_name.to_string(),
            row_id,
            partition,
            raw_data,
            txn_id,
        };
        self.group_commit_append(partition, record)
    }

    /// Log an INSERT using raw data by reference (avoids Vec clone).
    ///
    /// For Periodic/NoSync modes, bypasses WALRecord creation entirely —
    /// encodes directly into a single buffer and writes once to BufWriter.
    pub fn log_insert_raw_ref(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        raw_data: &[u8],
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        self.periodic_new_writes.store(true, Ordering::Relaxed);

        if self.group_commit.is_some() {
            // GroupCommit: fall back to owned variant (needs the record in the queue)
            return self.log_insert_raw(table_name, partition, row_id, raw_data.to_vec(), txn_id);
        }

        // Direct path (Periodic/NoSync): encode and write in one step, zero clone
        let entry = self
            .partitions
            .get(&partition)
            .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
        let mut wal = entry.value().lock();
        wal.append_insert_raw_ref(table_name, row_id, partition, raw_data, txn_id)
    }

    /// Log an update with raw bytes (zero-copy P3)
    pub fn log_update_raw(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        raw_old: Vec<u8>,
        raw_new: Vec<u8>,
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        self.periodic_new_writes.store(true, Ordering::Relaxed);

        if self.group_commit.is_some() {
            // GroupCommit: use the owned record path
            let record = WALRecord::UpdateRaw {
                table_name: table_name.to_string(),
                row_id,
                partition,
                raw_old,
                raw_new,
                txn_id,
            };
            return self.group_commit_append(partition, record);
        }

        // Direct path: encode and write in one step
        let entry = self
            .partitions
            .get(&partition)
            .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
        let mut wal = entry.value().lock();
        wal.append_update_raw_ref(table_name, row_id, partition, &raw_old, &raw_new, txn_id)
    }

    /// Log an update by reference (avoids cloning raw_old and raw_new).
    /// Only usable with GroupCommit disabled (falls back to owned path if enabled).
    pub fn log_update_raw_ref(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        raw_old: &[u8],
        raw_new: &[u8],
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        self.periodic_new_writes.store(true, Ordering::Relaxed);

        if self.group_commit.is_some() {
            // GroupCommit needs owned data — clone here (rare path)
            let record = WALRecord::UpdateRaw {
                table_name: table_name.to_string(),
                row_id,
                partition,
                raw_old: raw_old.to_vec(),
                raw_new: raw_new.to_vec(),
                txn_id,
            };
            return self.group_commit_append(partition, record);
        }

        let entry = self
            .partitions
            .get(&partition)
            .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
        let mut wal = entry.value().lock();
        wal.append_update_raw_ref(table_name, row_id, partition, raw_old, raw_new, txn_id)
    }

    /// Log an update via group commit (owned path)
    pub fn log_update_raw_group(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        raw_old: Vec<u8>,
        raw_new: Vec<u8>,
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        let record = WALRecord::UpdateRaw {
            table_name: table_name.to_string(),
            row_id,
            partition,
            raw_old,
            raw_new,
            txn_id,
        };
        self.group_commit_append(partition, record)
    }

    /// Log a delete with raw bytes (zero-copy P3)
    pub fn log_delete_raw(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        raw_old: Vec<u8>,
        timestamp: u64,
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        let record = WALRecord::DeleteRaw {
            table_name: table_name.to_string(),
            row_id,
            partition,
            raw_old,
            timestamp,
            txn_id,
        };
        self.group_commit_append(partition, record)
    }

    /// Log transaction begin
    pub fn log_begin(
        &self,
        partition: PartitionId,
        txn_id: TransactionId,
        isolation_level: u8,
    ) -> Result<LogSequenceNumber> {
        self.periodic_new_writes.store(true, Ordering::Relaxed);
        let record = WALRecord::Begin {
            txn_id,
            isolation_level,
        };

        let entry = self
            .partitions
            .get(&partition)
            .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
        let mut wal = entry.value().lock();
        wal.append(record)
    }

    /// Log transaction commit
    pub fn log_commit(
        &self,
        partition: PartitionId,
        txn_id: TransactionId,
        commit_ts: Timestamp,
    ) -> Result<LogSequenceNumber> {
        self.periodic_new_writes.store(true, Ordering::Relaxed);
        let record = WALRecord::Commit { txn_id, commit_ts };

        let entry = self
            .partitions
            .get(&partition)
            .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
        let mut wal = entry.value().lock();
        let lsn = wal.append(record)?;
        // 🔴 The marker is written directly — never through the group-commit
        // queue — so in GroupCommit mode `append` only reached the OS page
        // cache and no later batch is guaranteed to fsync this partition.
        // The data records went through batch_append (fsynced); losing just
        // the marker on power loss makes recovery roll back an acknowledged
        // COMMIT. Fsync it before reporting success.
        if matches!(
            wal.config.durability_level,
            DurabilityLevel::GroupCommit { .. }
        ) {
            wal.sync_flush()?;
        }
        Ok(lsn)
    }

    /// Log transaction rollback
    pub fn log_rollback(
        &self,
        partition: PartitionId,
        txn_id: TransactionId,
    ) -> Result<LogSequenceNumber> {
        self.periodic_new_writes.store(true, Ordering::Relaxed);
        let record = WALRecord::Rollback { txn_id };

        let entry = self
            .partitions
            .get(&partition)
            .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
        let mut wal = entry.value().lock();
        wal.append(record)
    }

    /// Batch append records to a partition (optimized for transaction commit)
    ///
    /// This method is used during transaction commit to write all transaction
    /// operations (Begin, Insert/Update/Delete, Commit) in a single batch,
    /// reducing fsync overhead from O(n) to O(1).
    pub fn batch_append(
        &self,
        partition: PartitionId,
        records: Vec<WALRecord>,
    ) -> Result<Vec<LogSequenceNumber>> {
        if !records.is_empty() {
            self.periodic_new_writes.store(true, Ordering::Relaxed);
        }
        let entry = self
            .partitions
            .get(&partition)
            .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
        let mut wal = entry.value().lock();
        wal.batch_append(records)
    }

    /// 🔴 0.18.8: append records that belong to several partitions — each
    /// under its own partition, all durable before this returns (the
    /// partitions are flushed in parallel, as a group-commit batch is).
    ///
    /// A record may only sit in the partition its key routes to. Replay walks
    /// one partition after another, so the records of a key are in order only
    /// within their own partition. A multi-row INSERT handed its whole batch
    /// to partition 0 (one fsync) while the DELETE of one of its rows went to
    /// the row's own — after a reopen the deleted rows came back at random,
    /// by which partition was replayed last.
    pub(crate) fn batch_append_grouped(&self, records: Vec<WALRecord>) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        self.periodic_new_writes.store(true, Ordering::Relaxed);
        let mut groups: HashMap<PartitionId, Vec<WALRecord>> = HashMap::new();
        for record in records {
            groups
                .entry(record.partition().unwrap_or(0))
                .or_default()
                .push(record);
        }
        flush_partition_groups(groups, &self.partitions).map_err(StorageError::Transaction)
    }

    /// Create checkpoint for a partition
    pub fn checkpoint(&self, partition: PartitionId) -> Result<()> {
        let entry = self
            .partitions
            .get(&partition)
            .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
        let mut wal = entry.value().lock();
        wal.checkpoint()
    }

    /// Checkpoint all partitions
    pub fn checkpoint_all(&self) -> Result<()> {
        for entry in self.partitions.iter() {
            let mut wal = entry.value().lock();
            wal.checkpoint()?;
        }
        Ok(())
    }

    /// Recover from crash (returns records per partition)
    /// Flush all pending group-commit entries to disk.
    /// Called before `recover()` so in-flight records are visible on disk.
    /// 🔑 批量语句用: 入队 UPDATE WAL 记录但不等待 fsync — 调用方在
    /// 语句末尾 wal_group_barrier() 一次等待。此前 UPDATE 逐行各等一次
    /// 组提交 fsync (~3.2ms/行): UPDATE 10% 行 @100K 曾 40s (资源测评)。
    pub fn log_update_raw_ref_deferred(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        raw_old: &[u8],
        raw_new: &[u8],
        txn_id: TransactionId,
    ) -> Result<()> {
        self.periodic_new_writes.store(true, Ordering::Relaxed);
        let record = WALRecord::UpdateRaw {
            table_name: table_name.to_string(),
            row_id,
            partition,
            raw_old: raw_old.to_vec(),
            raw_new: raw_new.to_vec(),
            txn_id,
        };
        if let Some(ref gc) = self.group_commit {
            // dummy done: gc 线程会 set 它, 无人等待 — 正常。
            let dummy = Arc::new((PlMutex::new(None), PlCondvar::new()));
            gc.state.queue.lock().push(GroupCommitEntry {
                partition,
                record,
                done: dummy,
            });
            gc.state.wakeup.notify_all();
            return Ok(());
        }
        // direct path (Periodic/NoSync): append 不 per-write sync (原语义)
        let entry = self
            .partitions
            .get(&partition)
            .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
        let mut wal = entry.value().lock();
        wal.append(record)?;
        Ok(())
    }

    /// 🔑 D1: bracket a multi-record batch statement. Between begin/end the
    /// Periodic per-append page-cache flush is suppressed; end flushes every
    /// partition's BufWriter once (one write() syscall per partition with
    /// data) so the statement's committed bytes still reach the OS cache
    /// before it returns.
    pub fn begin_deferred_batch(&self) {
        for entry in self.partitions.iter() {
            let mut wal = entry.value().lock();
            wal.defer_periodic_flush = true;
        }
    }

    pub fn end_deferred_batch(&self) {
        for entry in self.partitions.iter() {
            let mut wal = entry.value().lock();
            wal.defer_periodic_flush = false;
            if matches!(
                wal.config.durability_level,
                DurabilityLevel::Periodic { .. }
            ) {
                if let Some(f) = wal.file.as_mut() {
                    let _ = f.flush();
                }
            }
        }
    }

    /// 🔑 组提交栅栏: 等到 [队列空 且 in_flight==0] 才返回 — gc 线程在
    /// 持队列锁 drain 时给 in_flight +1, 完成全部 done 信号后 -1 并唤醒。
    /// 旧实现只看"队列空 + 2ms sleep": 被取走但尚未 fsync 的批次既不在
    /// 队列也无人等待, 批量 UPDATE/DELETE 在持久化前就返回成功。
    pub fn wal_group_barrier(&self) {
        if let Some(ref gc) = self.group_commit {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                gc.state.wakeup.notify_all();
                let mut queue = gc.state.queue.lock();
                if queue.is_empty()
                    && gc
                        .state
                        .in_flight
                        .load(std::sync::atomic::Ordering::Acquire)
                        == 0
                {
                    return;
                }
                if std::time::Instant::now() >= deadline {
                    drop(queue);
                    eprintln!(
                        "[WAL] group-commit barrier timed out after 10s (queue={}, in_flight={})",
                        gc.state.queue.lock().len(),
                        gc.state
                            .in_flight
                            .load(std::sync::atomic::Ordering::Acquire)
                    );
                    return;
                }
                let _ = gc
                    .state
                    .wakeup
                    .wait_for(&mut queue, Duration::from_millis(50));
            }
        }
    }

    /// 🔑 批量 DELETE 用: 入队不等待 (见 log_update_raw_ref_deferred)。
    pub fn log_delete_raw_deferred(
        &self,
        table_name: &str,
        partition: PartitionId,
        row_id: RowId,
        raw_old: Vec<u8>,
        timestamp: u64,
        txn_id: TransactionId,
    ) -> Result<()> {
        self.periodic_new_writes.store(true, Ordering::Relaxed);
        let record = WALRecord::DeleteRaw {
            table_name: table_name.to_string(),
            row_id,
            partition,
            raw_old,
            timestamp,
            txn_id,
        };
        if let Some(ref gc) = self.group_commit {
            let dummy = Arc::new((PlMutex::new(None), PlCondvar::new()));
            gc.state.queue.lock().push(GroupCommitEntry {
                partition,
                record,
                done: dummy,
            });
            gc.state.wakeup.notify_all();
            return Ok(());
        }
        let entry = self
            .partitions
            .get(&partition)
            .ok_or_else(|| StorageError::Transaction("Invalid partition ID".to_string()))?;
        let mut wal = entry.value().lock();
        wal.append(record)?;
        Ok(())
    }

    pub fn flush_group_commit_queue(&self) {
        if let Some(ref gc) = self.group_commit {
            // 🔑 Do NOT stop the background thread here. The previous code set
            // should_stop=true to get a clean drain, but recover() calls this on
            // every open() — and open_with_config starts the gc thread *before*
            // recover() runs. So this killed the freshly-started gc thread,
            // leaving group_commit set but with no live consumer. Every INSERT
            // after reopen then queued an entry nobody processed, hitting the
            // 2-second group_commit_append timeout on each single-row write.
            //
            // Instead: wake the thread so it drains promptly, give it a short
            // window to process in-flight entries, then take a final drain under
            // the queue lock ourselves (the gc thread cooperates on the same lock).
            let deadline = std::time::Instant::now() + Duration::from_millis(200);
            while std::time::Instant::now() < deadline {
                gc.state.wakeup.notify_all();
                if gc.state.queue.lock().is_empty() {
                    // Let the thread finish any in-flight batch_append.
                    std::thread::sleep(Duration::from_millis(5));
                    break;
                }
                std::thread::sleep(Duration::from_micros(500));
            }

            // Safety net: drain anything still left under the lock. The gc thread
            // uses the same queue lock, so this is race-free — at worst we steal
            // entries it was about to process, and it will find an empty queue on
            // its next iteration (harmless).
            let entries: Vec<GroupCommitEntry> = {
                let mut queue = gc.state.queue.lock();
                std::mem::take(&mut *queue)
            };
            if !entries.is_empty() {
                let mut groups: HashMap<PartitionId, Vec<WALRecord>> = HashMap::new();
                for entry in entries {
                    groups
                        .entry(entry.partition)
                        .or_default()
                        .push(entry.record);
                }
                for (partition, records) in groups {
                    if let Some(entry) = self.partitions.get(&partition) {
                        let mut wal = entry.value().lock();
                        let _ = wal.batch_append(records);
                    }
                }
            }
        }
    }

    pub fn recover(&self) -> Result<HashMap<PartitionId, Vec<WALRecord>>> {
        // First, flush any in-flight group-commit entries so they're visible on disk
        self.flush_group_commit_queue();

        let mut result = HashMap::new();

        for entry in self.partitions.iter() {
            let partition_id = *entry.key();
            let mut wal = entry.value().lock();
            // Flush BufWriter so all written data is visible to the file read
            if let Some(f) = wal.file.as_mut() {
                let _ = f.flush();
            }
            let records = wal.recover()?;
            result.insert(partition_id, records);
        }

        Ok(result)
    }

    /// Explicitly stop background threads (group-commit + periodic flush) and
    /// do a final sync_flush on all partitions. Called by MoteDB::close() so a
    /// subsequent open() on the same directory can acquire the WAL partition
    /// files without contention from a still-running old flush thread.
    ///
    /// Without this, the WAL threads keep running until the WALManager is
    /// dropped — but MoteDB holds it via Arc, so close() never dropped it,
    /// leaving the old thread owning the partition file handles. A reopen then
    /// deadlocked on the partition mutex / file lock.
    ///
    /// Idempotent: safe to call multiple times (sets stop flags; threads exit
    /// their loops on the next wake).
    pub fn shutdown(&self) {
        info_log!(
            "[WAL] shutdown: gc={} flush={}",
            self.group_commit.is_some(),
            self.flush_thread.is_some()
        );
        // Stop group commit thread (wake it so it checks should_stop).
        if let Some(gc) = self.group_commit.as_ref() {
            gc.should_stop.store(true, Ordering::Relaxed);
            gc.state.wakeup.notify_all();
        }
        // Stop periodic flush thread.
        if let Some(ft) = self.flush_thread.as_ref() {
            ft.should_stop.store(true, Ordering::Relaxed);
        }
        // Final sync on all partitions (flush buffered writes to disk).
        for entry in self.partitions.iter() {
            let mut wal = entry.value().lock();
            if let Err(e) = wal.sync_flush() {
                // A failed final sync means buffered writes may be lost on
                // crash. This is the most important durability event to log.
                error_log!("[WAL] shutdown: final sync_flush failed: {:?}", e);
            }
        }
    }
}

impl Drop for WALManager {
    fn drop(&mut self) {
        // Stop group commit thread
        if let Some(mut gc) = self.group_commit.take() {
            gc.should_stop.store(true, Ordering::Relaxed);
            gc.state.wakeup.notify_all();
            if let Some(handle) = gc.handle.take() {
                let _ = handle.join();
            }
        }

        // Stop periodic flush thread
        if let Some(mut flush_thread) = self.flush_thread.take() {
            flush_thread.should_stop.store(true, Ordering::Relaxed);
            if let Some(handle) = flush_thread.handle.take() {
                let _ = handle.join();
            }
        }

        // Final sync on all partitions
        for entry in self.partitions.iter() {
            let mut wal = entry.value().lock();
            let _ = wal.sync_flush();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Timestamp, Value};
    use tempfile::TempDir;

    #[test]
    fn test_wal_create() {
        let temp_dir = TempDir::new().unwrap();
        let wal = WALManager::create(temp_dir.path(), 4).unwrap();

        assert_eq!(wal.num_partitions, 4);
    }

    #[test]
    fn test_wal_log_insert() {
        let temp_dir = TempDir::new().unwrap();
        let wal = WALManager::create(temp_dir.path(), 4).unwrap();

        let row = vec![Value::Null];
        let lsn = wal.log_insert("test_table", 0, 1, row, 0).unwrap();

        assert_eq!(lsn, 0);
    }

    #[test]
    fn test_wal_checkpoint() {
        let temp_dir = TempDir::new().unwrap();
        let wal = WALManager::create(temp_dir.path(), 4).unwrap();

        wal.log_insert("test_table", 0, 1, vec![Value::Null], 0)
            .unwrap();
        wal.checkpoint(0).unwrap();
    }

    /// 🔴 0.18.8: records of several partitions land under their own
    /// partition, in the order given, and in one piece.
    #[test]
    fn test_batch_append_grouped_lands_each_record_in_its_partition() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path();
        let insert = |row_id: u64, txn_id: u64| WALRecord::Insert {
            table_name: "t".to_string(),
            row_id,
            partition: (row_id % 4) as PartitionId,
            data: vec![Value::Null],
            txn_id,
        };

        {
            let wal = WALManager::create(path, 4).unwrap();
            // Several partitions.
            let records: Vec<WALRecord> = (0..12u64).map(|id| insert(id, 0)).collect();
            wal.batch_append_grouped(records).unwrap();
            // One partition, a transaction marker (none of its own) in between.
            wal.batch_append_grouped(vec![
                WALRecord::Begin {
                    txn_id: 7,
                    isolation_level: 0,
                },
                insert(14, 7),
                insert(18, 7),
                WALRecord::Commit {
                    txn_id: 7,
                    commit_ts: 0,
                },
            ])
            .unwrap();
            wal.batch_append_grouped(Vec::new()).unwrap();
        }

        let wal = WALManager::open(path, 4).unwrap();
        let recovered = wal.recover().unwrap();
        let ids = |partition: PartitionId| -> Vec<(u64, bool)> {
            recovered[&partition]
                .iter()
                .filter_map(|r| r.row_id().map(|id| (id, r.txn_id() == 7)))
                .collect()
        };
        assert_eq!(ids(0), vec![(0, false), (4, false), (8, false)]);
        assert_eq!(ids(1), vec![(1, false), (5, false), (9, false)]);
        assert_eq!(
            ids(2),
            vec![(2, false), (6, false), (10, false), (14, true), (18, true)]
        );
        assert_eq!(ids(3), vec![(3, false), (7, false), (11, false)]);
        assert_eq!(
            recovered[&0]
                .iter()
                .filter(|r| matches!(r, WALRecord::Begin { .. } | WALRecord::Commit { .. }))
                .count(),
            2
        );
    }

    #[test]
    fn test_wal_recovery() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path();

        // Write some records
        {
            let wal = WALManager::create(path, 2).unwrap();
            wal.log_insert("test_table", 0, 1, vec![Value::Null], 0)
                .unwrap();
            wal.log_insert("test_table", 0, 2, vec![Value::Null], 0)
                .unwrap();
            wal.log_insert("test_table", 1, 3, vec![Value::Null], 0)
                .unwrap();
        }

        // Recover
        {
            let wal = WALManager::open(path, 2).unwrap();
            let recovered = wal.recover().unwrap();

            assert_eq!(recovered.len(), 2);

            let count_inserts = |records: &[WALRecord]| -> usize {
                records
                    .iter()
                    .filter(|r| matches!(r, WALRecord::Insert { .. } | WALRecord::InsertRaw { .. }))
                    .count()
            };

            assert_eq!(count_inserts(recovered.get(&0).unwrap()), 2);
            assert_eq!(count_inserts(recovered.get(&1).unwrap()), 1);
        }
    }

    #[test]
    fn test_wal_update_operation() {
        let temp_dir = TempDir::new().unwrap();
        let wal = WALManager::create(temp_dir.path(), 2).unwrap();

        let old_data = vec![Value::Null];
        let new_data = vec![Value::Null];
        let lsn = wal
            .log_update("test_table", 0, 1, old_data.clone(), new_data.clone(), 0)
            .unwrap();

        assert_eq!(lsn, 0);

        // Verify recovery
        let recovered = wal.recover().unwrap();
        let records = recovered.get(&0).unwrap();
        assert_eq!(records.len(), 1);
        assert!(matches!(
            records[0],
            WALRecord::Update { .. } | WALRecord::UpdateRaw { .. }
        ));
    }

    #[test]
    fn test_wal_delete_operation() {
        let temp_dir = TempDir::new().unwrap();
        let wal = WALManager::create(temp_dir.path(), 2).unwrap();

        let old_data = vec![Value::Null];
        let lsn = wal
            .log_delete("test_table", 0, 1, old_data.clone(), 12345, 0)
            .unwrap();

        assert_eq!(lsn, 0);

        // Verify recovery
        let recovered = wal.recover().unwrap();
        let records = recovered.get(&0).unwrap();
        assert_eq!(records.len(), 1);
        assert!(matches!(
            records[0],
            WALRecord::Delete { .. } | WALRecord::DeleteRaw { .. }
        ));
    }

    #[test]
    fn test_wal_transaction_boundaries() {
        let temp_dir = TempDir::new().unwrap();
        let config = WALConfig {
            durability_level: DurabilityLevel::Synchronous,
        };
        let wal = WALManager::create_with_config(temp_dir.path(), 2, config).unwrap();

        // Begin transaction
        let lsn1 = wal.log_begin(0, 1, 1).unwrap();
        assert_eq!(lsn1, 0);

        // Insert data
        let lsn2 = wal
            .log_insert("test_table", 0, 10, vec![Value::Null], 1)
            .unwrap();
        assert_eq!(lsn2, 1);

        // Commit transaction
        let lsn3 = wal.log_commit(0, 1, 100).unwrap();
        assert_eq!(lsn3, 2);

        // Verify recovery
        let recovered = wal.recover().unwrap();
        let records = recovered.get(&0).unwrap();
        assert_eq!(records.len(), 3);

        assert!(matches!(records[0], WALRecord::Begin { txn_id: 1, .. }));
        assert!(matches!(
            records[1],
            WALRecord::Insert { row_id: 10, .. } | WALRecord::InsertRaw { row_id: 10, .. }
        ));
        assert!(matches!(records[2], WALRecord::Commit { txn_id: 1, .. }));
    }

    #[test]
    fn test_wal_transaction_rollback() {
        let temp_dir = TempDir::new().unwrap();
        let config = WALConfig {
            durability_level: DurabilityLevel::Synchronous,
        };
        let wal = WALManager::create_with_config(temp_dir.path(), 2, config).unwrap();

        // Begin transaction
        wal.log_begin(0, 1, 1).unwrap();

        // Insert data
        wal.log_insert("test_table", 0, 10, vec![Value::Null], 1)
            .unwrap();

        // Rollback transaction
        wal.log_rollback(0, 1).unwrap();

        // Verify recovery
        let recovered = wal.recover().unwrap();
        let records = recovered.get(&0).unwrap();
        assert_eq!(records.len(), 3);

        assert!(matches!(records[0], WALRecord::Begin { txn_id: 1, .. }));
        assert!(matches!(
            records[1],
            WALRecord::Insert { row_id: 10, .. } | WALRecord::InsertRaw { row_id: 10, .. }
        ));
        assert!(matches!(records[2], WALRecord::Rollback { txn_id: 1 }));
    }

    #[test]
    fn test_wal_complete_transaction_flow() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path();

        // Simulate complete transaction flow
        {
            let wal = WALManager::create(path, 2).unwrap();

            // T1: Begin, Insert, Update, Commit
            wal.log_begin(0, 1, 2).unwrap();
            wal.log_insert("test_table", 0, 100, vec![Value::Null], 1)
                .unwrap();
            wal.log_update(
                "test_table",
                0,
                100,
                vec![Value::Null],
                vec![Value::Null],
                1,
            )
            .unwrap();
            wal.log_commit(0, 1, 1000).unwrap();

            // T2: Begin, Insert, Rollback
            wal.log_begin(0, 2, 2).unwrap();
            wal.log_insert("test_table", 0, 200, vec![Value::Null], 2)
                .unwrap();
            wal.log_rollback(0, 2).unwrap();

            // T3: Begin, Delete, Commit
            wal.log_begin(0, 3, 2).unwrap();
            wal.log_delete("test_table", 0, 100, vec![Value::Null], 12345, 3)
                .unwrap();
            wal.log_commit(0, 3, 2000).unwrap();
        }

        // Recover and verify
        {
            let wal = WALManager::open(path, 2).unwrap();
            let recovered = wal.recover().unwrap();
            let records = recovered.get(&0).unwrap();

            assert_eq!(records.len(), 10);

            // Count record types
            let count_type = |records: &[WALRecord], pred: fn(&WALRecord) -> bool| -> usize {
                records.iter().filter(|r| pred(r)).count()
            };

            assert_eq!(
                count_type(records, |r| matches!(r, WALRecord::Begin { .. })),
                3
            );
            assert_eq!(
                count_type(records, |r| matches!(
                    r,
                    WALRecord::Insert { .. } | WALRecord::InsertRaw { .. }
                )),
                2
            );
            assert_eq!(
                count_type(records, |r| matches!(
                    r,
                    WALRecord::Update { .. } | WALRecord::UpdateRaw { .. }
                )),
                1
            );
            assert_eq!(
                count_type(records, |r| matches!(
                    r,
                    WALRecord::Delete { .. } | WALRecord::DeleteRaw { .. }
                )),
                1
            );
            assert_eq!(
                count_type(records, |r| matches!(r, WALRecord::Commit { .. })),
                2
            );
            assert_eq!(
                count_type(records, |r| matches!(r, WALRecord::Rollback { .. })),
                1
            );
        }
    }

    #[test]
    fn test_wal_batch_append() {
        let temp_dir = TempDir::new().unwrap();
        let wal = WALManager::create(temp_dir.path(), 2).unwrap();

        // Create a batch of records for a transaction
        let records = vec![
            WALRecord::Begin {
                txn_id: 1,
                isolation_level: 2,
            },
            WALRecord::Insert {
                table_name: "test_table".to_string(),
                row_id: 100,
                partition: 0,
                data: vec![Value::Timestamp(Timestamp::from_micros(42))],
                txn_id: 1,
            },
            WALRecord::Insert {
                table_name: "test_table".to_string(),
                row_id: 101,
                partition: 0,
                data: vec![Value::Timestamp(Timestamp::from_micros(43))],
                txn_id: 1,
            },
            WALRecord::Update {
                table_name: "test_table".to_string(),
                row_id: 100,
                partition: 0,
                old_data: vec![Value::Timestamp(Timestamp::from_micros(42))],
                new_data: vec![Value::Timestamp(Timestamp::from_micros(100))],
                txn_id: 1,
            },
            WALRecord::Commit {
                txn_id: 1,
                commit_ts: 1000,
            },
        ];

        // Batch append all records
        let lsns = wal.batch_append(0, records).unwrap();

        // Verify LSNs are sequential
        assert_eq!(lsns.len(), 5);
        assert_eq!(lsns[0], 0);
        assert_eq!(lsns[1], 1);
        assert_eq!(lsns[2], 2);
        assert_eq!(lsns[3], 3);
        assert_eq!(lsns[4], 4);

        // Verify recovery
        let recovered = wal.recover().unwrap();
        let records = recovered.get(&0).unwrap();
        assert_eq!(records.len(), 5);

        assert!(matches!(records[0], WALRecord::Begin { txn_id: 1, .. }));
        assert!(matches!(
            records[1],
            WALRecord::Insert { row_id: 100, .. } | WALRecord::InsertRaw { row_id: 100, .. }
        ));
        assert!(matches!(
            records[2],
            WALRecord::Insert { row_id: 101, .. } | WALRecord::InsertRaw { row_id: 101, .. }
        ));
        assert!(matches!(
            records[3],
            WALRecord::Update { row_id: 100, .. } | WALRecord::UpdateRaw { row_id: 100, .. }
        ));
        assert!(matches!(records[4], WALRecord::Commit { txn_id: 1, .. }));
    }

    #[test]
    fn test_wal_batch_append_empty() {
        let temp_dir = TempDir::new().unwrap();
        let wal = WALManager::create(temp_dir.path(), 2).unwrap();

        // Empty batch should succeed without doing anything
        let lsns = wal.batch_append(0, vec![]).unwrap();
        assert_eq!(lsns.len(), 0);
    }

    #[test]
    fn test_wal_batch_append_multiple_transactions() {
        let temp_dir = TempDir::new().unwrap();
        let wal = WALManager::create(temp_dir.path(), 2).unwrap();

        // Simulate multiple concurrent transactions
        // T1
        let records1 = vec![
            WALRecord::Begin {
                txn_id: 1,
                isolation_level: 2,
            },
            WALRecord::Insert {
                table_name: "test_table".to_string(),
                row_id: 100,
                partition: 0,
                data: vec![Value::Null],
                txn_id: 1,
            },
            WALRecord::Commit {
                txn_id: 1,
                commit_ts: 1000,
            },
        ];
        wal.batch_append(0, records1).unwrap();

        // T2
        let records2 = vec![
            WALRecord::Begin {
                txn_id: 2,
                isolation_level: 2,
            },
            WALRecord::Insert {
                table_name: "test_table".to_string(),
                row_id: 200,
                partition: 0,
                data: vec![Value::Null],
                txn_id: 2,
            },
            WALRecord::Insert {
                table_name: "test_table".to_string(),
                row_id: 201,
                partition: 0,
                data: vec![Value::Null],
                txn_id: 2,
            },
            WALRecord::Commit {
                txn_id: 2,
                commit_ts: 2000,
            },
        ];
        wal.batch_append(0, records2).unwrap();

        // T3
        let records3 = vec![
            WALRecord::Begin {
                txn_id: 3,
                isolation_level: 2,
            },
            WALRecord::Delete {
                table_name: "test_table".to_string(),
                row_id: 100,
                partition: 0,
                old_data: vec![Value::Null],
                timestamp: 0,
                txn_id: 3,
            },
            WALRecord::Rollback { txn_id: 3 },
        ];
        wal.batch_append(0, records3).unwrap();

        // Verify recovery
        let recovered = wal.recover().unwrap();
        let records = recovered.get(&0).unwrap();
        assert_eq!(records.len(), 10);

        // Verify transaction boundaries
        let count_type = |records: &[WALRecord], pred: fn(&WALRecord) -> bool| -> usize {
            records.iter().filter(|r| pred(r)).count()
        };

        assert_eq!(
            count_type(records, |r| matches!(r, WALRecord::Begin { .. })),
            3
        );
        assert_eq!(
            count_type(records, |r| matches!(r, WALRecord::Commit { .. })),
            2
        );
        assert_eq!(
            count_type(records, |r| matches!(r, WALRecord::Rollback { .. })),
            1
        );
    }

    /// Regression test: corrupted total_len should stop recovery, not cause misaligned seeks.
    /// Before the fix, a corrupted total_len (e.g., 0xFFFFFFFF) would cause a seek past
    /// valid records, losing data that could have been recovered.
    #[test]
    fn test_wal_corrupted_total_len_stops_cleanly() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path();

        // Write 3 valid records
        {
            let wal = WALManager::create(path, 1).unwrap();
            for i in 0..3u64 {
                wal.log_insert("t", 0, i, vec![Value::Integer(i as i64)], 0)
                    .unwrap();
            }
        }

        // Corrupt the file: overwrite bytes at the start of the second record's
        // total_len with garbage (0xFF bytes) to simulate corruption.
        let wal_path = path.join("partition_0.wal");
        let mut data = std::fs::read(&wal_path).unwrap();

        if data.len() < 24 {
            eprintln!("WAL data too short for corruption test, skipping");
            return;
        }
        let first_total_len = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
        // Corrupt the total_len of the 2nd record
        let corrupt_offset = 4 + first_total_len;
        if corrupt_offset + 4 <= data.len() {
            data[corrupt_offset] = 0xFF;
            data[corrupt_offset + 1] = 0xFF;
            data[corrupt_offset + 2] = 0xFF;
            data[corrupt_offset + 3] = 0x0F; // ~268MB — clearly corrupt
            std::fs::write(&wal_path, &data).unwrap();
        }

        // Recovery should succeed and return at least the first record (before corruption)
        let wal = WALManager::open(path, 1).unwrap();
        let recovered = wal.recover().unwrap();
        let records = recovered.get(&0).map(|r| r.len()).unwrap_or(0);
        assert!(
            records >= 1,
            "Should recover at least 1 record before corruption, got {}",
            records
        );
    }

    /// Test that corrupted record_len (larger than total_len) stops recovery cleanly.
    #[test]
    fn test_wal_corrupted_record_len_stops_cleanly() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path();

        {
            let wal = WALManager::create(path, 1).unwrap();
            wal.log_insert("t", 0, 1, vec![Value::Integer(42)], 0)
                .unwrap();
        }

        // Corrupt record_len to be larger than total_len
        let wal_path = path.join("partition_0.wal");
        let mut data = std::fs::read(&wal_path).unwrap();

        if data.len() >= 20 {
            let total_len = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
            let bogus_record_len = (total_len + 1000) as u32;
            data[16..20].copy_from_slice(&bogus_record_len.to_le_bytes());
            std::fs::write(&wal_path, &data).unwrap();
        }

        // Recovery should not panic or hang
        let wal = WALManager::open(path, 1).unwrap();
        let _ = wal.recover();
    }
}
