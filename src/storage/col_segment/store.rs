use super::manifest::Manifest;
use super::merge::MergeCursor;
use super::segment::Segment;
use crate::sql::ast::BinaryOperator;
use crate::storage::lsm::columnar::{
    ColumnTypeTag, ColumnarSSTableBuilder, FixedSegment, TextSegment,
};
use crate::types::{ArcString, ColumnType, Value};
use crate::Result;
use arc_swap::ArcSwap;
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

/// Result of a single-pass aggregate scan (SUM/AVG/MIN/MAX/COUNT).
/// Computed without per-row Value allocation.
#[derive(Default, Clone)]
pub struct AggregateResult {
    pub count: i64,      // non-NULL values (for COUNT(col))
    pub null_count: i64, // NULL values (for COUNT(*) = count + null_count)
    pub int_sum: i64,
    pub float_sum: crate::types::CompSum,
    pub has_float: bool,
    pub min_int: i64,
    pub max_int: i64,
    pub min_float: f64,
    pub max_float: f64,
}

/// Aggregated stats over a (possibly empty) filtered set, used by the
/// `COUNT(*) + SUM/MIN/MAX WHERE textcol = 'val'` fast path. Carries both the
/// integer and float accumulators; the caller selects based on `is_int`.
/// When `count == 0`, the min/max fields hold their sentinels (i64::MAX/MIN or
/// ±∞) so callers can map an empty set to NULL rather than 0.
pub struct AggStats {
    /// NON-NULL aggregate values seen (SQL COUNT(col) semantics). For
    /// COUNT(*) use `count + null_count` (matching rows).
    pub count: i64,
    /// Matching rows whose aggregate value is NULL (or whose column is absent
    /// from a segment) — COUNT(*) = count + null_count.
    pub null_count: i64,
    pub is_int: bool,
    pub sum_i: i64,
    pub min_i: i64,
    pub max_i: i64,
    pub sum_f: crate::types::CompSum,
    pub min_f: f64,
    pub max_f: f64,
}

/// Result of a multi-predicate fused aggregate scan (all predicates ANDed).
/// Produced by [`ColSegmentStore::aggregate_multi_filtered`].
#[derive(Default, Clone)]
pub struct MultiAggResult {
    /// Rows matching ALL predicates — COUNT(*) over the filtered set.
    pub rows: i64,
    /// One entry per requested aggregate column (index-aligned with the
    /// caller's `agg_cols` slice).
    pub per_col: Vec<AggregateResult>,
}

// ── Comparison helpers for count_filtered (zero-allocation) ──────────
#[inline]
fn cmp_opt<T: Copy + PartialEq + PartialOrd>(
    v: Option<T>,
    target: Option<T>,
    op: &crate::sql::ast::BinaryOperator,
) -> bool {
    use crate::sql::ast::BinaryOperator;
    let (v, t) = match (v, target) {
        (Some(a), Some(b)) => (a, b),
        _ => return false,
    };
    match op {
        BinaryOperator::Eq => v == t,
        BinaryOperator::Ne => v != t,
        BinaryOperator::Lt => v.partial_cmp(&t) == Some(std::cmp::Ordering::Less),
        BinaryOperator::Gt => v.partial_cmp(&t) == Some(std::cmp::Ordering::Greater),
        BinaryOperator::Le => matches!(
            v.partial_cmp(&t),
            Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
        ),
        BinaryOperator::Ge => matches!(
            v.partial_cmp(&t),
            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
        ),
        _ => false,
    }
}

#[inline]
fn cmp_opt_f64(v: Option<f64>, target: Option<f64>, op: &crate::sql::ast::BinaryOperator) -> bool {
    cmp_opt(v, target, op)
}

#[inline]
fn cmp_str(v: Option<&str>, target: Option<&str>, op: &crate::sql::ast::BinaryOperator) -> bool {
    use crate::sql::ast::BinaryOperator;
    let (v, t) = match (v, target) {
        (Some(a), Some(b)) => (a, b),
        _ => return false,
    };
    match op {
        BinaryOperator::Eq => v == t,
        BinaryOperator::Ne => v != t,
        BinaryOperator::Lt => v < t,
        BinaryOperator::Gt => v > t,
        BinaryOperator::Le => v <= t,
        BinaryOperator::Ge => v >= t,
        _ => false,
    }
}

/// A filter literal split into the typed views the segment-side aggregate
/// scans compare against (`count_filtered`, `aggregate_filtered`,
/// `aggregate_multi_filtered`). Built once per predicate; the `cell_*_matches`
/// functions below are the single place deciding how a cell of each column
/// kind relates to it. The three scans used to carry a hand-written copy each,
/// and every copy had its own gaps: BOOLEAN columns against numeric literals,
/// BLOB columns, incomparable types under `<>`.
#[derive(Clone, Copy)]
struct FilterTarget<'a> {
    /// The literal itself is NULL: it never matches, whatever the operator.
    null: bool,
    b: Option<bool>,
    /// Plain integers, plus the storage form of DATE (days) and TIMESTAMP
    /// (microseconds).
    i: Option<i64>,
    /// Float literals, and integer literals as seen by a FLOAT column.
    f: Option<f64>,
    s: Option<&'a str>,
    bytes: Option<&'a [u8]>,
}

impl<'a> FilterTarget<'a> {
    fn new(target: &'a Value) -> Self {
        Self {
            null: matches!(target, Value::Null),
            b: if let Value::Bool(b) = target {
                Some(*b)
            } else {
                None
            },
            i: ColSegmentStore::target_as_i64(target),
            f: match target {
                Value::Float(v) => Some(*v),
                Value::Integer(v) => Some(*v as f64),
                _ => None,
            },
            s: if let Value::Text(t) = target {
                Some(t.as_str())
            } else {
                None
            },
            bytes: if let Value::Blob(b) = target {
                Some(b.as_slice())
            } else {
                None
            },
        }
    }

    /// A cell whose type cannot be compared with the literal's (a TEXT column
    /// against a number, an INT column against text, …). Engine-wide rule
    /// (`vector_exec::incomparable_tv`): `<>` holds for every non-NULL cell
    /// and nothing else does.
    fn incomparable(&self, non_null: bool, op: &BinaryOperator) -> bool {
        non_null && !self.null && matches!(op, BinaryOperator::Ne)
    }
}

/// Integer / Timestamp / Date storage (raw i64). A Boolean literal compares
/// numerically, as it does on the row paths (`id = TRUE`).
#[inline]
fn cell_i64_matches(v: Option<i64>, op: &BinaryOperator, ft: &FilterTarget) -> bool {
    if let Some(ti) = ft.i {
        return cmp_opt(v, Some(ti), op);
    }
    if let Some(tf) = ft.f {
        return cmp_opt_f64(v.map(|x| x as f64), Some(tf), op);
    }
    if let Some(tb) = ft.b {
        return cmp_opt(v, Some(tb as i64), op);
    }
    ft.incomparable(v.is_some(), op)
}

#[inline]
fn cell_f64_matches(v: Option<f64>, op: &BinaryOperator, ft: &FilterTarget) -> bool {
    if let Some(tf) = ft.f {
        return cmp_opt_f64(v, Some(tf), op);
    }
    if let Some(tb) = ft.b {
        return cmp_opt_f64(v, Some(tb as i64 as f64), op);
    }
    ft.incomparable(v.is_some(), op)
}

/// A Boolean literal compares directly; a numeric one with TRUE = 1 /
/// FALSE = 0, so `flag = 1` matches the TRUE rows and `flag <> 2` every
/// non-NULL row.
#[inline]
fn cell_bool_matches(v: Option<bool>, op: &BinaryOperator, ft: &FilterTarget) -> bool {
    if let Some(tb) = ft.b {
        return cmp_opt(v, Some(tb), op);
    }
    if let Some(ti) = ft.i {
        return cmp_opt(v.map(|b| b as i64), Some(ti), op);
    }
    if let Some(tf) = ft.f {
        return cmp_opt_f64(v.map(|b| b as i64 as f64), Some(tf), op);
    }
    ft.incomparable(v.is_some(), op)
}

#[inline]
fn cell_text_matches(t: &TextSegment, i: usize, op: &BinaryOperator, ft: &FilterTarget) -> bool {
    if let Some(ts) = ft.s {
        return if matches!(op, BinaryOperator::Eq) {
            t.eq_bytes(i, ts.as_bytes())
        } else {
            cmp_str(t.get_str(i), Some(ts), op)
        };
    }
    ft.incomparable(!t.is_null(i), op)
}

/// `cell_text_matches` for a value that is not in a segment (a buffered row).
#[inline]
fn text_value_matches(v: Option<&str>, op: &BinaryOperator, ft: &FilterTarget) -> bool {
    match ft.s {
        Some(ts) => cmp_str(v, Some(ts), op),
        None => ft.incomparable(v.is_some(), op),
    }
}

/// A BLOB cell comes from a Text-layout column and must not go through its
/// `&str` accessors — the bytes are not UTF-8. Compared bytewise, in the same
/// order as `Value`.
fn cell_blob_matches(t: &TextSegment, i: usize, op: &BinaryOperator, ft: &FilterTarget) -> bool {
    let v = t.get_bytes(i);
    let Some(v) = v else {
        return false;
    };
    let Some(target) = ft.bytes else {
        return ft.incomparable(true, op);
    };
    bytes_order_matches(v.cmp(target), op)
}

/// Bytewise order → predicate, shared by `cell_blob_matches` and the buffered
/// twin below.
#[inline]
fn bytes_order_matches(ord: std::cmp::Ordering, op: &BinaryOperator) -> bool {
    use std::cmp::Ordering;
    match ord {
        Ordering::Less => matches!(
            op,
            BinaryOperator::Lt | BinaryOperator::Le | BinaryOperator::Ne
        ),
        Ordering::Greater => {
            matches!(
                op,
                BinaryOperator::Gt | BinaryOperator::Ge | BinaryOperator::Ne
            )
        }
        Ordering::Equal => matches!(
            op,
            BinaryOperator::Eq | BinaryOperator::Le | BinaryOperator::Ge
        ),
    }
}

/// `cell_blob_matches` for a value that is not in a segment (a buffered row).
#[inline]
fn bytes_value_matches(v: Option<&[u8]>, op: &BinaryOperator, ft: &FilterTarget) -> bool {
    let Some(v) = v else {
        return false;
    };
    let Some(target) = ft.bytes else {
        return ft.incomparable(true, op);
    };
    bytes_order_matches(v.cmp(target), op)
}

/// Decode a single value from a ColumnarSSTableBuilder's raw column buffer.
/// Used by ColSegmentStore::get() to read buffered (unflushed) rows.
/// Format matches add_values: Integer/Timestamp = [8B i64 LE], Float = [8B f64 LE],
/// Bool = [1B], Text = [u16 len][bytes].
/// Per-column projected read at a RESOLVED segment row (shared by
/// get_projected / get_projected_multi). Column out of the segment's tag
/// range (ALTER-ed old segment) → NULL; variable-length columns (vector /
/// spatial / tensor) go through read_var_value_at, fixed-length through the
/// single-column fixed read.
/// One column of a merge-emitted row, encoded into the builder's raw
/// format (bytes + null flag). Reads through the bounded point readers
/// (fixed direct / text paged window / var-length per-row); a column
/// missing from a pre-ALTER segment gets the ADD COLUMN DEFAULT backfill
/// or a width-correct NULL placeholder.
/// Width-correct NULL placeholder for one column of a merge-emitted row.
/// The builder's column buffers must stay aligned with the column's
/// declared encoding: fixed 8 bytes (INT/FLOAT/TIMESTAMP/DATE), BOOL 1,
/// TEXT/BLOB a u32 length prefix, var-length (VECTOR/SPATIAL) a u16 dim.
/// 🔴 round-23: var-length columns use [0x0000] (dim/len 0 = NULL) — the
/// old bare [0xFFFF] parsed as a VALID non-null dim=65535 with no payload
/// and misaligned every later row for sequential walkers (post-merge
/// vector reads came back as 65535-dim zero vectors). The same class
/// recurred for DATE (8-byte column given a 2-byte placeholder) and BLOB
/// (u32-prefixed column given a 2-byte placeholder) when the widths were
/// spelled out per call site — keep them here only.
fn null_placeholder(ct: Option<&crate::types::ColumnType>) -> &'static [u8] {
    use crate::types::ColumnType;
    match ct {
        Some(
            ColumnType::Integer | ColumnType::Float | ColumnType::Timestamp | ColumnType::Date,
        ) => &[0u8; 8],
        Some(ColumnType::Boolean) => &[0u8],
        Some(ColumnType::Text | ColumnType::Blob) => &[0u8; 4],
        _ => &[0u8; 2],
    }
}

/// ADD COLUMN DEFAULT backfill for a pre-ALTER segment, encoded in the
/// builder's raw layout for the column's *declared* type. A literal that
/// cannot be coerced to the column (or any var-length column) yields None
/// so the caller falls back to a NULL placeholder — writing a foreign
/// layout (e.g. TEXT `[len][bytes]` for `DEFAULT '2024-01-01'` on a DATE
/// column) into a fixed-width column buffer misaligns every later row.
fn encode_default_for_column(
    ct: Option<&crate::types::ColumnType>,
    dv: &crate::types::Value,
) -> Option<Vec<u8>> {
    use crate::types::{ColumnType, Date, Timestamp, Value};
    let fixed = |v: i64| Some(v.to_le_bytes().to_vec());
    match (ct, dv) {
        (Some(ColumnType::Integer), Value::Integer(iv)) => fixed(*iv),
        (Some(ColumnType::Integer), Value::Float(fv)) if fv.is_finite() && fv.fract() == 0.0 => {
            fixed(*fv as i64)
        }
        (Some(ColumnType::Float), Value::Float(fv)) => Some(fv.to_le_bytes().to_vec()),
        (Some(ColumnType::Float), Value::Integer(iv)) => Some((*iv as f64).to_le_bytes().to_vec()),
        (Some(ColumnType::Boolean), Value::Bool(bv)) => Some(vec![u8::from(*bv)]),
        (Some(ColumnType::Boolean), Value::Integer(iv)) if *iv == 0 || *iv == 1 => {
            Some(vec![*iv as u8])
        }
        (Some(ColumnType::Timestamp), Value::Timestamp(tv)) => fixed(tv.as_micros()),
        (Some(ColumnType::Timestamp), Value::Integer(iv)) => fixed(*iv),
        (Some(ColumnType::Timestamp), Value::Text(s)) => {
            Timestamp::parse_iso(s.as_str()).and_then(|t| fixed(t.as_micros()))
        }
        (Some(ColumnType::Date), Value::Date(d)) => fixed(d.days() as i64),
        (Some(ColumnType::Date), Value::Text(s)) => {
            Date::parse(s.as_str()).and_then(|d| fixed(d.days() as i64))
        }
        (Some(ColumnType::Text), Value::Text(ts)) => {
            let bytes = ts.as_bytes();
            let mut b = (bytes.len() as u32).to_le_bytes().to_vec();
            b.extend_from_slice(bytes);
            Some(b)
        }
        // VECTOR columns only ever receive their default as a quoted
        // '[…]' literal (Value::Text) — parse it so ALTER's backfill writes
        // the real default instead of silently NULL-ing pre-existing rows
        // (post-ALTER inserts DO get the parsed default via coerce_row_to_
        // schema; the asymmetry showed as old rows NULL, new rows set).
        (Some(ColumnType::Tensor(dim)), Value::Text(ts)) => {
            let Some(Value::Vector(floats)) = Value::parse_bracketed_vector(ts.as_str()) else {
                return None;
            };
            if floats.len() != *dim {
                return None;
            }
            let mut b = (floats.len() as u16).to_le_bytes().to_vec();
            for f in floats.iter() {
                b.extend_from_slice(&f.to_le_bytes());
            }
            Some(b)
        }
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_column_raw(
    seg: &Segment,
    idx: usize,
    ci: usize,
    col_types: &[crate::types::ColumnType],
    new_col_default: Option<&crate::types::Value>,
    row_bytes: &mut Vec<Vec<u8>>,
    row_nulls: &mut Vec<bool>,
) -> Result<()> {
    use crate::types::Value;

    if ci >= seg.sst.column_tags.len() {
        // Column doesn't exist in this segment (ALTER TABLE ADD COLUMN).
        let ct = col_types.get(ci);
        if let Some(encoded) = new_col_default.and_then(|dv| encode_default_for_column(ct, dv)) {
            row_nulls.push(false);
            row_bytes.push(encoded);
            return Ok(());
        }
        row_nulls.push(true);
        row_bytes.push(null_placeholder(ct).to_vec());
        return Ok(());
    }

    let ct = &col_types[ci];
    let mut buf = Vec::new();
    // 🔴 0.18.7: 读不出来的值以前按 NULL 写进新段。合并走的便是这条路 —— 旧段在合并
    // 之后被回收, 于是一次 checkpoint / VACUUM / 自动压缩就把一列的损坏变成了永久
    // 的数据丢失, 而且不报错。现在第一个读不出来的值就中止合并（`finish()` 之前,
    // 什么都没写到盘上）, 旧段原样保留。
    let value = seg.try_read_column_at_idx(idx, ci, ct).map_err(|e| {
        crate::StorageError::Corruption(format!(
            "segment {}, row {}, column {ci}: {e}",
            seg.id, idx
        ))
    })?;
    let null = match value {
        Value::Integer(v) => {
            buf.extend_from_slice(&v.to_le_bytes());
            false
        }
        Value::Float(v) => {
            buf.extend_from_slice(&v.to_bits().to_le_bytes());
            false
        }
        Value::Timestamp(v) => {
            buf.extend_from_slice(&v.as_micros().to_le_bytes());
            false
        }
        Value::Bool(v) => {
            buf.push(if v { 1u8 } else { 0u8 });
            false
        }
        Value::Text(ts) => {
            buf.extend_from_slice(&(ts.len() as u32).to_le_bytes());
            buf.extend_from_slice(ts.as_bytes());
            false
        }
        Value::Blob(b) => {
            buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
            buf.extend_from_slice(b.as_slice());
            false
        }
        Value::Vector(v) => {
            // [dim:u16][f32×dim le] — one block copy: on LE targets the
            // f32 bit pattern IS the encoded form (per-element to_le_bytes
            // dominated vector-column merge time: 384 extends per row).
            if v.len() > u16::MAX as usize {
                return Err(crate::error::StorageError::InvalidData(format!(
                    "vector dimension {} exceeds the 65535 storage limit",
                    v.len()
                )));
            }
            buf.extend_from_slice(&(v.len() as u16).to_le_bytes());
            let bytes =
                unsafe { std::slice::from_raw_parts(v.0.as_ptr().cast::<u8>(), v.0.len() * 4) };
            buf.extend_from_slice(bytes);
            false
        }
        Value::Spatial(g) => {
            let bytes = bincode::serialize(&*g).unwrap_or_default();
            crate::storage::lsm::columnar::ColumnarSSTable::spatial_prefix_write(
                &mut buf,
                bytes.len(),
            );
            buf.extend_from_slice(&bytes);
            false
        }
        Value::Date(d) => {
            buf.extend_from_slice(&(d.days() as i64).to_le_bytes());
            false
        }
        _ => {
            buf.extend_from_slice(null_placeholder(Some(ct)));
            true
        }
    };
    row_nulls.push(null);
    row_bytes.push(buf);
    Ok(())
}

fn projected_value_at(
    seg: &Segment,
    idx: usize,
    col_pos: usize,
    ct: &crate::types::ColumnType,
) -> crate::types::Value {
    if col_pos >= seg.sst.column_tags.len() {
        return crate::types::Value::Null;
    }
    seg.read_column_at_idx(idx, col_pos, ct)
}

fn decode_buffered_value(
    buf: &crate::storage::lsm::columnar::ColumnarSSTableBuilder,
    col_idx: usize,
    row_idx: usize,
    _col_type: &ColumnType,
) -> Value {
    use crate::storage::lsm::columnar::ColumnTypeTag;
    // Check NULL flag first.
    if buf.null_flags.get(col_idx).and_then(|f| f.get(row_idx)) == Some(&true) {
        return Value::Null;
    }
    let tag = buf.column_tags.get(col_idx).copied();
    let raw = &buf.column_buffers[col_idx];
    match tag {
        // 🔒 BLOB: same builder layout as Text ([u32 len][bytes] rows) but
        // bytes verbatim — no UTF-8 lossy conversion.
        Some(ColumnTypeTag::Blob) => {
            let mut pos = 0usize;
            let mut r = 0usize;
            while pos + 4 <= raw.len() {
                let len = u32::from_le_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]])
                    as usize;
                pos += 4;
                if r == row_idx {
                    if pos + len > raw.len() {
                        return Value::Null;
                    }
                    return Value::Blob(crate::types::ArcBytes::new(raw[pos..pos + len].to_vec()));
                }
                pos += len;
                r += 1;
            }
            Value::Null
        }
        Some(ColumnTypeTag::Integer) => {
            let off = row_idx * 8;
            if off + 8 > raw.len() {
                return Value::Null;
            }
            Value::Integer(i64::from_le_bytes(raw[off..off + 8].try_into().unwrap()))
        }
        Some(ColumnTypeTag::Timestamp) => {
            let off = row_idx * 8;
            if off + 8 > raw.len() {
                return Value::Null;
            }
            let v = i64::from_le_bytes(raw[off..off + 8].try_into().unwrap());
            Value::Timestamp(crate::types::Timestamp::from_micros(v))
        }
        Some(ColumnTypeTag::Date) => {
            let off = row_idx * 8;
            if off + 8 > raw.len() {
                return Value::Null;
            }
            let v = i64::from_le_bytes(raw[off..off + 8].try_into().unwrap());
            Value::Date(crate::types::Date::from_days(v as i32))
        }
        Some(ColumnTypeTag::Float) => {
            let off = row_idx * 8;
            if off + 8 > raw.len() {
                return Value::Null;
            }
            Value::Float(f64::from_le_bytes(raw[off..off + 8].try_into().unwrap()))
        }
        Some(ColumnTypeTag::Bool) => {
            let off = row_idx;
            if off >= raw.len() {
                return Value::Null;
            }
            Value::Bool(raw[off] != 0)
        }
        Some(ColumnTypeTag::Text) => {
            // Text rows are variable-length: [u32 len][bytes], concatenated
            // (builder format; NULL rows carry len 0 — callers consult the
            // null flags / caller context for NULLness).
            let mut pos = 0usize;
            let mut r = 0usize;
            while pos + 4 <= raw.len() {
                let len = u32::from_le_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]])
                    as usize;
                pos += 4;
                if r == row_idx {
                    if pos + len > raw.len() {
                        return Value::Null;
                    }
                    return Value::Text(ArcString(std::sync::Arc::from(
                        std::str::from_utf8(&raw[pos..pos + len]).unwrap_or(""),
                    )));
                }
                pos += len;
                r += 1;
            }
            Value::Null
        }
        Some(ColumnTypeTag::Vector) => {
            // Vector rows are variable-length: [u16 dim][f32 × dim], concatenated.
            let mut pos = 0usize;
            let mut r = 0usize;
            while pos + 2 <= raw.len() {
                let dim = u16::from_le_bytes([raw[pos], raw[pos + 1]]) as usize;
                pos += 2;
                if r == row_idx {
                    if dim == 0 || pos + dim * 4 > raw.len() {
                        return Value::Null;
                    }
                    let mut out = Vec::with_capacity(dim);
                    for b in (0..dim * 4).step_by(4) {
                        out.push(f32::from_le_bytes(
                            raw[pos + b..pos + b + 4].try_into().unwrap(),
                        ));
                    }
                    return Value::Vector(crate::types::ArcVec::new(out));
                }
                pos += dim * 4;
                r += 1;
            }
            Value::Null
        }
        Some(ColumnTypeTag::Spatial) => {
            // 🔴 Spatial rows are variable-length too: [len-prefix][bincode
            // Geometry], concatenated (same layout as add_values). The arm was
            // missing, so every buffered row read its GEOMETRY column back as
            // NULL — a PK point lookup of an unflushed row, and worse the
            // row UPDATE / DELETE read before rewriting it: updating any other
            // column of a not-yet-flushed row blanked its geometry for good.
            let mut pos = 0usize;
            let mut r = 0usize;
            while pos < raw.len() {
                let Some((len, width)) =
                    crate::storage::lsm::columnar::ColumnarSSTable::spatial_prefix_read(raw, pos)
                else {
                    break;
                };
                if r == row_idx {
                    pos += width;
                    if len == 0 || pos + len > raw.len() {
                        return Value::Null;
                    }
                    return match bincode::deserialize::<crate::types::Geometry>(
                        &raw[pos..pos + len],
                    ) {
                        Ok(g) => Value::Spatial(std::boxed::Box::new(g)),
                        Err(_) => Value::Null,
                    };
                }
                pos += width + len;
                r += 1;
            }
            Value::Null
        }
        _ => Value::Null,
    }
}

/// Compaction trigger: merge when segment count reaches this.
const COMPACTION_SEGMENT_THRESHOLD: usize = 3;

/// Append-only multi-segment store for one columnar table.
pub struct ColSegmentStore {
    #[allow(dead_code)]
    table_name: String,
    dir: PathBuf,
    /// Active segments in ascending creation order (oldest first, newest at back).
    /// 🚀 ArcSwap 段列表：点查热路径每次 store.get 都要拿读锁 —— 单把
    /// RwLock 的读计数在多核下同一 cacheline 弹跳（并发负扩展的第二个
    /// 来源，与 row_cache 同病）。段列表读多写极少（仅 flush/merge 变更），
    /// ArcSwap 读侧完全无锁（load Arc 即返回）。Vec 语义：index 0 最旧、
    /// 末尾最新（与旧 VecDeque front/back 一致，iter/iter().rev() 等价）。
    segments: arc_swap::ArcSwap<Vec<Arc<Segment>>>,
    /// In-memory write buffer. Flushed as a delta segment (does not read old data).
    write_buf: Mutex<ColumnarSSTableBuilder>,
    /// Write lock serializing flush_buffer + merge_segments. Without this, a
    /// concurrent flush (triggered by ensure_query_visibility during a query)
    /// can create a segment that force_compact_all then misses or clobbers
    /// (the v0.5.0 large_batch_durability race — 5000 of 10000 rows lost).
    flush_merge_lock: parking_lot::Mutex<()>,
    next_segment_id: AtomicU64,
    /// 🔑 P2 global layout: the SHARED database-wide manifest (one file, one
    /// fd for all tables). Records are tagged with `table_id`. In local
    /// (unit-test) mode all stores in the test share one local manifest with
    /// `LOCAL_TABLE_ID`.
    manifest: super::manifest::SharedManifest,
    /// This table's registry id (or LOCAL_TABLE_ID in local mode).
    table_id: u32,
    /// Column types for this table. Lock-free atomic swap so ALTER TABLE
    /// ADD COLUMN can extend it without invalidating the store or risking
    /// deadlock with the write_buf / flush_merge_lock holders below.
    /// Reads do `let ct = self.col_types.load();` (cheap Arc clone) and
    /// then index `ct[pc]` via Deref coercion.
    col_types: ArcSwap<Vec<ColumnType>>,
    /// Cache for GROUP BY results: key = (group_col << 32 | agg_col).
    /// Invalidated by clear_cache() on any write (INSERT/UPDATE/DELETE).
    groupby_cache: RwLock<std::collections::HashMap<u64, Vec<(String, i64, f64)>>>,
    /// Cache for IN-hash query row indices: key = (col_pos << 64 | set_sig).
    /// Avoids re-scanning 300K rows against a HashSet on repeated calls.
    in_hash_cache: RwLock<std::collections::HashMap<u128, Vec<usize>>>,
    /// Point-query counter for periodic cache eviction. Decoded column data in
    /// col_cache can be large (~40MB per text column at 2M rows). To keep RSS
    /// bounded, we clear the cache every POINT_QUERY_EVICT_INTERVAL queries.
    /// This trades a one-time ~10ms re-decode for stable, bounded memory.
    point_query_count: AtomicU64,
    /// 🚀 Atomic mirror of write_buf.num_rows, so `get()` can skip the
    /// write_buf Mutex lock + rposition scan when the buffer is empty (the
    /// common steady-state case after flush). Without this, every point query
    /// pays ~20-40ns of Mutex lock/unlock even when the buffer is empty.
    buffered_count: AtomicU64,
    /// 🔴 0.18.8: the highest row id any append of this session stored (under
    /// the table's 32 bits), seeded from the segments at open. Read by the
    /// AUTO_INCREMENT paths to tell, in one load, that an id is above every
    /// key the table holds (`highest_row_id`).
    max_row_id_seen: AtomicU64,
    /// 🚀 compact_storage: segment 写入时 zstd 压缩 Fixed/Text 列。
    compact_storage: std::sync::atomic::AtomicBool,
    /// Retired segment ids whose files are not yet physically deleted.
    /// With deferred manifest fsync, files must outlive the manifest record
    /// that retires them (a power loss between "record durable" and "file
    /// deleted" must never leave the manifest referencing a deleted file).
    /// Deleted at sync points (`sync_manifest`), bounded by inline sync.
    pending_gc: Mutex<Vec<u64>>,
    /// 🔖 Dataset-commit GC filter (v0.14): when Some, sync_manifest must
    /// NOT physically delete segment ids for which the filter returns true
    /// (a dataset snapshot references the file). Held-back ids stay in
    /// pending_gc and are re-checked at every sync point.
    gc_filter: parking_lot::RwLock<Option<std::sync::Arc<dyn Fn(u64) -> bool + Send + Sync>>>,
    /// Whether cross-segment duplicate keys are possible (UPDATE/DELETE of an
    /// already-segmented key). Precise replacement for the old conservative
    /// `seg_count >= 2` heuristic — under tiered compaction the steady state
    /// is always [base, tail] (2 segments), and paying dedup on every scan
    /// for that cost 1.5-2.5x scan latency. Cleared by a FULL merge (single
    /// deduped segment); tail merges keep it (base∩tail overlap persists).
    overlap_possible: std::sync::atomic::AtomicBool,
    /// Total decoded-bytes budget for col_cache across this table's segments.
    /// The per-entry bound (COL_CACHE_CAP) limits cache WIDTH (columns), not
    /// total bytes — without this budget, a scan-heavy workload on a large
    /// table caches a decoded copy of ~the entire dataset (RSS grows linearly
    /// with data). When the total exceeds the budget we clear all segment
    /// col_caches; the next scan re-decodes. Atomic so set_() can be called
    /// after construction (same pattern as compact_storage).
    col_cache_budget_bytes: std::sync::atomic::AtomicUsize,
    /// Separate budget for decoded VECTOR columns (see
    /// DEFAULT_VECTOR_COL_CACHE_BUDGET_BYTES).
    vector_cache_budget_bytes: std::sync::atomic::AtomicUsize,
    /// 🔴 0.18.7: segment files that could not be opened at recovery, with the
    /// reason. Reported by `doctor()`; see [`UnopenableKind`] for what each
    /// one costs the table. `damaged_segment_present` lets the write paths
    /// answer "is there one?" without the lock.
    unopenable_segments: Mutex<Vec<UnopenableSegment>>,
    damaged_segment_present: std::sync::atomic::AtomicBool,
    /// 🔴 0.18.8: whether a segment the manifest lists is missing — the table
    /// takes no new rows until its file is back or it is given up (see
    /// [`UnopenableKind::Missing`]). Kept beside `damaged_segment_present`
    /// so the write paths answer "is there one?" without the lock.
    missing_segment_present: std::sync::atomic::AtomicBool,
    /// 🔴 0.18.8: the process-wide damage count (`columnar::damage_epoch`) as
    /// of the last look at the segments, and the highest count at which a
    /// damaged segment of this table was noted — a statement compares the two
    /// with the count it started at (see `MoteDB::damage_watch`).
    damage_seen_epoch: std::sync::atomic::AtomicU64,
    damage_noted_epoch: std::sync::atomic::AtomicU64,
    /// The segment whose keys a read found damaged, with the count at which
    /// it was noted.
    unplaceable: Mutex<Option<(u64, UnopenableSegment)>>,
    /// The damaged segment noted last, with the count at which it was noted
    /// — what a statement names when it fails over damage found while it read.
    last_damage: Mutex<Option<(u64, UnopenableSegment)>>,
    /// The table's row counter as the database keeps it (`MoteDB`'s
    /// `table_row_count`), when it has one: a segment taken out takes its
    /// live rows out of the count.
    row_counter: RwLock<Option<std::sync::Arc<std::sync::atomic::AtomicU64>>>,
    /// 🔴 0.18.8: the segments [`Self::count_live_rows`] left out because
    /// their keys could not be read. The counter is seeded from that count,
    /// so it never held their rows — and taking such a segment out of the
    /// table later ([`Self::drop_segment`]) must not take them off again.
    uncounted_segments: Mutex<std::collections::HashSet<u64>>,
    /// Whether a damaged segment refuses writes. Off only while the WAL
    /// replay at open applies records that were committed before.
    refuse_writes: std::sync::atomic::AtomicBool,
}

/// Default col_cache budget: 64MB per table. Caching decoded columns beyond
/// this duplicates data the OS page cache already holds for the segment files
/// (scans then stream via seek+read against hot pages). The old 256MB default
/// let a single 100K×384 vector column pin ~154MB of decoded heap per table —
/// query-phase RSS tracked data size, which is exactly what an embedded
/// engine must not do. Tunable via set_col_cache_budget for scan-heavy
/// workloads that prefer repeat-query speed over RSS.
pub const DEFAULT_COL_CACHE_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Separate per-table budget for decoded VECTOR columns. The vector top-k
/// path re-scans the whole column per query: a cached 100K×384 column
/// answers in ~6ms while streaming it from disk costs ~80ms — a 13× gap on
/// the engine's headline number. Text/fixed decodes stream cheaply (µs-level
/// per column chunk) and stay under the 64MB general budget, so only this
/// cache legitimately wants data-scale headroom.
/// 🔑 资源画像优先 (2026-09): 256MB 时 100K×384 表首查 knn 缓存解码副本
/// 峰值 +183~295MB RSS (超过嵌入式 ≤100MB 档位)。64MB 下超限段走 pread
/// 流式 (零 RSS 增量); 暖查代价见 README (4.4→21.5ms @154MB 表, 可用
/// set_vector_cache_budget / preset 按场景调回)。
pub const DEFAULT_VECTOR_COL_CACHE_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Clear col_cache after this many point queries to bound memory. At 2M rows,
/// one col_cache fill is ~88MB (5 columns). Clearing every 4096 queries keeps
/// peak RSS manageable while amortizing decode cost over many queries.
/// Raised from 32: the old value cleared caches every ~3 indexed queries
/// (10 gets/query), causing text_page_cache thrashing. text_page_cache is
/// tiny (~40KB/segment) and should stay warm.
const POINT_QUERY_EVICT_INTERVAL: u64 = 4096;

/// Where a segment's keys sit relative to its table's composite-key range
/// (see `ColSegmentStore::segment_key_status`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SegmentKeyStatus {
    /// Every key belongs to the table.
    Clean,
    /// Some keys belong to the table, some cannot — rewrite through the
    /// filtering merge.
    Mixed,
    /// No key belongs to the table — pure crash residue, drop the segment.
    AllForeign,
}

/// 🔴 0.18.7: a segment file of a table that was not loaded at recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnopenableKind {
    /// The file is there and cannot be opened — a header or footer no writer
    /// produced, bytes outside the file, an I/O error. It is left as it is:
    /// while it exists the table takes no new rows and no merge forgets
    /// anything, so restoring the file puts everything back.
    Damaged,
    /// The manifest lists the segment; its file is gone. Its rows may hold
    /// the same primary key as a row written now, and a merge would forget
    /// versions it has not read — so, as with a damaged file, the table takes
    /// no new rows until the file is back (close, put it back, open) or the
    /// segment is given up (`ALTER TABLE … FORGET MISSING SEGMENTS`).
    Missing,
    /// 🔴 0.18.8: the file opened and is loaded, and a read found that it is
    /// not what was written — text offsets that do not line up with their
    /// bytes, a block whose checksum does not match. What was read before
    /// that is still served; from then on the table is treated as if the file
    /// could not be opened: no new rows, no index built over it, no merge
    /// that forgets anything, until the file is restored.
    Corrupt,
    /// 🔴 0.18.8: worse — what a read found damaged is the row map's keys. A
    /// row whose key cannot be read cannot be told from any other, so nothing
    /// is answered from that segment: it is dropped from the table's
    /// segments, as if its file could not be opened, until the file is
    /// restored. The rest of the table is read as before.
    Unplaceable,
}

impl UnopenableKind {
    /// The file is there and is not what was written, or cannot be opened:
    /// the table takes no new rows and no merge forgets anything.
    pub(crate) fn is_damage(self) -> bool {
        matches!(self, Self::Damaged | Self::Corrupt | Self::Unplaceable)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct UnopenableSegment {
    pub(crate) id: u64,
    pub(crate) kind: UnopenableKind,
    /// Why it could not be opened, in the reader's words.
    pub(crate) reason: String,
}

/// 🔴 0.18.8: how many segment stores in this process have a segment that is
/// not settled — one that cannot be opened, is damaged, or is listed with its
/// file gone. A write path asks before it touches anything
/// (`MoteDB::refuse_writes_to_table`); while this is 0 — every table of most
/// databases, for their whole life — that ask is one load, and the table's
/// store is not looked up. Kept by [`ColSegmentStore::say_what_is_listed`].
static UNSETTLED_STORES: AtomicUsize = AtomicUsize::new(0);

impl Drop for ColSegmentStore {
    fn drop(&mut self) {
        // One that still has an unsettled segment counts no longer. The usual
        // way out, `drop_all`, clears the notes first and the count with them.
        if self.is_unsettled() {
            UNSETTLED_STORES.fetch_sub(1, Ordering::Release);
        }
    }
}

impl ColSegmentStore {
    /// Create a new store for a table at `base_dir/columnar_ms/<table_name>/`.
    /// (`columnar_ms` to avoid clashing with the time-series `columnar/` dir.)
    /// `shared`: `Some((manifest, table_id))` — production global mode (one
    /// manifest file for the whole database, records tagged with the
    /// registry table id). `None` — local mode (unit tests): a per-table
    /// manifest inside the table directory, records use LOCAL_TABLE_ID.
    pub fn create(
        base_dir: &Path,
        table_name: &str,
        col_types: Vec<ColumnType>,
        shared: Option<(super::manifest::SharedManifest, u32)>,
    ) -> Result<Arc<Self>> {
        let dir = base_dir.join("columnar_ms").join(table_name);
        std::fs::create_dir_all(&dir)?;
        let (manifest, table_id) = match shared {
            Some((m, tid)) => (m, tid),
            None => (
                std::sync::Arc::new(parking_lot::Mutex::new(Manifest::open_or_create_local(
                    &dir,
                )?)),
                super::manifest::LOCAL_TABLE_ID,
            ),
        };
        // 🔑 F1b: let manifest compaction stat this table's segment files —
        // retired ids whose files are gone can be forgotten (bounded log).
        manifest.lock().register_table_dir(table_id, dir.clone());

        let buf_path = dir.join(".writebuf.tmp");
        let write_buf = ColumnarSSTableBuilder::new(&buf_path, col_types.clone());
        let store = Arc::new(Self {
            table_name: table_name.to_string(),
            dir,
            segments: arc_swap::ArcSwap::from_pointee(Vec::new()),
            write_buf: Mutex::new(write_buf),
            flush_merge_lock: parking_lot::Mutex::new(()),
            next_segment_id: AtomicU64::new(1),
            manifest,
            table_id,
            col_types: ArcSwap::from_pointee(col_types),
            groupby_cache: RwLock::new(std::collections::HashMap::new()),
            in_hash_cache: RwLock::new(std::collections::HashMap::new()),
            point_query_count: AtomicU64::new(0),
            buffered_count: AtomicU64::new(0),
            max_row_id_seen: AtomicU64::new(0),
            compact_storage: std::sync::atomic::AtomicBool::new(false),
            col_cache_budget_bytes: std::sync::atomic::AtomicUsize::new(
                DEFAULT_COL_CACHE_BUDGET_BYTES,
            ),
            vector_cache_budget_bytes: std::sync::atomic::AtomicUsize::new(
                DEFAULT_VECTOR_COL_CACHE_BUDGET_BYTES,
            ),
            overlap_possible: std::sync::atomic::AtomicBool::new(false),
            pending_gc: Mutex::new(Vec::new()),
            gc_filter: parking_lot::RwLock::new(None),
            unopenable_segments: Mutex::new(Vec::new()),
            damaged_segment_present: std::sync::atomic::AtomicBool::new(false),
            missing_segment_present: std::sync::atomic::AtomicBool::new(false),
            damage_seen_epoch: std::sync::atomic::AtomicU64::new(0),
            damage_noted_epoch: std::sync::atomic::AtomicU64::new(0),
            unplaceable: Mutex::new(None),
            last_damage: Mutex::new(None),
            row_counter: RwLock::new(None),
            uncounted_segments: Mutex::new(std::collections::HashSet::new()),
            refuse_writes: std::sync::atomic::AtomicBool::new(true),
        });
        // 🔥 Auto-recover segments from the manifest + directory scan.
        // No-op for brand-new tables (empty state, empty dir). Handles the
        // restart case: get_or_create_col_segment_store is called on a table
        // that has data on disk from a previous session.
        store.recover_from_disk();
        store
            .max_row_id_seen
            .store(store.max_row_id(), Ordering::Relaxed);
        Ok(store)
    }

    /// Lock-free segment snapshot (Arc clone) for read paths.
    fn segs(&self) -> Arc<Vec<Arc<Segment>>> {
        self.segments.load_full()
    }

    /// 🔴 0.18.8: the highest row id any append stored, under the table's 32
    /// bits. Takes the write buffer its caller holds: appends to one table
    /// are thereby ordered exactly as the rows they store are, so a read and
    /// a plain store keep the maximum — no read-modify-write per row.
    #[inline]
    fn note_row_id(&self, _held: &crate::storage::lsm::columnar::ColumnarSSTableBuilder, key: u64) {
        let row_id = key & 0xFFFF_FFFF;
        if self.max_row_id_seen.load(Ordering::Relaxed) < row_id {
            self.max_row_id_seen.store(row_id, Ordering::Relaxed);
        }
    }

    /// 🔴 0.18.8: no row of this table is stored under a higher row id than
    /// this — the segments at open and every append since. A key above it is
    /// free without asking; one at or below it is asked of the store
    /// (`has_live_key`). A segment removed since (FORGET, a merge dropping
    /// tombstones) can leave the answer too high — never too low.
    pub fn highest_row_id(&self) -> u64 {
        self.max_row_id_seen.load(Ordering::Relaxed)
    }

    /// 🔴 0.18.7: the segment files that could not be opened at recovery, in
    /// id order.
    pub(crate) fn unopenable_segments(&self) -> Vec<UnopenableSegment> {
        self.refresh_segment_damage();
        self.unopenable_segments.lock().clone()
    }

    /// Keep the notes `keep` allows, and say again whether a damaged or a
    /// missing one is left — what the write paths ask without the lock.
    fn retain_unopenable_segments(&self, keep: impl Fn(&UnopenableSegment) -> bool) {
        let mut listed = self.unopenable_segments.lock();
        listed.retain(|s| keep(s));
        Self::say_what_is_listed(&listed, self);
    }

    /// Say again whether a damaged or a missing segment is left — what the
    /// write paths ask without the lock — and keep the process-wide count
    /// ([`UNSETTLED_STORES`]) true. Both callers hold the list, so a store's
    /// "none" and "some" never race with themselves; the count moves first,
    /// so a write that sees a flag set finds the count set as well.
    fn say_what_is_listed(listed: &[UnopenableSegment], store: &ColSegmentStore) {
        let was = store.is_unsettled();
        let damaged = listed.iter().any(|s| s.kind.is_damage());
        let missing = listed.iter().any(|s| s.kind == UnopenableKind::Missing);
        match (was, damaged || missing) {
            (false, true) => UNSETTLED_STORES.fetch_add(1, Ordering::Release),
            (true, false) => UNSETTLED_STORES.fetch_sub(1, Ordering::Release),
            _ => 0,
        };
        store
            .damaged_segment_present
            .store(damaged, Ordering::Release);
        store
            .missing_segment_present
            .store(missing, Ordering::Release);
    }

    /// Whether any table of this process has a segment that is not settled.
    #[inline]
    pub(crate) fn any_unsettled_store() -> bool {
        UNSETTLED_STORES.load(Ordering::Acquire) != 0
    }

    /// Whether this store has one — what the two flags say.
    fn is_unsettled(&self) -> bool {
        self.damaged_segment_present.load(Ordering::Acquire)
            || self.missing_segment_present.load(Ordering::Acquire)
    }

    fn note_unopenable_segment(&self, id: u64, kind: UnopenableKind, reason: &str) {
        let mut listed = self.unopenable_segments.lock();
        if listed.iter().any(|s| s.id == id && s.kind == kind) {
            return;
        }
        listed.push(UnopenableSegment {
            id,
            kind,
            reason: reason.to_owned(),
        });
        Self::say_what_is_listed(&listed, self);
        let now = crate::storage::lsm::columnar::damage_epoch();
        if kind.is_damage() {
            self.damaged_segment_present.store(true, Ordering::Release);
            self.damage_noted_epoch.fetch_max(now, Ordering::AcqRel);
            let noted = UnopenableSegment {
                id,
                kind,
                reason: reason.to_owned(),
            };
            let mut slot = self.last_damage.lock();
            if slot.as_ref().is_none_or(|(at, _)| *at <= now) {
                *slot = Some((now, noted));
            }
        }
        if kind == UnopenableKind::Unplaceable {
            let mut slot = self.unplaceable.lock();
            let noted = UnopenableSegment {
                id,
                kind,
                reason: reason.to_owned(),
            };
            match slot.as_mut() {
                Some((at, _)) if *at >= now => {}
                _ => *slot = Some((now, noted)),
            }
        }
    }

    /// 🔴 0.18.8: a segment that is loaded can still turn out to be damaged —
    /// its header and footer were fine, and a read met bytes that are not
    /// what was written (see [`UnopenableKind::Corrupt`]). The segment
    /// remembers that itself; this moves it to the list the write paths and
    /// `doctor()` look at. Cheap enough for every write: one atomic load per
    /// loaded segment. A segment whose row map's keys are damaged is taken
    /// out of the table's segments (see [`UnopenableKind::Unplaceable`]).
    fn refresh_segment_damage(&self) {
        let mut dropped = Vec::new();
        for seg in self.segs().iter() {
            if let Some(reason) = seg.sst.damage_reason() {
                let kind = if seg.sst.keys_damaged() {
                    UnopenableKind::Unplaceable
                } else {
                    UnopenableKind::Corrupt
                };
                self.note_unopenable_segment(seg.id, kind, reason);
                if kind == UnopenableKind::Unplaceable {
                    dropped.push(seg.id);
                }
            }
        }
        for id in dropped {
            self.drop_segment(id);
        }
    }

    /// Take segment `id` out of the table's segments. Readers that already
    /// hold a snapshot finish on it; every later one does not see it.
    fn drop_segment(&self, id: u64) {
        // `rcu` retries with the newer list if a flush or a merge replaced it
        // in between; it returns the list that was in force.
        let before = self.segments.rcu(|current| {
            current
                .iter()
                .filter(|seg| seg.id != id)
                .cloned()
                .collect::<Vec<_>>()
        });
        let Some(dropped) = before.iter().find(|seg| seg.id == id) else {
            return;
        };
        // 🔴 0.18.8: a segment the count left out was never in the counter.
        // It was taken off regardless: a database that opened with a segment
        // whose keys could not be read seeded the counter without its rows,
        // and dropping the segment then reduced the count of the rows that
        // remain to 0 (`COUNT(*)` said 0 beside a `SELECT` that returned them).
        if self.uncounted_segments.lock().remove(&id) {
            return;
        }
        let live = (0..dropped.sst.num_rows)
            .filter(|&i| !dropped.sst.row_map.is_deleted(i))
            .count();
        if let Some(counter) = self.row_counter.read().clone() {
            let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                Some(count.saturating_sub(live as u64))
            });
        }
    }

    /// Let the store keep the database's row counter of its table honest
    /// when it takes a damaged segment out (see `drop_segment`).
    pub(crate) fn attach_row_counter(&self, counter: Arc<std::sync::atomic::AtomicU64>) {
        *self.row_counter.write() = Some(counter);
    }

    /// The damaged segment noted last, if that happened after damage count
    /// `since`: its id and why.
    pub(crate) fn damage_since(&self, since: u64) -> Option<(u64, String)> {
        let slot = self.last_damage.lock();
        slot.as_ref()
            .filter(|(at, _)| *at > since)
            .map(|(_, s)| (s.id, s.reason.clone()))
    }

    /// The segment whose keys a read found damaged, if that happened after
    /// damage count `since`: its id and why.
    pub(crate) fn unplaceable_since(&self, since: u64) -> Option<(u64, String)> {
        let slot = self.unplaceable.lock();
        slot.as_ref()
            .filter(|(at, _)| *at > since)
            .map(|(_, s)| (s.id, s.reason.clone()))
    }

    /// The first segment of the table whose file is damaged — one that could
    /// not be opened, or one a read found to be not what was written.
    pub(crate) fn first_damaged_segment(&self) -> Option<UnopenableSegment> {
        self.refresh_segment_damage();
        if !self.damaged_segment_present.load(Ordering::Acquire) {
            return None;
        }
        self.unopenable_segments
            .lock()
            .iter()
            .find(|s| s.kind.is_damage())
            .cloned()
    }

    /// 🔴 0.18.8: the first segment of the table that is not settled — a
    /// damaged one, or one the manifest lists whose file is gone. Nothing may
    /// be written beside either, and no merge may forget anything over
    /// either: both hold rows nobody has read.
    pub(crate) fn first_unsettled_segment(&self) -> Option<UnopenableSegment> {
        self.refresh_segment_damage();
        if !self.damaged_segment_present.load(Ordering::Acquire)
            && !self.missing_segment_present.load(Ordering::Acquire)
        {
            return None;
        }
        self.unopenable_segments
            .lock()
            .iter()
            .find(|s| s.kind.is_damage() || s.kind == UnopenableKind::Missing)
            .cloned()
    }

    /// 🔴 0.18.8: how a missing segment is settled, for the errors that stop
    /// because of one — both ways out, in the reader's words.
    fn missing_segment_way_out(&self) -> String {
        format!(
            "until its file is put back and the database reopened, or the segment is given up \
             with ALTER TABLE {} FORGET MISSING SEGMENTS",
            self.table_name
        )
    }

    /// Why a merge that forgets rows cannot run: it has not read the damaged
    /// segment's versions, so whatever it drops — a tombstone, an old value —
    /// or writes is decided without them, and looks complete.
    fn merge_refusal(&self) -> Option<crate::StorageError> {
        let s = self.first_unsettled_segment()?;
        let why = match s.kind {
            UnopenableKind::Corrupt => format!(
                "segment {:010}.sst is damaged ({}); a merge would copy values that are \
                 not there to be read",
                s.id, s.reason
            ),
            UnopenableKind::Unplaceable => format!(
                "segment {:010}.sst is damaged ({}); rows whose keys cannot be read \
                 cannot be merged",
                s.id, s.reason
            ),
            UnopenableKind::Missing => format!(
                "segment {:010}.sst is in the manifest but its file is missing ({}); a merge \
                 reads every older version before it forgets any — the table merges again once \
                 the file is put back and the database reopened, or the segment is given up \
                 with ALTER TABLE {} FORGET MISSING SEGMENTS",
                s.id, s.reason, self.table_name
            ),
            _ => format!(
                "segment {:010}.sst cannot be opened ({}); a merge reads every \
                 older version before it forgets any",
                s.id, s.reason
            ),
        };
        Some(self.merge_stopped_error(&why))
    }

    /// 🔴 0.18.7: the error that stops `what` while the table has a segment
    /// file that cannot be opened: done now, it would leave out that
    /// segment's rows and look complete. On 0.18.6 an INSERT of a key that
    /// lives in the damaged file was accepted, and once the file was put back
    /// the new row had taken the old one's place.
    ///
    /// 🔴 0.18.8: the same for a segment a read found damaged. Its rows are
    /// loaded and read as far as they can be, but a write on top of them — an
    /// UPDATE whose old row holds a value that reads as NULL because it
    /// cannot be read — would put that NULL in place of real data.
    ///
    /// 🔴 0.18.8: and for a segment whose file is gone. Its rows are not read
    /// at all, and a primary key that lives in it is free — until the file
    /// comes back.
    pub(crate) fn refuse_over_damaged_segment(&self, what: &str) -> Result<()> {
        let Some(s) = self.first_unsettled_segment() else {
            return Ok(());
        };
        Err(crate::StorageError::Corruption(match s.kind {
            UnopenableKind::Unplaceable => format!(
                "table '{}': segment {:010}.sst is damaged ({}) — its rows cannot be placed \
                 and are not read; {} would write beside them; the table takes no new rows {}",
                self.table_name,
                s.id,
                s.reason,
                what,
                self.damaged_segment_way_out()
            ),
            UnopenableKind::Corrupt => format!(
                "table '{}': segment {:010}.sst is damaged ({}) — {} would write over data \
                 that cannot be read; the table takes no new rows {}",
                self.table_name,
                s.id,
                s.reason,
                what,
                self.damaged_segment_way_out()
            ),
            UnopenableKind::Missing => format!(
                "table '{}': segment {:010}.sst is in the manifest but its file is missing \
                 ({}); its rows are not read, and {} would write beside them; the table takes \
                 no new rows {}",
                self.table_name,
                s.id,
                s.reason,
                what,
                self.missing_segment_way_out()
            ),
            _ => format!(
                "table '{}': segment {:010}.sst cannot be opened ({}) — its rows are not \
                 loaded, and {} would leave them out {}",
                self.table_name,
                s.id,
                s.reason,
                what,
                self.damaged_segment_way_out()
            ),
        }))
    }

    /// How a segment whose file is there and does not open is settled, for the
    /// errors that stop because of one. Giving its rows up takes two steps
    /// since 0.18.8: the file removed, then — once it counts as missing — the
    /// segment given up.
    fn damaged_segment_way_out(&self) -> String {
        format!(
            "until the file is restored, or removed and given up with ALTER TABLE {} FORGET \
             MISSING SEGMENTS",
            self.table_name
        )
    }

    /// 🔴 0.18.7: WAL replay at open applies records that were committed
    /// before the damage was found; it must not be refused. Call it again
    /// with `true` when that pass is over.
    pub(crate) fn refuse_writes_for_damaged_segments(&self, on: bool) {
        self.refuse_writes.store(on, Ordering::Release);
    }

    /// 🔴 0.18.8: `pub(crate)` so that a write path can ask before it writes
    /// anything — the WAL record first, until now. One that is refused after
    /// its WAL record is in comes back at the next open as if it had been
    /// committed (see `MoteDB::refuse_writes_to_table`).
    pub(crate) fn check_writable(&self) -> Result<()> {
        // One relaxed load on the common path: no damaged or missing segment
        // is known.
        if !self.damaged_segment_present.load(Ordering::Acquire)
            && !self.missing_segment_present.load(Ordering::Acquire)
        {
            // A segment damaged under a read is only known to the segment
            // until someone asks — and this write may be the very UPDATE that
            // just read a value as NULL because it cannot be read.
            if self
                .segs()
                .iter()
                .all(|seg| seg.sst.damage_reason().is_none())
            {
                return Ok(());
            }
        }
        if !self.refuse_writes.load(Ordering::Acquire) {
            return Ok(());
        }
        self.refuse_over_damaged_segment("a write")
    }

    /// Global-mode row keys are composite `(table_id << 32) | row_id`, so a
    /// key whose high half is not this table's id cannot be a row of this
    /// table — it is corruption (the 0.16.0 B-16 crash-at-close wrote
    /// segment files whose row_map entries were never appended: key=0, ts=0).
    /// Key-based newest-wins dedup cannot collapse such a row against the
    /// real one, so it must be dropped at the source. Local-mode stores
    /// (`LOCAL_TABLE_ID`, unit tests) use raw keys with no table half.
    #[inline]
    fn row_key_belongs_to_table(&self, key: u64) -> bool {
        self.table_id == super::manifest::LOCAL_TABLE_ID || (key >> 32) as u32 == self.table_id
    }

    /// Does this segment hold rows whose key is not this table's? Keys are
    /// sorted ascending, so the two end keys decide: both inside the table's
    /// key range ⇒ every key is; both on the same side outside it ⇒ none is.
    /// Reads at most two keys (fence entry + last-key hint), no full key load.
    fn segment_key_status(&self, seg: &Segment) -> SegmentKeyStatus {
        if self.table_id == super::manifest::LOCAL_TABLE_ID || seg.sst.num_rows == 0 {
            return SegmentKeyStatus::Clean;
        }
        let first = seg.sst.row_map.key(0);
        let last = seg.sst.last_key_hint().unwrap_or(first);
        let lo = (self.table_id as u64) << 32;
        let hi = lo | 0xFFFF_FFFF;
        if first >= lo && last <= hi {
            SegmentKeyStatus::Clean
        } else if last < lo || first > hi {
            SegmentKeyStatus::AllForeign
        } else {
            SegmentKeyStatus::Mixed
        }
    }

    /// 🚀 设置 compact_storage 模式（zstd 压缩 Fixed/Text 列）。
    pub fn set_compact_storage(&self, enabled: bool) {
        self.compact_storage
            .store(enabled, std::sync::atomic::Ordering::Relaxed);
        let mut buf = self.write_buf.lock();
        buf.compact_storage = enabled;
    }

    /// Append rows to the in-memory buffer. O(rows). Each tuple: (key, timestamp, values).
    /// 🔥 Stability: auto-compacts when segments exceed threshold, preventing
    /// unbounded segment accumulation from repeated writes.
    pub fn append_rows(&self, rows: &[(u64, u64, Vec<Value>)]) -> Result<()> {
        if !rows.is_empty() {
            self.check_writable()?;
        }
        // Invalidate caches on write.
        if !rows.is_empty() {
            self.groupby_cache.write().clear();
            self.in_hash_cache.write().clear();
        }
        let mut buf = self.write_buf.lock();
        for (key, ts, row) in rows {
            buf.add_values(*key, *ts, false, row)?;
            self.note_row_id(&buf, *key);
        }
        // 🔑 Inside the write_buf critical section: a store outside the lock
        // could land AFTER a concurrent flush's drain+publish counter update
        // and resurrect a stale count (round-9 protocol).
        self.buffered_count
            .store(buf.num_rows as u64, Ordering::Relaxed);
        drop(buf);
        // Auto-compaction disabled during append_rows — it can deadlock
        // when merge_segments reads column data while holding write locks.
        // Compaction runs on demand via ensure_query_visibility or compact_once.
        Ok(())
    }

    /// Append a single row by reference — avoids the Vec<Value> clone that
    /// append_rows requires (it takes &[(.., Vec<Value>)]). This is the hot
    /// path for single-row INSERT (saves one heap allocation per INSERT).
    pub fn append_row_ref(&self, key: u64, ts: u64, row: &[Value]) -> Result<()> {
        self.check_writable()?;
        self.groupby_cache.write().clear();
        self.in_hash_cache.write().clear();
        let mut buf = self.write_buf.lock();
        buf.add_values(key, ts, false, row)?;
        self.note_row_id(&buf, key);
        self.buffered_count
            .store(buf.num_rows as u64, Ordering::Relaxed);
        drop(buf);
        Ok(())
    }

    /// Mark that a write may target a key already present in an older
    /// segment (UPDATE new-version, DELETE tombstone, PK re-insert). Called
    /// by the crud layer's UPDATE/DELETE paths; makes cross-segment dedup
    /// precise instead of paying it on every multi-segment scan.
    ///
    /// ⚠️ Prefer the `_marked` append variants: this flag-set and a separate
    /// append are two critical sections, and a concurrent full merge can
    /// observe an empty buffer + clear the flag BETWEEN them — the
    /// overlapping row then flushes with `overlap_possible == false` and
    /// multi-segment scans double-count the key (round-10).
    pub fn note_overlapping_write(&self) {
        self.overlap_possible
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// 🔒 Round-10: atomic [mark-overlap + append-rows]. The flag-set and the
    /// buffer append share ONE write_buf critical section, so a concurrent
    /// full merge either sees the row in the buffer (skips its flag clear) or
    /// runs entirely before (flag survives the clear). See merge's
    /// overlap_possible reset for the other half of the protocol.
    pub fn append_rows_marked(&self, rows: &[(u64, u64, Vec<Value>)]) -> Result<()> {
        if !rows.is_empty() {
            self.check_writable()?;
        }
        if !rows.is_empty() {
            self.groupby_cache.write().clear();
            self.in_hash_cache.write().clear();
        }
        let mut buf = self.write_buf.lock();
        self.overlap_possible
            .store(true, std::sync::atomic::Ordering::Release);
        for (key, ts, row) in rows {
            buf.add_values(*key, *ts, false, row)?;
            self.note_row_id(&buf, *key);
        }
        self.buffered_count
            .store(buf.num_rows as u64, Ordering::Relaxed);
        Ok(())
    }

    /// 🔒 Round-10: single-row `append_rows_marked` (no Vec<Value> clone).
    pub fn append_row_ref_marked(&self, key: u64, ts: u64, row: &[Value]) -> Result<()> {
        self.check_writable()?;
        self.groupby_cache.write().clear();
        self.in_hash_cache.write().clear();
        let mut buf = self.write_buf.lock();
        self.overlap_possible
            .store(true, std::sync::atomic::Ordering::Release);
        buf.add_values(key, ts, false, row)?;
        self.note_row_id(&buf, key);
        self.buffered_count
            .store(buf.num_rows as u64, Ordering::Relaxed);
        Ok(())
    }

    /// 🔒 Round-10 txn-atomic apply: append a WHOLE transaction's mutations
    /// for this table (rows + tombstones) in ONE write_buf critical section.
    ///
    /// The old per-row appends let a concurrent reader's flush drain BETWEEN
    /// a multi-row transaction's rows — the segments briefly held HALF the
    /// transaction (e.g. a transfer's `+1` flushed while its `-1` was still
    /// buffered), and every segments-only reader (vectorized M1 aggregate,
    /// text scans) could observe the torn state (`SUM(bal)` read 3001
    /// mid-transfer). Ops order within the batch is preserved (per-key
    /// newest-wins by last position, so inserts→updates→deletes keeps a
    /// same-key tombstone on top). `mark_overlap` should be true whenever
    /// the batch contains an UPDATE version or tombstone of an
    /// already-segmented key.
    pub fn append_txn_ops(
        &self,
        ops: &[(u64, u64, bool, Vec<Value>)],
        mark_overlap: bool,
    ) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        self.check_writable()?;
        self.groupby_cache.write().clear();
        self.in_hash_cache.write().clear();
        let mut buf = self.write_buf.lock();
        if mark_overlap {
            self.overlap_possible
                .store(true, std::sync::atomic::Ordering::Release);
        }
        for (key, ts, deleted, row) in ops {
            buf.add_values(*key, *ts, *deleted, row)?;
            if !*deleted {
                self.note_row_id(&buf, *key);
            }
        }
        self.buffered_count
            .store(buf.num_rows as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Append a tombstone (deletion marker) for a key. The tombstone suppresses
    /// the row in multi-segment scans (newest-version-wins with deleted=true).
    /// 🔥 Stability: auto-compacts when segments exceed threshold.
    pub fn append_tombstone(&self, key: u64, ts: u64) -> Result<()> {
        self.check_writable()?;
        let col_types = self.col_types.load();
        let mut buf = self.write_buf.lock();
        // A tombstone always targets an existing (possibly segmented) key.
        // 🔑 Set INSIDE the write_buf critical section (round-10): a separate
        // unlocked flag-set let a concurrent full merge observe an empty
        // buffer and clear the flag between the set and this append.
        self.overlap_possible
            .store(true, std::sync::atomic::Ordering::Release);
        // Write placeholder values for each column (keeps column_buffers in sync
        // with num_rows). The actual values are never read for deleted rows.
        let placeholder: Vec<Value> = col_types.iter().map(|_| Value::Null).collect();
        buf.add_values(key, ts, true, &placeholder)?;
        self.buffered_count
            .store(buf.num_rows as u64, Ordering::Relaxed);
        drop(buf);
        Ok(())
    }

    /// Extend `col_types` to support `ALTER TABLE ADD COLUMN`.
    ///
    /// Without this call, a post-ALTER INSERT silently drops the new column's
    /// value: the in-memory `write_buf` (a `ColumnarSSTableBuilder`) was
    /// created with N-1 column_buffers, and `add_values` `break`s on any
    /// column index ≥ column_buffers.len().
    ///
    /// Steps (all under `flush_merge_lock` so no concurrent flush/merge races):
    /// 1. `flush_buffer()` — drains the N-1 column buffer to a delta segment,
    ///    so no in-flight row is lost.
    /// 2. `col_types.store(Arc::new([...old, new_col]))` — atomic, lock-free
    ///    swap. Future reads see N columns immediately.
    /// 3. Replace `write_buf` with a fresh builder constructed from the new
    ///    N-column types. Subsequent `append_row_ref` calls write all N columns.
    ///
    /// Pre-existing on-disk segments keep their N-1 column layout; the read
    /// path returns `Value::Null` for the new column on those rows (correct
    /// "new column on pre-existing rows = NULL" semantics). After a database
    /// reopen, `create()` reconstructs the store from the live schema's N
    /// types, so the bug does NOT persist across reopen — this fix closes the
    /// live-session window between ALTER and reopen.
    pub fn add_column_type(&self, new_col: ColumnType) -> Result<()> {
        self.add_column_type_with_default(new_col, None)
    }

    /// Like `add_column_type`, but backfills pre-existing rows with `default_value`
    /// instead of NULL. Used by `ALTER TABLE ADD COLUMN ... DEFAULT x`.
    ///
    /// 🔴 0.18.8: refused while the table has a segment that is not settled,
    /// before anything is touched — the same question every other write is
    /// asked. Until now only the rewrite below said no: with no segment loaded
    /// (the one file on disk cannot be opened, or is gone) there was nothing to
    /// rewrite and the column went in; its DEFAULT was never backfilled into
    /// the rows of the file that came back — `NULL`, in a `NOT NULL` column.
    pub fn add_column_type_with_default(
        &self,
        new_col: ColumnType,
        default_value: Option<&crate::types::Value>,
    ) -> Result<()> {
        let _guard = self.flush_merge_lock.lock();
        self.refuse_over_damaged_segment("ALTER TABLE … ADD COLUMN")?;
        // 1. Drain the N-1 column buffer to a segment first.
        //    Use flush_buffer_locked — calling flush_buffer here would
        //    deadlock (parking_lot::Mutex is not reentrant; we already hold
        //    flush_merge_lock above).
        let _ = self.flush_buffer_locked();
        // 2. Atomically extend col_types.
        //    `load()` returns a Guard deref-ing to Arc<Vec<ColumnType>>;
        //    double-deref + clone to materialize the owned Vec.
        let old_types: Arc<Vec<ColumnType>> = self.col_types.load_full();
        let mut new_types = old_types.as_ref().clone();
        // Defensive: ALTER enforces no-duplicate at the registry level, but
        // guard against a double-call anyway (idempotent).
        new_types.push(new_col);
        self.col_types.store(Arc::new(new_types));
        // 3. Rebuild write_buf with the widened column layout.
        let buf_path = self.dir.join(".writebuf.tmp");
        let new_buf = ColumnarSSTableBuilder::new(&buf_path, (**self.col_types.load()).clone());
        *self.write_buf.lock() = new_buf;
        // 4. Rewrite all pre-existing segments to the new N-column layout.
        //    This is critical: many read paths assume col_types.len() equals
        //    every segment's column_tags.len(). Pre-ALTER segments have N-1
        //    column_tags, so a GROUP BY / scan over the new column would OOB
        //    column_index or misinterpret an unrelated column's bytes ("Text
        //    segment too short"). merge_segments reads each old segment row-by-
        //    row (NULL-padding the new column since ci >= column_tags.len())
        //    and writes a fresh N-column segment. We unconditionally compact
        //    even a single segment (force_compact_all skips single-segment
        //    tables, which would leave the layout mismatch in place).
        let old_segs: Vec<Arc<Segment>> = self.segs().iter().cloned().collect();
        if !old_segs.is_empty() {
            // merge_segments_locked — we already hold flush_merge_lock above
            // (calling merge_segments would deadlock: parking_lot::Mutex is
            // not reentrant). Pass the new column's default_value so the merge
            // backfills pre-existing rows with it instead of NULL.
            if let Err(e) = self.merge_segments_locked_with_default(old_segs, default_value, false)
            {
                // 🔴 0.18.7: 合并被中止（有值读不出来）时盘上什么都没变 —— 这里的宽度也
                // 放回去, 让 ALTER 作为一条语句失败（登记项在这一步成功之后才改）。此前
                // 这里只有磁盘错误会走到, 登记项已经加了列、段还是旧的宽度。
                if self.merge_was_stopped(&e) {
                    let old_buf =
                        ColumnarSSTableBuilder::new(&buf_path, old_types.as_ref().clone());
                    *self.write_buf.lock() = old_buf;
                    self.col_types.store(old_types);
                }
                return Err(e);
            }
        }
        // 5. Invalidate schema-dependent caches.
        self.groupby_cache.write().clear();
        self.in_hash_cache.write().clear();
        Ok(())
    }

    /// Serialize a consistent (segments + write buffer) read against
    /// `flush_buffer`/merges. A read path that snapshots segments and then
    /// reads buffered rows MUST hold this guard for both steps: the
    /// auto-flush thread moves buffered rows into a NEW segment, and a race
    /// with that migration leaves the row in neither view (observed as a
    /// flaky `ORDER BY emb <-> ? LIMIT k` returning 0 rows under load).
    pub fn flush_lock(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.flush_merge_lock.lock()
    }

    /// Flush the buffer to a new delta segment on disk. Does NOT read old segments.
    /// O(this batch). Writes the file (no fsync — durability via WAL/manifest).
    pub fn flush_buffer(&self) -> Result<()> {
        // Serialize with merge_segments: if a merge is in progress, wait.
        // Without this, flush can create a segment that the merge then
        // clobbers (the large_batch_durability race).
        let _guard = self.flush_merge_lock.lock();
        self.flush_buffer_locked()
    }

    /// Flush the buffer assuming the caller already holds `flush_merge_lock`.
    /// Used by `add_column_type` (which needs to flush + swap atomically under
    /// the same lock — calling `flush_buffer` from there would deadlock since
    /// parking_lot::Mutex is NOT reentrant).
    fn flush_buffer_locked(&self) -> Result<()> {
        // 🔒 Round-9 flush protocol (fixes the lost-update transfer drift):
        // the OLD sequence (swap the live buffer out → write the segment file
        // → publish) left the flushed rows visible in NEITHER view during the
        // file I/O. A concurrent point read then returned the stale segment
        // version — and a reader's row_cache refill PUBLISHED that stale value
        // over the committer's fresh one, so a later UPDATE computed on a base
        // one commit behind while its statement watermark had already passed
        // the conflicting commit stamp (first-committer-wins could not catch
        // it). Protocol now:
        //   1. under write_buf: SNAPSHOT the buffer (rows stay live in buf),
        //   2. write the segment file from the snapshot with NO locks held,
        //   3. under write_buf: drain the flushed prefix + publish the segment
        //      atomically. Readers hold write_buf across [buf check + segment
        //      list snapshot], so a row is always in exactly one view.
        let (mut snapshot, n) = {
            let guard = self.write_buf.lock();
            let n = guard.num_rows;
            if n == 0 {
                return Ok(());
            }
            (guard.snapshot(), n)
        };
        let id = self.next_segment_id.fetch_add(1, Ordering::Relaxed);
        let path = self.dir.join(format!("{:010}.sst", id));
        // finish() writes to builder.path; set it to the numbered path first.
        snapshot.path = path.clone();
        snapshot.finish()?;
        let seg = Arc::new(Segment::open(&path, id)?);
        // Record in manifest (fsync'd) BEFORE exposing in memory.
        self.manifest.lock().add_segment(self.table_id, id)?;
        {
            let mut guard = self.write_buf.lock();
            guard.drain_prefix(n);
            let mut list = self.segs().as_ref().clone();
            list.push(seg);
            self.segments.store(Arc::new(list));
            // 🔑 Inside the same critical section as the drain: the counter
            // must never observe a state the buffer didn't have (the old
            // unconditional store(0) clobbered concurrent-append increments).
            self.buffered_count
                .store(guard.num_rows as u64, Ordering::Relaxed);
        }
        // Invalidate all query caches (data changed).
        self.groupby_cache.write().clear();
        self.in_hash_cache.write().clear();
        Ok(())
    }

    /// 🔑 WAL 消除路径的耐久 flush: flush_buffer_locked 的段文件写入本身
    /// 已是 temp+fsync+rename 原子发布; 这里补 manifest fsync — 返回成功后
    /// kill -9 (页缓存) 与掉电 (段文件已 fsync, manifest 尾丢失则孤儿领养)
    /// 都能恢复, 无需 WAL 重放。fast path 的 GroupCommit/Synchronous 耐久
    /// 契约经此满足, 数据只写一遍 (段), 不再走 WAL bincode 序列化+写盘。
    pub fn flush_buffer_durable(&self) -> Result<()> {
        let _guard = self.flush_merge_lock.lock();
        self.flush_buffer_locked()?;
        self.manifest.lock().sync()
    }

    /// Flush the write buffer ONLY if it contains pending rows/tombstones.
    /// Called at the start of query paths to ensure buffered writes are
    /// visible to segment-based scans. Cheap no-op when buffer is empty.
    /// This avoids per-DELETE flushes that created O(N) segments.
    ///
    /// NOTE: auto-compaction is triggered in append_rows/append_tombstone
    /// (write path), NOT here. Compacting during a read would invalidate
    /// Drop all data: clear in-memory segments + write buffer, delete on-disk
    /// segment files, and delete the manifest file so a reopen starts fresh.
    /// Called by DROP TABLE so a recreated same-named table starts empty (no
    /// stale rows). Best-effort on file deletion.
    pub fn drop_all(&self) -> Result<()> {
        // Snapshot segment ids (for file deletion), then clear in-memory state.
        let segs = self.segments_snapshot();
        let seg_ids: Vec<u64> = segs.iter().map(|s| s.id).collect();
        self.segments.store(Arc::new(Vec::new()));
        // Clear the write buffer by finishing (no-op if empty) then draining.
        // The builder has no public clear(); we just leave it — the store is
        // being removed from the registry anyway, so a new store is created on
        // recreate. Delete on-disk files so the old data can't be recovered.
        for id in &seg_ids {
            let path = self.dir.join(format!("{:010}.sst", id));
            let _ = std::fs::remove_file(&path);
        }
        // 🔴 0.18.7: a segment file that could not be opened is not in the
        // list above. It goes with the table too.
        self.retain_unopenable_segments(|_| false);
        if let Ok(entries) = std::fs::read_dir(&self.dir) {
            for entry in entries.flatten() {
                if entry.path().extension().is_some_and(|e| e == "sst") {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
        // Delete the manifest file so a reopen finds no manifest → creates a
        // fresh one with no segments.
        if self.table_id == super::manifest::LOCAL_TABLE_ID {
            // Local (test) mode: the manifest file belongs to this table alone.
            let manifest_path = self.dir.join("MANIFEST");
            let _ = std::fs::remove_file(&manifest_path);
        } else {
            // Global mode: record the drop so a leftover file from a failed
            // delete is never adopted as an orphan at reopen. Append-only
            // (no fsync — the registry DROP already committed; a lost record
            // at worst leaves a deletable directory, never resurrected data
            // because the table is gone from the catalog).
            let _ = self.manifest.lock().record_drop_table(self.table_id);
        }
        Ok(())
    }

    /// SegData slices held by in-flight SelectColumnar queries (use-after-free).
    pub fn ensure_query_visibility(&self) -> Result<()> {
        // 🚀 Use the atomic buffered_count (avoids Mutex lock when empty).
        if self.buffered_count.load(Ordering::Relaxed) > 0 {
            self.flush_buffer()?;
        }
        Ok(())
    }

    /// 🚀 Flush buffer + auto-compact when segments exceed threshold.
    /// Called at query entry points to bound memory: N segments × ~18MB
    /// → 1 segment × ~18MB. This is what makes RSS stabilize after bulk insert.
    pub fn prepare_for_query(&self) -> Result<()> {
        if self.buffered_count.load(Ordering::Relaxed) > 0 {
            self.flush_buffer()?;
        }
        let segs = self.segs();
        if segs.len() >= COMPACTION_SEGMENT_THRESHOLD {
            drop(segs);
            // Tiered: merge just the small newest deltas when a large base
            // exists (bounds the per-query stall); the full merge only runs
            // once the tail itself has grown to a significant fraction of
            // the base — then its cost is amortized over that growth.
            // A merge that was stopped (a value could not be read) must not
            // fail the query: reads still work. The segments stay as they are.
            let tiered = match self.compact_small_tail() {
                Ok(tiered) => tiered,
                Err(e) => {
                    warn_log!("[Compaction] table '{}': {}", self.table_name, e);
                    false
                }
            };
            // 🔴 0.18.7: a merge refused because of a damaged segment file
            // would be refused by every query; the warning at recovery and
            // `doctor()` say it once.
            if !tiered && self.first_unsettled_segment().is_none() {
                if let Err(e) = self.force_compact_all() {
                    warn_log!("[Compaction] table '{}': {}", self.table_name, e);
                }
            }
            crate::purge_memory_to_os();
        } else if segs.len() == 1 {
            // 🚀 Single segment (post-compaction): eagerly load file_data
            // so point queries use pure pointer reads instead of seek+read.
            // 🚨 MEMORY: the eager-load cap must stay at the same 8MiB
            // threshold ColumnarSSTable::open uses. Loading "within the
            // col-cache budget" (256MB) pulled the ENTIRE merged segment into
            // heap on the first query after a bulk-load checkpoint — a
            // 100K×384 table kept ~165MB resident forever from ONE
            // COUNT(*) (query-phase RSS was dominated by exactly this).
            // Oversized segments stay lazy (fence + seek+read): bounded RSS,
            // point lookups cost two extra syscalls.
            let seg = &segs[0];
            let _ = seg.sst.ensure_file_data_loaded_within(8 * 1024 * 1024);
        }
        Ok(())
    }

    /// Buffered (unflushed) rows of one column for brute-force paths:
    /// returns (composite_key, value) for every live buffered row. Used by
    /// brute_force_vector_knn so write_buf rows are visible to KNN before
    /// the first flush (the scan was "omitted for brevity" and unflushed
    /// rows were silently missing from vector ORDER BY results).
    pub fn buffered_column_values(&self, col_idx: usize) -> Vec<(u64, Value)> {
        let buf = self.write_buf.lock();
        let col_types = self.col_types.load();
        let ct = match col_types.get(col_idx) {
            Some(ct) => ct,
            None => return Vec::new(),
        };
        // 🔑 Last occurrence wins (the same rule `get` applies with rposition):
        // the buffer can hold several entries for one key — UPDATE appends a
        // newer version while the INSERT's original still sits unflushed, and
        // DELETE appends a tombstone. Per-row emission returned BOTH the stale
        // first version (top-k dedup then kept the OLD vector after an
        // UPDATE) and pre-delete versions (deleted row ghosted to the top of
        // `ORDER BY emb <-> ?`).
        let n = buf.num_rows;
        let mut last_live: HashMap<u64, Option<usize>> = HashMap::with_capacity(n);
        for i in (0..n).rev() {
            let key = buf.keys.get(i).copied().unwrap_or(0);
            if let std::collections::hash_map::Entry::Vacant(e) = last_live.entry(key) {
                let deleted = buf.deleted.get(i).copied().unwrap_or(false);
                e.insert(if deleted { None } else { Some(i) });
            }
        }
        let mut out = Vec::with_capacity(last_live.len());
        for i in 0..n {
            let key = buf.keys.get(i).copied().unwrap_or(0);
            if last_live.get(&key) == Some(&Some(i)) {
                out.push((key, decode_buffered_value(&buf, col_idx, i, ct)));
            }
        }
        out
    }

    /// Keys whose FINAL buffer state is a tombstone (same last-occurrence
    /// rule as `get`/`buffered_column_values`). Callers that iterate
    /// segments newest→oldest must treat these keys as seen/deleted, or the
    /// older segments' live versions resurrect the deleted rows.
    pub fn buffered_tombstone_keys(&self) -> Vec<u64> {
        let buf = self.write_buf.lock();
        let n = buf.num_rows;
        let mut last: HashMap<u64, bool> = HashMap::with_capacity(n);
        for i in (0..n).rev() {
            let key = buf.keys.get(i).copied().unwrap_or(0);
            if let std::collections::hash_map::Entry::Vacant(e) = last.entry(key) {
                e.insert(buf.deleted.get(i).copied().unwrap_or(false));
            }
        }
        last.into_iter()
            .filter(|(_, d)| *d)
            .map(|(k, _)| k)
            .collect()
    }

    /// Point lookup: newest segment first, return first hit.
    /// Uses per-segment column decode cache — first access decompresses each
    /// column once, subsequent lookups (incl. other keys) reuse the cache.
    ///
    /// 🔑 Tombstone-aware: if a segment contains the key but it's deleted
    /// (tombstone), we STOP searching — the deletion suppresses older live
    /// versions in older segments. Previously `get_row_cached` returned None
    /// for a tombstoned key, indistinguishable from "key not in segment", so
    /// `get` fell through to an older segment holding the live row and
    /// returned stale data after a DELETE.
    pub fn get(&self, key: u64) -> Option<Vec<Value>> {
        // Snapshot col_types once — used by both buffer-decode and segment-decode.
        let col_types = self.col_types.load();
        // 🔒 Round-9: hold write_buf across [buffer check + segment list
        // snapshot]. flush_buffer_locked drains the flushed prefix and
        // publishes the segment inside ONE write_buf critical section, so a
        // reader that misses the buffer is guaranteed a segment list that
        // already includes the flushed rows — the old code sampled the buffer
        // and the segment list on opposite sides of a flush, reading a
        // version one flush behind (lost-update transfer drift root cause).
        // 🚀 Fast path (buffered_count == 0): the counter is maintained inside
        // the write_buf critical sections (append/drain), so 0 implies no
        // flush is mid-publish with our data — the segment list can be
        // snapshotted lock-free.
        let segs = if self.buffered_count.load(Ordering::Relaxed) > 0 {
            let buf = self.write_buf.lock();
            if let Some(idx) = buf.position_of(key) {
                // Found in buffer — newest version (rposition = last occurrence).
                // If deleted, return None.
                if buf.deleted[idx] {
                    return None;
                }
                // Live buffered row: decode from the columnar buffer.
                let mut row = Vec::with_capacity(col_types.len());
                for ci in 0..col_types.len() {
                    if ci < buf.column_buffers.len() {
                        row.push(decode_buffered_value(&buf, ci, idx, &col_types[ci]));
                    } else {
                        row.push(Value::Null);
                    }
                }
                return Some(row);
            }
            self.segs()
        } else {
            self.segs()
        };
        for seg in segs.iter().rev() {
            // Check if this segment contains the key using the sparse fence
            // index (O(1) memory, ~16KB disk read for the key block).
            if let Some(idx) = seg.sst.find_row_by_key(key) {
                // Key is in this segment. If deleted, it's a tombstone.
                if seg.sst.row_map.is_deleted(idx) {
                    return None;
                }
                // Live row: decode using the already-found row index.
                // 🚀 get_row_at_idx skips the duplicate find_row_by_key call
                // that get_row_cached would make (saves ~2-3µs per query).
                let result = seg.get_row_at_idx(idx, &col_types);
                // Periodic safety-net eviction for callers that don't explicitly
                // clear_cache (e.g. UPDATE/DELETE row lookups via get_table_row).
                // The main point-query executor path clears cache after each query.
                let count = self
                    .point_query_count
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if count.is_multiple_of(POINT_QUERY_EVICT_INTERVAL) && count > 0 {
                    for s in segs.iter() {
                        s.clear_cache();
                    }
                }
                return Some(result);
            }
        }
        None
    }

    /// 🔴 0.18.8: whether a live row is stored under `key` — what `get`
    /// answers, without decoding the row. A primary-key check before a batch
    /// INSERT asks it of every key of the batch: the primary-key cache is
    /// empty after every `open()` and bounded, and the batch paths that
    /// trusted it wrote over a row whose key they were inserting again.
    pub fn has_live_key(&self, key: u64) -> Result<bool> {
        let segs = if self.buffered_count.load(Ordering::Relaxed) > 0 {
            let buf = self.write_buf.lock();
            if let Some(idx) = buf.position_of(key) {
                return Ok(!buf.deleted[idx]);
            }
            self.segs()
        } else {
            self.segs()
        };
        for seg in segs.iter().rev() {
            if let Some(idx) = seg.sst.try_find_row_by_key(key)? {
                return Ok(!seg.sst.row_map.is_deleted(idx));
            }
        }
        Ok(false)
    }

    /// 🚀 A4/C1: 投影点读 — 只解码 col_pos 一列 (向量/文本/定长通用)。
    /// 与 get() 同可见性语义 (buffer 新版本优先/墓碑/跨段逆序), 免掉其它
    /// 列的解码与分配 (ANN rerank 的 k_over 个候选只取向量列; fast_pk
    /// 点查只取投影列)。
    pub fn get_projected(&self, key: u64, col_pos: usize) -> Option<crate::types::Value> {
        let col_types = self.col_types.load();
        if col_pos >= col_types.len() {
            return None;
        }
        let ct = col_types[col_pos].clone();
        // 🔒 Round-9: buf check + segment snapshot under one write_buf lock
        // (see get()). buffered_count == 0 fast path is safe: the counter is
        // only zeroed inside the drain+publish critical section.
        let segs = if self.buffered_count.load(Ordering::Relaxed) > 0 {
            let buf = self.write_buf.lock();
            if let Some(idx) = buf.position_of(key) {
                if buf.deleted[idx] {
                    return None;
                }
                if col_pos < buf.column_buffers.len() {
                    return Some(decode_buffered_value(&buf, col_pos, idx, &ct));
                }
                return Some(crate::types::Value::Null);
            }
            self.segs()
        } else {
            self.segs()
        };
        for seg in segs.iter().rev() {
            if let Some(idx) = seg.sst.find_row_by_key(key) {
                if seg.sst.row_map.is_deleted(idx) {
                    return None;
                }
                return Some(projected_value_at(seg, idx, col_pos, &ct));
            }
        }
        None
    }

    /// Projected MULTI-column point read (C1): resolve the row's location
    /// (write buffer / segment index entry) ONCE, then decode only the
    /// requested columns — the fast-PK paths used to materialize every
    /// column of the row (including 1.5KB vectors and text) to project a
    /// single small column. Same visibility semantics as `get` /
    /// `get_projected`: buffer-newest wins, tombstones hide, segments in
    /// reverse order, ALTER-short columns read as NULL.
    pub fn get_projected_multi(
        &self,
        key: u64,
        col_pos: &[usize],
    ) -> Option<Vec<crate::types::Value>> {
        let col_types = self.col_types.load();
        if col_pos.iter().any(|&p| p >= col_types.len()) {
            return None;
        }
        // 🔒 Round-9: buf check + segment snapshot under one write_buf lock
        // (see get()).
        let segs = if self.buffered_count.load(Ordering::Relaxed) > 0 {
            let buf = self.write_buf.lock();
            if let Some(idx) = buf.position_of(key) {
                if buf.deleted[idx] {
                    return None;
                }
                return Some(
                    col_pos
                        .iter()
                        .map(|&p| {
                            if p < buf.column_buffers.len() {
                                decode_buffered_value(&buf, p, idx, &col_types[p])
                            } else {
                                crate::types::Value::Null
                            }
                        })
                        .collect(),
                );
            }
            self.segs()
        } else {
            self.segs()
        };
        for seg in segs.iter().rev() {
            if let Some(idx) = seg.sst.find_row_by_key(key) {
                if seg.sst.row_map.is_deleted(idx) {
                    return None;
                }
                return Some(
                    col_pos
                        .iter()
                        .map(|&p| projected_value_at(seg, idx, p, &col_types[p]))
                        .collect(),
                );
            }
        }
        None
    }

    /// 🔴 0.18.8: [`Self::get_projected_multi`] and, read in the same
    /// resolve, the `i64` stored in column `raw` of that row — as a number,
    /// no `Value` built for it. A lookup by an integer primary key reads its
    /// projection and checks the row's key column this way.
    pub fn get_projected_multi_and_i64(
        &self,
        key: u64,
        col_pos: &[usize],
        raw: usize,
    ) -> Option<(Vec<crate::types::Value>, Option<i64>)> {
        let col_types = self.col_types.load();
        if raw >= col_types.len() || col_pos.iter().any(|&p| p >= col_types.len()) {
            return None;
        }
        let buffered_i64 = |buf: &crate::storage::lsm::columnar::ColumnarSSTableBuilder,
                            idx: usize|
         -> Option<i64> {
            match decode_buffered_value(buf, raw, idx, &col_types[raw]) {
                crate::types::Value::Integer(v) => Some(v),
                _ => None,
            }
        };
        let segs = if self.buffered_count.load(Ordering::Relaxed) > 0 {
            let buf = self.write_buf.lock();
            if let Some(idx) = buf.position_of(key) {
                if buf.deleted[idx] {
                    return None;
                }
                let values = col_pos
                    .iter()
                    .map(|&p| {
                        if p < buf.column_buffers.len() {
                            decode_buffered_value(&buf, p, idx, &col_types[p])
                        } else {
                            crate::types::Value::Null
                        }
                    })
                    .collect();
                let stored = (raw < buf.column_buffers.len())
                    .then(|| buffered_i64(&buf, idx))
                    .flatten();
                return Some((values, stored));
            }
            self.segs()
        } else {
            self.segs()
        };
        for seg in segs.iter().rev() {
            if let Some(idx) = seg.sst.find_row_by_key(key) {
                if seg.sst.row_map.is_deleted(idx) {
                    return None;
                }
                let values = col_pos
                    .iter()
                    .map(|&p| projected_value_at(seg, idx, p, &col_types[p]))
                    .collect();
                return Some((values, seg.read_i64_at_idx(idx, raw, &col_types[raw])));
            }
        }
        None
    }

    /// Full-table ordered scan via multi-way merge. Newest version wins.
    pub fn scan(&self) -> MergeCursor {
        let col_types = self.col_types.load();
        let segs: Vec<Arc<Segment>> = self.segs().iter().cloned().collect();
        MergeCursor::new(&segs, &col_types)
    }

    /// High-performance projected + filtered scan.
    ///
    /// Iterates each segment's columns directly (pre-decoded once per segment,
    /// like CREATE INDEX), applying `predicate(row_idx)` on the filter column
    /// before decoding any output columns. Only matching rows get their output
    /// columns decoded. Newest-segment-wins dedup via a seen-key set.
    ///
    /// This avoids the MergeCursor's per-row `Vec<Value>` allocation for ALL
    /// columns — the dominant cost for Full scan / WHERE / LIKE (was 68-197ms
    /// for 300K rows; pure column read is <2ms).
    ///
    /// `filter_col`: column position for the WHERE predicate.
    /// `project_cols`: output column positions (projection).
    /// `predicate`: returns true if the row at `row_idx` matches.
    /// Returns (key, output_values) pairs in ascending key order.
    pub fn scan_projected_filtered(
        &self,
        filter_col: Option<usize>,
        project_cols: &[usize],
        predicate: &dyn Fn(Option<&Value>) -> bool,
    ) -> Vec<(u64, Vec<Value>)> {
        self.scan_projected_filtered_limit(filter_col, project_cols, predicate, usize::MAX)
    }

    /// Same as scan_projected_filtered, but stops scanning after `max_results`
    /// matching rows have been collected. This enables LIMIT early-termination:
    /// SELECT cols FROM t LIMIT 50 only decodes 50 rows instead of all N.
    ///
    /// When max_results is very small (e.g. 1 for PK point queries), project
    /// columns are decoded lazily — only for matching rows, not pre-decoded for
    /// the entire segment. This is critical for PK point queries on large tables.
    pub fn scan_projected_filtered_limit(
        &self,
        filter_col: Option<usize>,
        project_cols: &[usize],
        predicate: &dyn Fn(Option<&Value>) -> bool,
        max_results: usize,
    ) -> Vec<(u64, Vec<Value>)> {
        use crate::storage::lsm::columnar::{FixedSegment, TextSegment};
        // Snapshot col_types once for the whole scan — guards against a
        // concurrent ALTER swapping in a new layout mid-scan.
        let col_types = self.col_types.load();
        let total_rows: usize = self.segs().iter().map(|s| s.sst.num_rows).sum();
        let mut result: Vec<(u64, Vec<Value>)> =
            Vec::with_capacity(total_rows.min(max_results).min(65536));
        if max_results == 0 {
            return result;
        }
        let segs = self.segments_snapshot();

        // For small result sets (≤8 rows expected), use lazy projection:
        // only decode output columns for matching rows, not the whole segment.
        let lazy_project = max_results <= 8;
        let single_seg = segs.len() <= 1;
        // 🔑 Newest-version-wins dedup. An UPDATE appends a newer row with the
        // SAME composite key; without dedup, scans return both versions. We
        // iterate segments newest→oldest (.rev()) and, within a segment, rows
        // newest→oldest (descending index), so the FIRST version of a key seen
        // is the newest — a plain HashSet suffices (no per-scan O(N log N) sort,
        // which caused a ~6x regression on DISTINCT/ORDER BY/LIKE/IN).
        //
        // For single-segment tables with no UPDATE history, keys are already
        // unique, so we skip dedup entirely (need_dedup=false) — zero overhead.
        let need_dedup = !single_seg;
        let fcol_type: Option<&ColumnType> = filter_col.and_then(|fc| col_types.get(fc));
        // 📐 Not direct (several segments whose key ranges overlap): select
        // the row positions first — ascending key order, newest version of
        // each key only, stopping after `max_results` hits — then decode
        // only those. Until 0.18.6 this branch walked newest-first and kept
        // the first hits, so `… LIMIT n` returned the NEWEST rows of a
        // multi-segment table while a single-segment one returned the
        // oldest.
        let selected: Vec<(usize, usize)> = if need_dedup {
            let mut cur: Option<(usize, Option<FixedSegment>, Option<TextSegment>)> = None;
            self.select_doc_order_positions(&segs, max_results, &mut |s, i| {
                let seg = &segs[s];
                if cur.as_ref().is_none_or(|(cs, _, _)| *cs != s) {
                    let (ff, ft) = Self::scan_filter_columns(seg, filter_col);
                    cur = Some((s, ff, ft));
                }
                if seg.sst.row_map.is_deleted(i) {
                    return false;
                }
                let Some(_) = filter_col else {
                    return true;
                };
                let (_, ff, ft) = cur.as_ref().unwrap();
                let fval = Self::scan_filter_value(
                    seg,
                    i,
                    filter_col,
                    fcol_type,
                    ff.as_ref(),
                    ft.as_ref(),
                );
                predicate(fval.as_ref())
            })
        } else {
            Vec::new()
        };
        // Decoded rows are bucketed per segment and concatenated oldest-first.
        // 📐 key 序下各段的位置是交错的: 结果按输出槽位装配 —— 选中的位置
        // 先按段分组（段内仍按行号升序），各段只解码自己那几行，最后按
        // 槽位拼回。
        let mut slots: Vec<Option<(u64, Vec<Value>)>> = vec![None; selected.len()];
        let mut by_seg: Vec<Vec<(usize, usize)>> = vec![Vec::new(); segs.len()];
        for (slot, &(s, i)) in selected.iter().enumerate() {
            by_seg[s].push((slot, i));
        }
        for (seg_idx, seg) in segs.iter().enumerate().rev() {
            // No selected row in this (usually newer) segment: skip its setup.
            let picks: Option<&Vec<(usize, usize)>> = if need_dedup {
                let p = &by_seg[seg_idx];
                if p.is_empty() {
                    continue;
                }
                Some(p)
            } else {
                None
            };
            let n = seg.sst.num_rows;
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }

            // Pre-decode filter column (once per segment).
            let (fcol_fixed, fcol_text) = Self::scan_filter_columns(seg, filter_col);

            // 🔑 PERF: do NOT pre-intern the entire text column (was 300K ArcString
            // allocations even when 99% of rows are filtered out by the predicate).
            // Instead, decode each row's text lazily via fcol_text.get_str(i) only
            // when the predicate needs it. The predicate receives Option<&Value>,
            // so we construct a Value::Text on the fly only for rows that need it
            // (all rows when filtering, but without the upfront allocation burst).
            // The fixed-column path already does this (per-row get_i64/get_f64).

            // Pre-decode project columns (once per segment) — unless lazy mode
            // (small result set): then we decode only for matched rows below.
            let pfixed: Vec<Option<crate::storage::lsm::columnar::FixedSegment>> = if !lazy_project
            {
                project_cols
                    .iter()
                    .map(|&pc| {
                        if pc < seg.sst.column_tags.len() && seg.sst.column_tags[pc].is_fixed() {
                            seg.sst.read_fixed_i64_lenient(pc).ok()
                        } else {
                            None
                        }
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let ptext: Vec<Option<crate::storage::lsm::columnar::TextSegment>> = if !lazy_project {
                project_cols
                    .iter()
                    .map(|&pc| {
                        if pc < seg.sst.column_tags.len() && !seg.sst.column_tags[pc].is_fixed() {
                            seg.sst.read_text(pc).ok()
                        } else {
                            None
                        }
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let pvector: Vec<Vec<Option<Vec<f32>>>> = if !lazy_project {
                project_cols
                    .iter()
                    .map(|&pc| {
                        if pc < seg.sst.column_tags.len()
                            && matches!(
                                seg.sst.column_tags[pc],
                                crate::storage::lsm::columnar::ColumnTypeTag::Vector
                            )
                        {
                            let decoded = seg.sst.read_vectors(pc).unwrap_or_default();
                            seg.sst.scatter_by_row_id(&decoded)
                        } else {
                            Vec::new()
                        }
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let pspatial: Vec<Vec<Option<crate::types::Geometry>>> = if !lazy_project {
                project_cols
                    .iter()
                    .map(|&pc| {
                        if pc < seg.sst.column_tags.len()
                            && matches!(
                                seg.sst.column_tags[pc],
                                crate::storage::lsm::columnar::ColumnTypeTag::Spatial
                            )
                        {
                            let decoded = seg.sst.read_spatial(pc).unwrap_or_default();
                            seg.sst.scatter_by_row_id(&decoded)
                        } else {
                            Vec::new()
                        }
                    })
                    .collect()
            } else {
                Vec::new()
            };

            let ptext_interned: Vec<Vec<Option<Value>>> = Vec::new();

            // 🚀 #B: 检测所有投影列是否都是 fixed-width（Int/Float/Bool/Timestamp）。
            // 这是最高频场景（SELECT id,name FROM t 不含 Text/Spatial/Vector）。
            // all_fixed 时内循环跳过 text/spatial/vector 的 match 分支。
            let all_fixed_project = project_cols
                .iter()
                .all(|&pc| pc < seg.sst.column_tags.len() && seg.sst.column_tags[pc].is_fixed());

            // 🚀 #7: 非 dedup 路径用 0..n 迭代器（零分配）; dedup 路径只访问
            // 被选中的行。用 Box<dyn Iterator> 统一两种迭代，避免循环体重复。
            // (输出槽位, 行号): 多段只访问被选中的行。
            let visits: Box<dyn Iterator<Item = (Option<usize>, usize)>> = match picks {
                Some(p) => Box::new(p.iter().map(|&(slot, i)| (Some(slot), i))),
                None => Box::new((0..n).map(|i| (None, i))),
            };

            for (slot, i) in visits {
                let key = seg.sst.row_map.key(i);
                // (newest-wins was settled by the position selector)
                if seg.sst.row_map.is_deleted(i) {
                    continue;
                }

                // 🚀 #A: 无过滤时跳过 fval 构造 + predicate 调用。
                // 当 filter_col=None（SELECT * 无 WHERE），每行不必构造 Value
                // 和调 predicate（省 Value 构造 + 闭包间接调用）。
                if !need_dedup && filter_col.is_some() {
                    let fval = Self::scan_filter_value(
                        seg,
                        i,
                        filter_col,
                        fcol_type,
                        fcol_fixed.as_ref(),
                        fcol_text.as_ref(),
                    );
                    if !predicate(fval.as_ref()) {
                        continue;
                    }
                }

                // Decode output columns for matching row only.
                let mut row = Vec::with_capacity(project_cols.len());
                if lazy_project {
                    // Lazy mode: decode each column on-demand for this single row.
                    // 🚀 用 read_fixed_cached / read_text_cached（带 col_cache），
                    // 替代无缓存的 read_fixed_i64 / read_text。同 segment 内首次
                    // 读取后缓存命中，避免每个匹配行每列都重读整段（3-10× 提速）。
                    for &pc in project_cols.iter() {
                        let v = if pc < col_types.len() && pc < seg.sst.column_tags.len() {
                            if seg.sst.column_tags[pc].is_fixed() {
                                let fopt = seg.read_fixed_cached(pc);
                                match col_types[pc] {
                                    ColumnType::Integer => {
                                        fopt.as_ref().and_then(|f| f.get_i64(i)).map(Value::Integer)
                                    }
                                    ColumnType::Float => {
                                        fopt.as_ref().and_then(|f| f.get_f64(i)).map(Value::Float)
                                    }
                                    ColumnType::Boolean => {
                                        fopt.as_ref().and_then(|f| f.get_bool(i)).map(Value::Bool)
                                    }
                                    // 🔑 Timestamp: decode as Value::Timestamp, not Integer.
                                    ColumnType::Timestamp => {
                                        fopt.as_ref().and_then(|f| f.get_i64(i)).map(|micros| {
                                            Value::Timestamp(crate::types::Timestamp::from_micros(
                                                micros,
                                            ))
                                        })
                                    }
                                    // 🔖 Date: decode as Value::Date (days as i64 fixed).
                                    ColumnType::Date => {
                                        fopt.as_ref().and_then(|f| f.get_i64(i)).map(|days| {
                                            Value::Date(crate::types::Date::from_days(days as i32))
                                        })
                                    }
                                    _ => {
                                        fopt.as_ref().and_then(|f| f.get_i64(i)).map(Value::Integer)
                                    }
                                }
                            } else if matches!(
                                seg.sst.column_tags[pc],
                                ColumnTypeTag::Vector | ColumnTypeTag::Spatial
                            ) {
                                // Was decoded as text → NULL: `WHERE … ORDER BY …
                                // LIMIT k` never returned an embedding.
                                Some(seg.read_var_value_at(pc, i))
                            } else if matches!(seg.sst.column_tags[pc], ColumnTypeTag::Blob) {
                                // 🔖 BLOB: same layout as text, verbatim bytes.
                                match seg
                                    .read_text_cached(pc)
                                    .as_ref()
                                    .and_then(|t| t.get_bytes(i))
                                {
                                    Some(b) => {
                                        Some(Value::Blob(crate::types::ArcBytes::new(b.to_vec())))
                                    }
                                    None => Some(Value::Null),
                                }
                            } else {
                                match seg
                                    .read_text_cached(pc)
                                    .as_ref()
                                    .and_then(|t| t.get_str(i).map(|s| s.to_string()))
                                {
                                    Some(s) => Some(Value::Text(s.into())),
                                    None => Some(Value::Null),
                                }
                            }
                        } else {
                            Some(Value::Null)
                        };
                        row.push(v.unwrap_or(Value::Null));
                    }
                } else if all_fixed_project {
                    // 🚀 #B: 全 fixed 投影列快速路径——跳过 text/spatial/vector match。
                    // 直接按 col_type 索引 pfixed，无 Option match 开销。
                    for (pi, &pc) in project_cols.iter().enumerate() {
                        let v = if let Some(Some(ref f)) = pfixed.get(pi) {
                            match col_types[pc] {
                                ColumnType::Integer => f.get_i64(i).map(Value::Integer),
                                ColumnType::Float => f.get_f64(i).map(Value::Float),
                                ColumnType::Boolean => f.get_bool(i).map(Value::Bool),
                                ColumnType::Timestamp => f.get_i64(i).map(|m| {
                                    Value::Timestamp(crate::types::Timestamp::from_micros(m))
                                }),
                                ColumnType::Date => f
                                    .get_i64(i)
                                    .map(|d| Value::Date(crate::types::Date::from_days(d as i32))),
                                _ => Some(Value::Null),
                            }
                        } else {
                            Some(Value::Null)
                        };
                        row.push(v.unwrap_or(Value::Null));
                    }
                } else {
                    for (pi, &pc) in project_cols.iter().enumerate() {
                        let v = if pc < col_types.len() {
                            match (&pfixed.get(pi), &ptext.get(pi), &col_types[pc]) {
                                (Some(Some(f)), _, ColumnType::Integer) => {
                                    f.get_i64(i).map(Value::Integer)
                                }
                                (Some(Some(f)), _, ColumnType::Float) => {
                                    f.get_f64(i).map(Value::Float)
                                }
                                (Some(Some(f)), _, ColumnType::Boolean) => {
                                    f.get_bool(i).map(Value::Bool)
                                }
                                // 🔑 Timestamp columns are stored as fixed-width
                                // i64 micros but were decoded as NULL here (the `_`
                                // arm) — breaking SELECT YEAR(ts_col), date functions,
                                // and direct timestamp projection in scans.
                                (Some(Some(f)), _, ColumnType::Timestamp) => {
                                    f.get_i64(i).map(|micros| {
                                        Value::Timestamp(crate::types::Timestamp::from_micros(
                                            micros,
                                        ))
                                    })
                                }

                                (Some(Some(f)), _, ColumnType::Date) => f.get_i64(i).map(|days| {
                                    Value::Date(crate::types::Date::from_days(days as i32))
                                }),
                                (_, _, ColumnType::Spatial) => pspatial
                                    .get(pi)
                                    .and_then(|p| p.get(i))
                                    .cloned()
                                    .flatten()
                                    .map(|g| Value::Spatial(std::boxed::Box::new(g))),
                                (_, _, ColumnType::Tensor(_)) => pvector
                                    .get(pi)
                                    .and_then(|p| p.get(i))
                                    .cloned()
                                    .flatten()
                                    .map(|v| {
                                        Value::Vector(crate::types::ArcVec(std::sync::Arc::from(v)))
                                    }),
                                (_, Some(Some(t)), ColumnType::Text) => {
                                    if !ptext_interned.is_empty() {
                                        ptext_interned
                                            .get(pi)
                                            .and_then(|v| v.get(i))
                                            .cloned()
                                            .flatten()
                                    } else {
                                        t.get_str(i).map(|s| Value::Text(s.into()))
                                    }
                                }
                                // 🔖 BLOB rides ptext (same layout); verbatim
                                // bytes — get_str would lossy-NULL non-UTF-8.
                                (_, Some(Some(t)), ColumnType::Blob) => t
                                    .get_bytes(i)
                                    .map(|b| Value::Blob(crate::types::ArcBytes::new(b.to_vec()))),
                                _ => Some(Value::Null),
                            }
                        } else {
                            Some(Value::Null)
                        };
                        row.push(v.unwrap_or(Value::Null));
                    }
                } // end else (non-lazy)
                if need_dedup {
                    slots[slot.expect("selected row has an output slot")] = Some((key, row));
                } else {
                    result.push((key, row));
                    // 🚀 LIMIT early-termination: stop once we have enough rows.
                    if result.len() >= max_results {
                        return result;
                    }
                }
            }
        }
        // 按槽位拼回 = key 序。
        result.extend(slots.into_iter().flatten());
        result
    }

    /// Filter-column decoders for [`Self::scan_projected_filtered_limit`].
    fn scan_filter_columns(
        seg: &Segment,
        filter_col: Option<usize>,
    ) -> (
        Option<crate::storage::lsm::columnar::FixedSegment>,
        Option<crate::storage::lsm::columnar::TextSegment>,
    ) {
        let fcol_fixed = filter_col.and_then(|fc| {
            if fc < seg.sst.column_tags.len() && seg.sst.column_tags[fc].is_fixed() {
                seg.sst.read_fixed_i64_lenient(fc).ok()
            } else {
                None
            }
        });
        let fcol_text = filter_col.and_then(|fc| {
            // 🔴 TEXT tag only: Vector/Spatial columns are also non-fixed,
            // and read_text_cached on them yields empty strings — a WHERE
            // over a VECTOR column then filtered against Text("") for every
            // row.
            if fc < seg.sst.column_tags.len()
                && matches!(
                    seg.sst.column_tags[fc],
                    crate::storage::lsm::columnar::ColumnTypeTag::Text
                )
            {
                seg.read_text_cached(fc)
            } else {
                None
            }
        });
        (fcol_fixed, fcol_text)
    }

    /// Filter-column value of row `i` for [`Self::scan_projected_filtered_limit`]
    /// — shared by the row loop and its position selector so the two cannot
    /// drift. BLOB payloads come back as verbatim bytes (get_str would
    /// lossy-NULL non-UTF-8 data); var-width columns go through the general
    /// reader, the only correct decoder for their tag.
    #[allow(clippy::too_many_arguments)]
    fn scan_filter_value(
        seg: &Segment,
        i: usize,
        filter_col: Option<usize>,
        fcol_type: Option<&ColumnType>,
        fcol_fixed: Option<&crate::storage::lsm::columnar::FixedSegment>,
        fcol_text: Option<&crate::storage::lsm::columnar::TextSegment>,
    ) -> Option<Value> {
        if let Some(f) = fcol_fixed {
            match fcol_type {
                Some(ColumnType::Integer) => f.get_i64(i).map(Value::Integer),
                Some(ColumnType::Float) => f.get_f64(i).map(Value::Float),
                Some(ColumnType::Boolean) => f.get_bool(i).map(Value::Bool),
                Some(ColumnType::Timestamp) => f
                    .get_i64(i)
                    .map(|m| Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                // 🔴 DATE 过滤列此前落 `_ => None` → 谓词拿到 None，
                // `WHERE d >= '…'` 在此路径上静默过滤掉所有行（#18 家族:
                // 路径相关的静默错误结果）。
                Some(ColumnType::Date) => f
                    .get_i64(i)
                    .map(|d| Value::Date(crate::types::Date::from_days(d as i32))),
                _ => None,
            }
        } else if let Some(t) = fcol_text {
            if matches!(fcol_type, Some(ColumnType::Blob)) {
                t.get_bytes(i)
                    .map(|b| Value::Blob(crate::types::ArcBytes::new(b.to_vec())))
            } else {
                t.get_str(i).map(|s| Value::Text(s.into()))
            }
        } else if let (Some(fc), Some(ct)) = (filter_col, fcol_type) {
            Some(seg.read_column_at_idx(i, fc, ct))
        } else {
            None
        }
    }

    /// High-performance scan with a Text (&str) predicate on the filter column.
    /// Avoids constructing a Value for the filter column entirely — the predicate
    /// receives the raw &str borrowed from the segment (zero allocation). Only
    /// matched rows get their output columns decoded (and output Text cols use
    /// pre-interned ArcString clones). This is the fast path for WHERE col = 'x'
    /// and LIKE 'prefix%' on text columns.
    pub fn scan_text_filtered(
        &self,
        filter_col: usize,
        project_cols: &[usize],
        str_predicate: &dyn Fn(Option<&str>) -> bool,
    ) -> Vec<(u64, Vec<Value>)> {
        self.scan_text_filtered_limit(filter_col, project_cols, str_predicate, usize::MAX)
    }

    /// Returns row INDICES (segment-local) that match the text filter, without
    /// decoding any output columns. The caller passes these indices to
    /// SelectColumnar for zero-copy materialization — avoiding N Vec<Value>
    /// allocations during scan. Only works for single-segment stores.
    ///
    /// Returns (indices, found). found=false if multi-segment (caller falls
    /// back to scan_text_filtered_limit).
    pub fn scan_row_indices_text_filter(
        &self,
        filter_col: usize,
        str_predicate: &dyn Fn(Option<&str>) -> bool,
        limit: usize,
    ) -> Option<Vec<usize>> {
        let segs = self.segments_snapshot();
        if segs.len() != 1 {
            return None;
        }
        let seg = &segs[0];
        let n = seg.sst.num_rows;
        let cap = if limit == usize::MAX { n } else { limit };
        let mut indices: Vec<usize> = Vec::with_capacity(cap.min(65536));
        let ftext = seg.sst.read_text(filter_col).ok();
        if let Some(tseg) = ftext.as_ref() {
            let has_nulls = tseg.has_any_null();
            let has_deletions = seg.sst.row_map.has_any_deleted();
            // 🚀 Fast inner loop: minimize branches per row.
            // When no nulls and no deletions, skip both checks entirely.
            if !has_nulls && !has_deletions {
                for i in 0..n {
                    let s = tseg.get_str_fast(i);
                    if str_predicate(Some(s)) {
                        indices.push(i);
                        if indices.len() >= limit {
                            break;
                        }
                    }
                }
            } else {
                for i in 0..n {
                    if has_deletions && seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    let matches = if has_nulls {
                        str_predicate(if tseg.is_null(i) {
                            None
                        } else {
                            tseg.get_str(i)
                        })
                    } else {
                        str_predicate(Some(tseg.get_str_fast(i)))
                    };
                    if matches {
                        indices.push(i);
                        if indices.len() >= limit {
                            break;
                        }
                    }
                }
            }
        }
        Some(indices)
    }

    /// Prefix-match scan: returns row indices where the text column starts with
    /// `prefix`. Specialized hot path for LIKE 'prefix%' — uses direct byte
    /// comparison via `memcmp`-style slice check, avoiding closure dispatch and
    /// Option wrapping. ~20% faster than the generic text filter for prefix LIKE.
    /// Count rows matching a text prefix — zero allocation (no Vec).
    /// Used by COUNT(*) WHERE col LIKE 'prefix%' to avoid building the
    /// matched-index Vec just to read .len().
    pub fn count_prefix_matches(&self, filter_col: usize, prefix: &[u8]) -> usize {
        let segs = self.segments_snapshot();
        let plen = prefix.len();
        // 单段且没有墓碑: 批量计数（flush 会按 key 去重、新版本胜出，段内不会
        // 同时留着同一个 key 的新旧版本）。
        if segs.len() == 1 && !segs[0].sst.row_map.has_any_deleted() {
            return segs[0]
                .read_text_cached(filter_col)
                .map_or(0, |t| t.prefix_count_matches(prefix));
        }
        // 🔴 其余情形（多段、或单段带墓碑）: key 序 + newest-wins 选择器。此前这里
        // 按"旧段 → 新段"遍历、先见者胜: UPDATE 之后命中行的旧版本先被记下、新版本
        // 被当成重复跳过（`COUNT(*) … LIKE 'x%'` 停在更新前），DELETE 的行只有
        // 墓碑、不被记入，旧段里的活版本原样复活。与 scan_row_indices_prefix
        // 同一个选择器。
        let mut total = 0usize;
        let mut cur: Option<(usize, Option<crate::storage::lsm::columnar::TextSegment>)> = None;
        self.for_each_key_order_row(&segs, usize::MAX, &mut |s, i| {
            let seg = &segs[s];
            if cur.as_ref().is_none_or(|(cs, _)| *cs != s) {
                cur = Some((s, seg.read_text_cached(filter_col)));
            }
            let hit = cur
                .as_ref()
                .and_then(|(_, t)| t.as_ref())
                .and_then(|t| t.get_str(i))
                .is_some_and(|v| v.len() >= plen && &v.as_bytes()[..plen] == prefix);
            if hit {
                total += 1;
            }
            false
        });
        total
    }

    pub fn scan_row_indices_prefix(
        &self,
        filter_col: usize,
        prefix: &[u8],
        limit: usize,
    ) -> Option<Vec<(usize, usize)>> {
        // Returns (segment_idx, local_row_idx) pairs for rows whose text column
        // starts with the given prefix: key order, newest version of each key
        // only, tombstones suppressed.
        let segs = self.segments_snapshot();
        let plen = prefix.len();
        // 单段、且段里不会有同一个 key 的多个版本: 批量前缀匹配（零逐行开销）。
        // 写缓冲非空时 may_have_duplicate_keys() 为真 —— 缓冲里的新版本在段里
        // 看不到，交给下面的选择器之前调用方应先 flush。
        if segs.len() == 1 && !self.may_have_duplicate_keys() {
            let seg = &segs[0];
            let n = seg.sst.num_rows;
            let cap = if limit == usize::MAX { n } else { limit };
            let mut indices: Vec<(usize, usize)> = Vec::with_capacity(cap.min(65536));
            let ftext = match seg.read_text_cached(filter_col) {
                Some(t) => t,
                None => return Some(indices),
            };
            let has_nulls = ftext.has_any_null();
            let has_deletions = seg.sst.row_map.has_any_deleted();
            if !has_nulls && !has_deletions {
                for &i in &ftext.prefix_match_indices(prefix) {
                    indices.push((0, i));
                    if indices.len() >= limit {
                        break;
                    }
                }
            } else {
                for i in 0..n {
                    if has_deletions && seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    if let Some(s) = ftext.get_str(i) {
                        if s.len() >= plen && &s.as_bytes()[..plen] == prefix {
                            indices.push((0, i));
                            if indices.len() >= limit {
                                break;
                            }
                        }
                    }
                }
            }
            return Some(indices);
        }
        // 🔴 多段（或段里可能有多版本）: key 序 + newest-wins 选择器。此前这里按
        // "旧段 → 新段" 顺序扫描、先见者胜: UPDATE 之后命中行的旧版本先被记下、新
        // 版本被当成重复跳过（返回更新前的值），DELETE 的行只有墓碑、不被记入，
        // 旧段里的活版本原样复活 —— 表一旦有两个以上的段，`WHERE s LIKE 'x%'`
        // 就返回过期 / 已删除的行。等值与 IN-set 路径早已改用同一个选择器。
        let mut cur: Option<(usize, Option<crate::storage::lsm::columnar::TextSegment>)> = None;
        Some(self.select_doc_order_positions(&segs, limit, &mut |s, i| {
            let seg = &segs[s];
            if cur.as_ref().is_none_or(|(cs, _)| *cs != s) {
                cur = Some((s, seg.read_text_cached(filter_col)));
            }
            if seg.sst.row_map.is_deleted(i) {
                return false;
            }
            cur.as_ref()
                .and_then(|(_, t)| t.as_ref())
                .and_then(|t| t.get_str(i))
                .is_some_and(|v| v.len() >= plen && &v.as_bytes()[..plen] == prefix)
        }))
    }

    /// Scan for rows where a TEXT column exactly equals `target`. Returns
    /// (segment_idx, local_row_idx) pairs. Zero-alloc via eq_match_indices.
    /// Used by `WHERE text_col = 'literal'` to bypass the Box<dyn Fn> path
    /// that pre-interns the entire column into ArcString Values.
    pub fn scan_row_indices_eq(
        &self,
        filter_col: usize,
        target: &[u8],
        limit: usize,
    ) -> Option<Vec<(usize, usize)>> {
        let segs = self.segments_snapshot();
        let mut indices: Vec<(usize, usize)> = Vec::with_capacity(1024);
        // Newest-version-wins dedup: iterate segments newest→oldest, rows
        // newest→oldest within each. The first time we see a composite key is
        // the live version; older versions of the same key are skipped.
        // Without this, an UPDATE that changed cat from 'a' to 'b' would leave
        // the old 'a' row matchable even though it's logically overwritten.
        let need_dedup = segs.len() > 1 || self.may_have_duplicate_keys();
        let mut seen: std::collections::HashSet<u64> = if need_dedup {
            std::collections::HashSet::with_capacity(segs.iter().map(|s| s.sst.num_rows).sum())
        } else {
            std::collections::HashSet::new()
        };
        for (sidx, seg) in segs.iter().enumerate().rev() {
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }
            let ftext = match seg.read_text_cached(filter_col) {
                Some(t) => t,
                None => continue,
            };
            let has_deletions = seg.sst.row_map.has_any_deleted();
            // Iterate rows newest→oldest within segment so dedup keeps the
            // latest version of each key.
            let row_order: Vec<usize> = if need_dedup {
                (0..seg.sst.num_rows).rev().collect()
            } else {
                (0..seg.sst.num_rows).collect()
            };
            for &i in &row_order {
                if need_dedup {
                    let key = seg.sst.row_map.key(i);
                    if !seen.insert(key) {
                        continue;
                    }
                }
                if has_deletions && seg.sst.row_map.is_deleted(i) {
                    continue;
                }
                // Check if this row's text value matches target.
                if let Some(s) = ftext.get_str(i) {
                    if s.as_bytes() == target {
                        indices.push((sidx, i));
                        if indices.len() >= limit {
                            return Some(indices);
                        }
                    }
                }
            }
        }
        Some(indices)
    }

    /// Scan for rows where a TEXT column value is in `targets`. Returns
    /// (segment_idx, local_row_idx) pairs. Zero-alloc via in_set_match_indices.
    /// Used by `WHERE text_col IN (v1, v2, ...)` (semi-join from subquery).
    pub fn scan_row_indices_in_set(
        &self,
        filter_col: usize,
        targets: &crate::storage::lsm::columnar::ByteSet,
        limit: usize,
    ) -> Option<Vec<(usize, usize)>> {
        // 🔴 Was: segments oldest→newest with a first-sight-wins seen set —
        // on a multi-segment table that kept the OLDEST version of a key, so
        // `WHERE cat IN ('a', 'b')` returned pre-UPDATE values and
        // resurrected deleted rows (the `=` path was correct). Now the same
        // key-order + newest-wins selector every other filtered scan uses.
        let segs = self.segments_snapshot();
        let mut cur: Option<(usize, Option<crate::storage::lsm::columnar::TextSegment>)> = None;
        Some(self.select_doc_order_positions(&segs, limit, &mut |s, i| {
            let seg = &segs[s];
            if cur.as_ref().is_none_or(|(cs, _)| *cs != s) {
                cur = Some((s, seg.read_text_cached(filter_col)));
            }
            if seg.sst.row_map.is_deleted(i) {
                return false;
            }
            cur.as_ref()
                .and_then(|(_, t)| t.as_ref())
                .and_then(|t| t.get_str(i))
                .is_some_and(|v| targets.contains(v.as_bytes()))
        }))
    }

    /// 🔴 0.18.8: the rows a LIKE pattern matches, among the rows whose text in
    /// `filter_col` starts with `lead` — the literal bytes before the pattern's
    /// first `_` (none when the pattern starts with it). The lead narrows and
    /// `keep` decides on the text, in one pass: the scan stops at the `limit`-th
    /// match. Key order, newest version of each key only, tombstones suppressed
    /// — the selection of `scan_row_indices_prefix`.
    pub fn scan_row_indices_like(
        &self,
        filter_col: usize,
        lead: &[u8],
        limit: usize,
        keep: &dyn Fn(&str) -> bool,
    ) -> Vec<(usize, usize)> {
        let segs = self.segments_snapshot();
        let llen = lead.len();
        // The text of row `i` of `t` starts with the lead and `keep` takes it.
        let hit = |t: &crate::storage::lsm::columnar::TextSegment, i: usize| {
            t.get_str(i)
                .is_some_and(|s| s.len() >= llen && &s.as_bytes()[..llen] == lead && keep(s))
        };
        // 单段、且段里不会有同一个 key 的多个版本: 逐行扫到取满为止（见
        // scan_row_indices_prefix）。
        if segs.len() == 1 && !self.may_have_duplicate_keys() {
            let seg = &segs[0];
            let mut indices: Vec<(usize, usize)> = Vec::new();
            let ftext = match seg.read_text_cached(filter_col) {
                Some(t) => t,
                None => return indices,
            };
            let has_deletions = seg.sst.row_map.has_any_deleted();
            for i in 0..seg.sst.num_rows {
                if has_deletions && seg.sst.row_map.is_deleted(i) {
                    continue;
                }
                if hit(&ftext, i) {
                    indices.push((0, i));
                    if indices.len() >= limit {
                        break;
                    }
                }
            }
            return indices;
        }
        let mut cur: Option<(usize, Option<crate::storage::lsm::columnar::TextSegment>)> = None;
        self.select_doc_order_positions(&segs, limit, &mut |s, i| {
            let seg = &segs[s];
            if cur.as_ref().is_none_or(|(cs, _)| *cs != s) {
                cur = Some((s, seg.read_text_cached(filter_col)));
            }
            if seg.sst.row_map.is_deleted(i) {
                return false;
            }
            cur.as_ref()
                .and_then(|(_, t)| t.as_ref())
                .is_some_and(|t| hit(t, i))
        })
    }

    /// Legacy single-segment variant — kept for backward compat.
    pub fn scan_row_indices_prefix_single(
        &self,
        filter_col: usize,
        prefix: &[u8],
        limit: usize,
    ) -> Option<Vec<usize>> {
        let segs = self.segments_snapshot();
        if segs.len() != 1 {
            return None;
        }
        let seg = &segs[0];
        let n = seg.sst.num_rows;
        let cap = if limit == usize::MAX { n } else { limit };
        let mut indices: Vec<usize> = Vec::with_capacity(cap.min(65536));
        let ftext = match seg.read_text_cached(filter_col) {
            Some(t) => t,
            None => return Some(indices),
        };
        let has_nulls = ftext.has_any_null();
        let has_deletions = seg.sst.row_map.has_any_deleted();
        let plen = prefix.len();
        // 🚀 Fast path: no nulls + no deletions — tightest possible loop.
        if !has_nulls && !has_deletions {
            for i in 0..n {
                let s = ftext.get_str_fast(i);
                if s.len() >= plen && &s.as_bytes()[..plen] == prefix {
                    indices.push(i);
                    if indices.len() >= limit {
                        break;
                    }
                }
            }
        } else {
            for i in 0..n {
                if has_deletions && seg.sst.row_map.is_deleted(i) {
                    continue;
                }
                if has_nulls && ftext.is_null(i) {
                    continue;
                }
                // Direct byte comparison: get the string's raw bytes and check
                // if the first `plen` bytes match the prefix.
                if has_nulls {
                    if let Some(s) = ftext.get_str(i) {
                        if s.len() >= plen && &s.as_bytes()[..plen] == prefix {
                            indices.push(i);
                            if indices.len() >= limit {
                                break;
                            }
                        }
                    }
                } else {
                    let s = ftext.get_str_fast(i);
                    if s.len() >= plen && &s.as_bytes()[..plen] == prefix {
                        indices.push(i);
                        if indices.len() >= limit {
                            break;
                        }
                    }
                }
            }
        }
        Some(indices)
    }

    /// Text-filtered scan with early exit after `limit` matches.
    /// 1. Early exit: stops as soon as `limit` matches are collected.
    /// 2. Skips per-segment key sort + HashSet for the single-segment common
    ///    case (no dedup needed → natural 0..n order, saves O(N log N)).
    /// Comparison target brought into the filter column's own representation.
    ///
    /// 🔴 DATE columns store days and TIMESTAMP columns microseconds, and the
    /// raw comparators in `count_filtered` / `aggregate_filtered` /
    /// `aggregate_multi_filtered` only understand i64 / f64 / &str. A text
    /// literal for those columns (`WHERE d >= '2026-04-11'`,
    /// `WHERE ts >= '2026-11-10 08:40:50'`) therefore matched NOTHING there:
    /// `SELECT COUNT(*) … WHERE d >= '2026-04-11'` returned 0 while the same
    /// predicate as a row query returned the right rows (observed on a
    /// multi-segment table holding updated rows with the vectorized executor
    /// disabled — the configuration in which these scans are reached).
    /// An unparseable literal becomes NULL, which never matches (SQL
    /// three-valued logic).
    fn normalize_filter_target(col_type: Option<&ColumnType>, target: &Value) -> Value {
        match (col_type, target) {
            (Some(ColumnType::Date), Value::Text(s)) => crate::types::Date::parse(s)
                .map(Value::Date)
                .unwrap_or(Value::Null),
            (Some(ColumnType::Date), Value::Timestamp(t)) => Value::Date(
                crate::types::Date::from_days(t.as_micros().div_euclid(86_400_000_000) as i32),
            ),
            (Some(ColumnType::Timestamp), Value::Text(s)) => crate::types::Timestamp::parse_iso(s)
                .map(Value::Timestamp)
                .unwrap_or(Value::Null),
            (Some(ColumnType::Timestamp), Value::Date(d)) => Value::Timestamp(
                crate::types::Timestamp::from_micros(d.days() as i64 * 86_400_000_000),
            ),
            _ => target.clone(),
        }
    }

    /// An integer view of a comparison target: plain integers, plus the raw
    /// storage form of DATE (days) and TIMESTAMP (microseconds) values.
    fn target_as_i64(target: &Value) -> Option<i64> {
        match target {
            Value::Integer(v) => Some(*v),
            Value::Date(d) => Some(d.days() as i64),
            Value::Timestamp(t) => Some(t.as_micros()),
            _ => None,
        }
    }

    /// 📐 Key-ordered row selector for filtered scans with a row budget.
    ///
    /// Returns up to `limit` positions `(seg_idx, row_idx)` of rows for which
    /// `keep(seg_idx, row_idx)` holds, newest version of each key only
    /// (tombstones included — a deleted key suppresses its older versions),
    /// **in ascending key order** and stopping after `limit` hits.
    ///
    /// Why key order: it is the one row order that does not move when the
    /// storage layout does. Segments are written key-sorted, the merge
    /// cursors and the point lookups are built on that, and a compacted or
    /// reopened table hands rows back in it — for a table with an INTEGER
    /// primary key it is simply primary-key order. Every other convention
    /// this codebase has used for "no ORDER BY" was layout-dependent:
    ///   * newest-segment-first kept the first hits it met, so `… LIMIT n`
    ///     returned the NEWEST rows on a multi-segment table and the OLDEST
    ///     on a single-segment one (before 0.18.3);
    ///   * "materialize everything, then sort by (segment, row)" (0.18.3–
    ///     0.18.5) turned `LIMIT 10` into a full scan, and still concatenated
    ///     segments: with interleaved key ranges `id > 3 LIMIT 2` returned
    ///     {5, 7} in-process and {4, 5} after a restart, and an updated row
    ///     jumped to the end until the next compaction.
    ///
    /// How: a k-way merge over the segments' (sorted, duplicate-free) key
    /// arrays — O(limit · log S) — with a plain sequential walk when the
    /// segments' key ranges are disjoint and rising, which is the common
    /// shape of append-only tables. No seen-set, no full scan, in any state.
    /// 📐 Positions of up to `limit` live rows matching `keep`, in ascending
    /// key order (newest version of each key only). Position-collecting form
    /// of [`Self::for_each_key_order_row`] — for callers that decode rows
    /// per segment. `keep` is only called for live rows.
    pub(crate) fn select_doc_order_positions(
        &self,
        segs: &[Arc<Segment>],
        limit: usize,
        keep: &mut dyn FnMut(usize, usize) -> bool,
    ) -> Vec<(usize, usize)> {
        let mut out: Vec<(usize, usize)> = Vec::with_capacity(limit.min(4096));
        self.for_each_key_order_row(segs, limit, &mut |s, i| {
            if keep(s, i) {
                out.push((s, i));
                return true;
            }
            false
        });
        out
    }

    /// True when the segments' key ranges are strictly rising and disjoint.
    /// Then no key can live in two of them (a key shared by segments `a` and
    /// `b` would make `max(a) >= min(b)`): the table needs no newest-wins
    /// merge, and reading the segments oldest→newest IS key order — callers
    /// take their plain sequential path with no intermediate buffer. This is
    /// the normal shape of append-only tables; it stops holding once rows are
    /// updated (the new versions' keys fall inside older ranges) or inserted
    /// out of key order across flushes.
    pub(crate) fn key_ranges_disjoint(&self, segs: &[Arc<Segment>]) -> bool {
        let _ = self;
        for seg in segs {
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }
        }
        segs.windows(2).all(|w| {
            let (a, b) = (&w[0].sst, &w[1].sst);
            a.num_rows == 0 || b.num_rows == 0 || a.row_map.key(a.num_rows - 1) < b.row_map.key(0)
        })
    }

    /// 🔴 0.18.9: the rows of every segment a batch reader may fold — for each
    /// key its newest version only (the newer segment wins; a tombstone is a
    /// version too), in `segs` order (oldest → newest). This is the row set
    /// [`KeyOrderCursor`] walks, cut per segment, so the vectorized paths no
    /// longer have to decline a table that has a deleted or updated row.
    ///
    /// `None` for a segment: every row of it is visible (no tombstone, and no
    /// newer segment holds a key in its range — the shape of an append-only
    /// table), and the caller reads the whole segment as before. `Some(rows)`:
    /// the visible row indexes, ascending; empty when none is. The whole
    /// answer is `None` when a segment's keys cannot be read — the caller
    /// falls back to the row path.
    ///
    /// A newer segment shadows an older row only when their keys are equal.
    /// Few shadowing keys (the shape after `DELETE … WHERE id = 5`, or a small
    /// `UPDATE`) are located one by one with the point-lookup index — the
    /// older segment's keys are never loaded; many (a bulk `UPDATE`) are
    /// walked in key order against the older segment's sorted keys.
    pub(crate) fn visible_rows_per_segment(
        &self,
        segs: &[Arc<Segment>],
    ) -> Option<Vec<Option<Vec<u32>>>> {
        let _ = self;
        let mut live: Vec<Option<Vec<u32>>> = vec![None; segs.len()];
        // Key range [lo, hi] covered by the segments newer than the one at hand.
        let mut newer_range: Option<(u64, u64)> = None;
        // Every key (tombstones included) of the segments `covered..`, ascending.
        let mut shadow: Vec<u64> = Vec::new();
        let mut covered = segs.len();
        for idx in (0..segs.len()).rev() {
            let seg = &segs[idx];
            let sst = &seg.sst;
            let n = seg.row_count;
            if n == 0 {
                continue;
            }
            // Row 0's key is the first fence key — exact without the key array.
            let lo = sst.row_map.key(0);
            let hi = sst.last_key_hint()?;
            let shadowed = newer_range.is_some_and(|(a, b)| a <= hi && lo <= b);
            if shadowed || seg.has_any_deleted() {
                // The rows of this segment that are NOT visible: shadowed by a
                // newer version, or tombstoned. Collected, then cut out in one
                // pass — the visible rows themselves are not visited one by one.
                let mut gone: Vec<usize> = Vec::new();
                if shadowed {
                    if covered > idx + 1 {
                        for j in (idx + 1..covered).rev() {
                            let newer = &segs[j];
                            if newer.row_count == 0 {
                                continue;
                            }
                            let _ = newer.sst.load_full_keys();
                            if !newer.sst.row_map.has_full_keys_loaded() {
                                return None;
                            }
                            let keys: Vec<u64> = (0..newer.row_count)
                                .map(|i| newer.sst.row_map.key(i))
                                .collect();
                            shadow = merge_sorted_u64(shadow, keys);
                        }
                        covered = idx + 1;
                    }
                    let from = shadow.partition_point(|&k| k < lo);
                    let to = shadow.partition_point(|&k| k <= hi);
                    let candidates = &shadow[from..to];
                    if candidates.len() * 64 <= n {
                        // Few shadowing keys: locate each one.
                        for &k in candidates {
                            if let Some(r) = sst.find_row_by_key(k) {
                                gone.push(r);
                            }
                        }
                    } else {
                        // Many shadowing keys: one keyed walk over the sorted keys.
                        let _ = sst.load_full_keys();
                        if !sst.row_map.has_full_keys_loaded() {
                            return None;
                        }
                        let mut s = from;
                        for i in 0..n {
                            let key = sst.row_map.key(i);
                            while s < to && shadow[s] < key {
                                s += 1;
                            }
                            if s < to && shadow[s] == key {
                                gone.push(i);
                            }
                        }
                    }
                }
                gone.extend(sst.row_map.deleted_indexes());
                gone.sort_unstable();
                gone.dedup();
                live[idx] = Some(rows_without(n, &gone));
            }
            newer_range = Some(match newer_range {
                Some((a, b)) => (a.min(lo), b.max(hi)),
                None => (lo, hi),
            });
        }
        Some(live)
    }

    /// Streaming form of [`Self::select_doc_order_positions`]: calls
    /// `visit(seg_idx, row_idx)` for every live row in ascending key order
    /// (newest version of each key only) until it has accepted `limit` rows
    /// (`visit` returns true) or the segments run out. Nothing is
    /// materialized in between — callers build their output rows right inside
    /// the callback.
    pub(crate) fn for_each_key_order_row(
        &self,
        segs: &[Arc<Segment>],
        limit: usize,
        visit: &mut dyn FnMut(usize, usize) -> bool,
    ) {
        let _ = self;
        if limit == 0 || segs.is_empty() {
            return;
        }
        let mut cursor = KeyOrderCursor::new(segs);
        let mut accepted = 0usize;
        while let Some((s, i)) = cursor.next_position(segs) {
            if visit(s, i) {
                accepted += 1;
                if accepted >= limit {
                    return;
                }
            }
        }
    }

    /// 🔴 表里每个活行的第 `col_idx` 列, 每行只给一次。
    ///
    /// * 最新版本在写缓冲里的活行: 以 (key, 值) 交给 `visit_buffered`;
    /// * 其余的活行: 段里的最新版本（key 升序、每个 key 只取最新版本、墓碑跳过, 见
    ///   [`KeyOrderCursor`]）, 以 (段序号, 段内行号) 交给 `visit_segment` —— 调用方自己解码
    ///   那一列, 一段解一次;
    /// * 写缓冲里有新版本、或者有墓碑的 key, 段里的旧版本不再出现。
    ///
    /// 调用方先拿着 [`Self::flush_lock`], 再取 `segs` 快照, 再调这里 —— 期间 flush 和合并
    /// 都进不来。缓冲先读: 之后才追加进缓冲的行这一轮看不到, 它在段里的旧版本照常算数,
    /// 相当于读取开始那一刻的表 —— 同一行不会新旧两个版本都出现。`visit_buffered` 是在
    /// 拿着写缓冲锁的时候调的, 它里面不能再碰这个 store。
    ///
    /// 逐段扫"每个版本"是不对的: checkpoint 只合并尾巴之后, 表里长期是"底 + 尾巴", 改过的
    /// 行在底里留着旧版本、删掉的行在底里留着旧行（此前查询和 checkpoint 都会把表并成
    /// 一段, 这个差别只在两次合并之间看得见）。
    pub(crate) fn for_each_live_row_of_column(
        &self,
        segs: &[Arc<Segment>],
        col_idx: usize,
        visit_segment: &mut dyn FnMut(usize, usize),
        visit_buffered: &mut dyn FnMut(u64, &Value),
    ) {
        let Some(ct) = self.col_types.load().get(col_idx).cloned() else {
            return;
        };
        let in_buffer: std::collections::HashSet<u64>;
        {
            let buf = self.write_buf.lock();
            let n = buf.num_rows;
            // 每个 key 的最新一条（与 `get` / `buffered_column_values` 同一条规则）
            let mut latest: HashMap<u64, Option<usize>> = HashMap::with_capacity(n);
            for i in (0..n).rev() {
                let key = buf.keys.get(i).copied().unwrap_or(0);
                if let std::collections::hash_map::Entry::Vacant(e) = latest.entry(key) {
                    let deleted = buf.deleted.get(i).copied().unwrap_or(false);
                    e.insert(if deleted { None } else { Some(i) });
                }
            }
            in_buffer = latest.keys().copied().collect();
            let mut live: Vec<(u64, usize)> = latest
                .into_iter()
                .filter_map(|(key, i)| i.map(|i| (key, i)))
                .collect();
            live.sort_unstable();
            for (key, i) in live {
                visit_buffered(key, &decode_buffered_value(&buf, col_idx, i, &ct));
            }
        }
        let mut cursor = KeyOrderCursor::new(segs);
        while let Some((s, i)) = cursor.next_position(segs) {
            if !in_buffer.is_empty() && in_buffer.contains(&segs[s].sst.row_map.key(i)) {
                continue;
            }
            visit_segment(s, i);
        }
    }

    /// 📐 Positions of the rows whose TEXT column equals `target`, in
    /// ascending key order (newest version of each key only), stopping
    /// after `limit` hits.
    /// (`scan_row_indices_eq` returns the NEWEST hits first — the right shape
    /// for a top-k sort key, the wrong one for a plain `… LIMIT n` page.)
    pub fn scan_row_indices_eq_doc_order(
        &self,
        filter_col: usize,
        target: &[u8],
        limit: usize,
    ) -> Option<Vec<(usize, usize)>> {
        let segs = self.segments_snapshot();
        let mut cur: Option<(usize, Option<crate::storage::lsm::columnar::TextSegment>)> = None;
        Some(self.select_doc_order_positions(&segs, limit, &mut |s, i| {
            let seg = &segs[s];
            if cur.as_ref().is_none_or(|(cs, _)| *cs != s) {
                cur = Some((s, seg.read_text_cached(filter_col)));
            }
            if seg.sst.row_map.is_deleted(i) {
                return false;
            }
            cur.as_ref()
                .and_then(|(_, t)| t.as_ref())
                .and_then(|t| if t.is_null(i) { None } else { t.get_str(i) })
                .is_some_and(|v| v.as_bytes() == target)
        }))
    }

    pub fn scan_text_filtered_limit(
        &self,
        filter_col: usize,
        project_cols: &[usize],
        str_predicate: &dyn Fn(Option<&str>) -> bool,
        limit: usize,
    ) -> Vec<(u64, Vec<Value>)> {
        let col_types = self.col_types.load();
        let cap = if limit == usize::MAX { 65536 } else { limit };
        let mut result: Vec<(u64, Vec<Value>)> = Vec::with_capacity(cap.min(65536));
        let segs = self.segments_snapshot();
        let single_seg = segs.len() <= 1;
        // 🚀 直通: 单段，或各段 key 区间不重叠 —— 无需归并、无中间缓冲。
        let direct = single_seg || self.key_ranges_disjoint(&segs);

        // 🚀 直通（单段，或各段 key 区间不重叠）: 逐段顺序扫 0..n，取满即停
        // —— 无归并、无去重集合。其余情形: 行位置先由选择器选定（key 序 +
        // newest-wins + 取满即停，见 select_doc_order_positions），这里只
        // 解码被选中的行。
        let selected: Vec<(usize, usize)> = if direct {
            Vec::new()
        } else {
            let mut cur: Option<(usize, Option<crate::storage::lsm::columnar::TextSegment>)> = None;
            self.select_doc_order_positions(&segs, limit, &mut |s, i| {
                let seg = &segs[s];
                if cur.as_ref().is_none_or(|(cs, _)| *cs != s) {
                    cur = Some((s, seg.sst.read_text(filter_col).ok()));
                }
                if seg.sst.row_map.is_deleted(i) {
                    return false;
                }
                let fval = cur.as_ref().and_then(|(_, t)| t.as_ref()).and_then(|t| {
                    if t.is_null(i) {
                        None
                    } else {
                        t.get_str(i)
                    }
                });
                str_predicate(fval)
            })
        };
        // 📐 key 序下各段的位置是交错的: 结果按输出槽位装配 —— 选中的位置
        // 先按段分组（段内仍按行号升序），各段只解码自己那几行，最后按
        // 槽位拼回。
        let mut slots: Vec<(u64, Vec<Value>)> = vec![(0, Vec::new()); selected.len()];
        let mut by_seg: Vec<Vec<(usize, usize)>> = vec![Vec::new(); segs.len()];
        for (slot, &(s, i)) in selected.iter().enumerate() {
            by_seg[s].push((slot, i));
        }
        'outer: for (seg_idx, seg) in segs.iter().enumerate() {
            // 本段没有被选中的行（通常是更新的段）: 整段跳过，连投影列
            // 都不预读。
            let picks: Option<&Vec<(usize, usize)>> = if direct {
                None
            } else {
                let p = &by_seg[seg_idx];
                if p.is_empty() {
                    continue;
                }
                Some(p)
            };
            let n = seg.sst.num_rows;
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }

            // Filter column: read text segment once, predicate gets &str directly.
            let ftext = seg.sst.read_text(filter_col).ok();

            // Pre-read output columns (same segment, one-time cost per column).
            // This is O(cols) not O(rows) — much faster than per-row lazy decode.
            let pfixed: Vec<Option<crate::storage::lsm::columnar::FixedSegment>> = project_cols
                .iter()
                .map(|&pc| {
                    if pc < seg.sst.column_tags.len() && seg.sst.column_tags[pc].is_fixed() {
                        seg.sst.read_fixed_i64_lenient(pc).ok()
                    } else {
                        None
                    }
                })
                .collect();
            let ptext_cols: Vec<Option<crate::storage::lsm::columnar::TextSegment>> = project_cols
                .iter()
                .map(|&pc| {
                    if pc < seg.sst.column_tags.len()
                        && !seg.sst.column_tags[pc].is_fixed()
                        && !matches!(
                            seg.sst.column_tags[pc],
                            crate::storage::lsm::columnar::ColumnTypeTag::Spatial
                        )
                    {
                        seg.sst.read_text(pc).ok()
                    } else {
                        None
                    }
                })
                .collect();

            // 🔑 Pre-read VECTOR (Tensor) columns so projected vector values
            // decode as Value::Vector instead of Null. Needed by ORDER BY
            // emb <-> ? on a text-filtered table (`WHERE cat='even' ORDER BY
            // emb <-> [...]`) — the sort key is computed from the projected
            // row. Same key-alignment walk as scan_projected_filtered_limit.
            let pvector: Vec<Vec<Option<Vec<f32>>>> = project_cols
                .iter()
                .map(|&pc| {
                    if pc < seg.sst.column_tags.len()
                        && matches!(
                            seg.sst.column_tags[pc],
                            crate::storage::lsm::columnar::ColumnTypeTag::Vector
                        )
                    {
                        let decoded = seg.sst.read_vectors(pc).unwrap_or_default();
                        seg.sst.scatter_by_row_id(&decoded)
                    } else {
                        Vec::new()
                    }
                })
                .collect();

            // 🔴 Spatial 列同样要预解码。此前这个分支把 GEOMETRY 一律投影成
            // NULL —— `SELECT id, loc FROM t WHERE name = '…'` / `… LIKE 'x%'`
            // （等值文本过滤的路径）读出的几何体全是 NULL，而带 ORDER BY …
            // LIMIT 的同一查询走了别的解码器，看起来正常。
            let pspatial: Vec<Vec<Option<crate::types::Geometry>>> = project_cols
                .iter()
                .map(|&pc| {
                    if pc < seg.sst.column_tags.len()
                        && matches!(
                            seg.sst.column_tags[pc],
                            crate::storage::lsm::columnar::ColumnTypeTag::Spatial
                        )
                    {
                        let decoded = seg.sst.read_spatial(pc).unwrap_or_default();
                        seg.sst.scatter_by_row_id(&decoded)
                    } else {
                        Vec::new()
                    }
                })
                .collect();

            // Inner row-processing macro — shared between natural & sorted order.
            macro_rules! process_row {
                ($slot:expr, $i:expr) => {{
                    let i = $i;
                    let key = seg.sst.row_map.key(i);
                    if seg.sst.row_map.is_deleted(i) {
                        continue;
                    }

                    // Filter: pass raw &str to predicate (zero Value allocation).
                    let fval =
                        ftext
                            .as_ref()
                            .and_then(|t| if t.is_null(i) { None } else { t.get_str(i) });
                    if direct && !str_predicate(fval) {
                        continue;
                    }

                    // Decode output columns from pre-read segments (O(1) per row).
                    let mut row = Vec::with_capacity(project_cols.len());
                    for (pi, &pc) in project_cols.iter().enumerate() {
                        let v = if pc < col_types.len() {
                            if matches!(col_types[pc], ColumnType::Spatial) {
                                pspatial
                                    .get(pi)
                                    .and_then(|p| p.get(i))
                                    .cloned()
                                    .flatten()
                                    .map(|g| Value::Spatial(std::boxed::Box::new(g)))
                            } else if matches!(col_types[pc], ColumnType::Tensor(_)) {
                                // Pre-decoded vector column (pvector above);
                                // Vec::new() for non-vector positions → Null.
                                pvector
                                    .get(pi)
                                    .and_then(|p| p.get(i))
                                    .cloned()
                                    .flatten()
                                    .map(|v| {
                                        Value::Vector(crate::types::ArcVec(std::sync::Arc::from(v)))
                                    })
                            } else if let Some(Some(ref f)) = pfixed.get(pi) {
                                match col_types[pc] {
                                    ColumnType::Integer => f.get_i64(i).map(Value::Integer),
                                    ColumnType::Float => f.get_f64(i).map(Value::Float),
                                    ColumnType::Boolean => f.get_bool(i).map(Value::Bool),
                                    // 🔴 issue #18: Timestamp/Date 落进 `_ => None`
                                    // → 投影成 NULL（等值文本 WHERE + ORDER BY 无
                                    // LIMIT 的路径正是这里; LIMIT 路径走了别的
                                    // 解码器所以"看起来正常"）。与 1584/1644/2400
                                    // 三处的规范解码对齐。
                                    ColumnType::Timestamp => f.get_i64(i).map(|m| {
                                        Value::Timestamp(crate::types::Timestamp::from_micros(m))
                                    }),
                                    ColumnType::Date => f.get_i64(i).map(|d| {
                                        Value::Date(crate::types::Date::from_days(d as i32))
                                    }),
                                    _ => None,
                                }
                            } else if let Some(Some(ref t)) = ptext_cols.get(pi) {
                                // 🔴 BLOB rides the text layout: verbatim bytes.
                                // get_str lossy-NULLs non-UTF-8 data (and typed
                                // the column back as TEXT).
                                if matches!(col_types[pc], ColumnType::Blob) {
                                    t.get_bytes(i).map(|b| {
                                        Value::Blob(crate::types::ArcBytes::new(b.to_vec()))
                                    })
                                } else {
                                    t.get_str(i).map(|s| Value::Text(s.into()))
                                }
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        row.push(v.unwrap_or(Value::Null));
                    }
                    if direct {
                        result.push((key, row));
                        // 🔥 Early exit: stop once we have `limit` matches.
                        if result.len() >= limit {
                            break 'outer;
                        }
                    } else {
                        slots[$slot] = (key, row);
                    }
                }};
            }

            if direct {
                // Natural order — no sort, no dedup. The hot path for SELECTs.
                for i in 0..n {
                    process_row!(0usize, i);
                }
            } else {
                // Multi-segment: only the pre-selected rows (key order,
                // already deduplicated and filtered), tagged with their slot.
                for &(slot, i) in picks.unwrap() {
                    process_row!(slot, i);
                }
            }
        }
        // 按槽位拼回 = key 序。
        result.extend(slots);
        result
    }

    /// 🚀 High-performance scan with an i64 predicate on the filter column.
    /// Avoids constructing a Value for the filter column entirely — the predicate
    /// receives `Option<i64>` directly from FixedSegment::get_i64.
    /// Fast path for `WHERE int_col > N`, `WHERE id = N`, `WHERE ts <= N`.
    pub fn scan_i64_filtered_limit(
        &self,
        filter_col: usize,
        project_cols: &[usize],
        i64_predicate: &dyn Fn(Option<i64>) -> bool,
        limit: usize,
    ) -> Vec<(u64, Vec<Value>)> {
        let col_types = self.col_types.load();
        let cap = if limit == usize::MAX { 65536 } else { limit };
        let mut result: Vec<(u64, Vec<Value>)> = Vec::with_capacity(cap.min(65536));
        let segs = self.segments_snapshot();
        let single_seg = segs.len() <= 1;
        // 🚀 直通: 单段，或各段 key 区间不重叠 —— 无需归并、无中间缓冲。
        let direct = single_seg || self.key_ranges_disjoint(&segs);

        // 🚀 直通（单段，或各段 key 区间不重叠）: 逐段顺序扫 0..n，取满即停
        // —— 无归并、无去重集合。其余情形: 行位置先由选择器选定（key 序 +
        // newest-wins + 取满即停，见 select_doc_order_positions），这里只
        // 解码被选中的行。（0.18.3–0.18.5 的"全量物化再排序"让 30 万行上
        // 的 LIMIT 10 慢了 17×。）
        let filter_is_bool = matches!(col_types.get(filter_col), Some(ColumnType::Boolean));
        let selected: Vec<(usize, usize)> = if direct {
            Vec::new()
        } else {
            let mut cur: Option<(usize, Option<crate::storage::lsm::columnar::FixedSegment>)> =
                None;
            self.select_doc_order_positions(&segs, limit, &mut |s, i| {
                let seg = &segs[s];
                if cur.as_ref().is_none_or(|(cs, _)| *cs != s) {
                    cur = Some((s, seg.sst.read_fixed_i64_lenient(filter_col).ok()));
                }
                if seg.sst.row_map.is_deleted(i) {
                    return false;
                }
                let f = cur.as_ref().and_then(|(_, f)| f.as_ref());
                let fval = if filter_is_bool {
                    f.and_then(|f| f.get_bool(i)).map(|b| if b { 1 } else { 0 })
                } else {
                    f.and_then(|f| f.get_i64(i))
                };
                i64_predicate(fval)
            })
        };
        // 解码结果按段分桶，末尾按段号升序拼接。
        // 📐 key 序下各段的位置是交错的: 结果按输出槽位装配 —— 选中的位置
        // 先按段分组（段内仍按行号升序），各段只解码自己那几行，最后按
        // 槽位拼回。
        let mut slots: Vec<(u64, Vec<Value>)> = vec![(0, Vec::new()); selected.len()];
        let mut by_seg: Vec<Vec<(usize, usize)>> = vec![Vec::new(); segs.len()];
        for (slot, &(s, i)) in selected.iter().enumerate() {
            by_seg[s].push((slot, i));
        }
        'outer: for (seg_idx, seg) in segs.iter().enumerate() {
            // 本段没有被选中的行（通常是更新的段）: 整段跳过，连投影列
            // 都不预读。
            let picks: Option<&Vec<(usize, usize)>> = if direct {
                None
            } else {
                let p = &by_seg[seg_idx];
                if p.is_empty() {
                    continue;
                }
                Some(p)
            };
            let n = seg.sst.num_rows;
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }

            // Filter column: read fixed segment once, predicate gets i64 directly.
            let fcol_fixed = seg.sst.read_fixed_i64_lenient(filter_col).ok();
            // Boolean columns store 1 byte/row — get_i64 would slice 8 bytes and
            // panic. Read via get_bool and widen to 0/1 instead.
            let filter_is_bool = matches!(col_types.get(filter_col), Some(ColumnType::Boolean));

            // Pre-read output columns.
            let pfixed: Vec<Option<crate::storage::lsm::columnar::FixedSegment>> = project_cols
                .iter()
                .map(|&pc| {
                    if pc < seg.sst.column_tags.len() && seg.sst.column_tags[pc].is_fixed() {
                        seg.sst.read_fixed_i64_lenient(pc).ok()
                    } else {
                        None
                    }
                })
                .collect();
            let ptext_cols: Vec<Option<crate::storage::lsm::columnar::TextSegment>> = project_cols
                .iter()
                .map(|&pc| {
                    // 🔖 BLOB rides the text layout — load it here too, else the
                    // emit arm below gets None and decodes the column as NULL
                    // (the v0.13 LENGTH(blob)-under-int-WHERE gap).
                    if pc < seg.sst.column_tags.len()
                        && matches!(
                            seg.sst.column_tags[pc],
                            crate::storage::lsm::columnar::ColumnTypeTag::Text
                                | crate::storage::lsm::columnar::ColumnTypeTag::Blob
                        )
                    {
                        seg.sst.read_text(pc).ok()
                    } else {
                        None
                    }
                })
                .collect();
            let all_fixed_project = project_cols
                .iter()
                .all(|&pc| pc < seg.sst.column_tags.len() && seg.sst.column_tags[pc].is_fixed());

            let has_deletions = seg.sst.row_map.has_any_deleted();

            // Inner loop. (输出槽位, 行号): 多段只访问被选中的行。
            let visits: Box<dyn Iterator<Item = (Option<usize>, usize)>> = match picks {
                Some(p) => Box::new(p.iter().map(|&(slot, i)| (Some(slot), i))),
                None => Box::new((0..n).map(|i| (None, i))),
            };

            for (slot, i) in visits {
                let key = seg.sst.row_map.key(i);
                if has_deletions && seg.sst.row_map.is_deleted(i) {
                    continue;
                }

                // 🚀 Filter: get_i64 directly → predicate(Option<i64>)，零 Value 构造。
                let fval = if filter_is_bool {
                    fcol_fixed
                        .as_ref()
                        .and_then(|f| f.get_bool(i).map(|b| if b { 1 } else { 0 }))
                } else {
                    fcol_fixed.as_ref().and_then(|f| f.get_i64(i))
                };
                if direct && !i64_predicate(fval) {
                    continue;
                }

                // Decode output columns for matching row only.
                let mut row = Vec::with_capacity(project_cols.len());
                if all_fixed_project {
                    for (pi, &pc) in project_cols.iter().enumerate() {
                        let v = if let Some(Some(ref f)) = pfixed.get(pi) {
                            match col_types[pc] {
                                ColumnType::Integer => f.get_i64(i).map(Value::Integer),
                                ColumnType::Float => f.get_f64(i).map(Value::Float),
                                ColumnType::Boolean => f.get_bool(i).map(Value::Bool),

                                ColumnType::Date => f
                                    .get_i64(i)
                                    .map(|d| Value::Date(crate::types::Date::from_days(d as i32))),
                                ColumnType::Timestamp => f.get_i64(i).map(|m| {
                                    Value::Timestamp(crate::types::Timestamp::from_micros(m))
                                }),
                                _ => Some(Value::Null),
                            }
                        } else {
                            Some(Value::Null)
                        };
                        row.push(v.unwrap_or(Value::Null));
                    }
                } else {
                    for (pi, &pc) in project_cols.iter().enumerate() {
                        let v = if pc < col_types.len() {
                            match (&pfixed.get(pi), &ptext_cols.get(pi), &col_types[pc]) {
                                (Some(Some(f)), _, ColumnType::Integer) => {
                                    f.get_i64(i).map(Value::Integer)
                                }
                                (Some(Some(f)), _, ColumnType::Float) => {
                                    f.get_f64(i).map(Value::Float)
                                }
                                (Some(Some(f)), _, ColumnType::Boolean) => {
                                    f.get_bool(i).map(Value::Bool)
                                }
                                (Some(Some(f)), _, ColumnType::Date) => f
                                    .get_i64(i)
                                    .map(|m| Value::Date(crate::types::Date::from_days(m as i32))),
                                (Some(Some(f)), _, ColumnType::Timestamp) => {
                                    f.get_i64(i).map(|m| {
                                        Value::Timestamp(crate::types::Timestamp::from_micros(m))
                                    })
                                }
                                (_, Some(Some(t)), ColumnType::Text) => {
                                    t.get_str(i).map(|s| Value::Text(s.into()))
                                }
                                // 🔖 BLOB rides the text layout — verbatim bytes.
                                // Missing here → every WHERE int_col <op> N query
                                // projected/evaluated blob columns as NULL (the
                                // v0.13 known gap: LENGTH(blob) under an int
                                // WHERE returned NULL).
                                (_, Some(Some(t)), ColumnType::Blob) => t
                                    .get_bytes(i)
                                    .map(|b| Value::Blob(crate::types::ArcBytes::new(b.to_vec()))),
                                // Vector / Spatial were decoded as text → NULL:
                                // `WHERE id > 0` never returned an embedding.
                                (_, _, ColumnType::Tensor(_)) | (_, _, ColumnType::Spatial) => {
                                    Some(seg.read_var_value_at(pc, i))
                                }
                                _ => Some(Value::Null),
                            }
                        } else {
                            Some(Value::Null)
                        };
                        row.push(v.unwrap_or(Value::Null));
                    }
                }
                if direct {
                    result.push((key, row));
                    if result.len() >= limit {
                        break 'outer;
                    }
                } else {
                    // 被选中的行: 谓词与去重已在选择器里完成，直接写回槽位。
                    slots[slot.expect("selected row has an output slot")] = (key, row);
                }
            }
        }
        // 按槽位拼回 = key 序。
        result.extend(slots);
        result
    }

    /// Rows sitting in the write buffer (not yet flushed to a segment).
    pub fn buffered_rows(&self) -> u64 {
        self.buffered_count.load(Ordering::Relaxed)
    }

    pub fn segment_count(&self) -> usize {
        self.segs().len()
    }

    /// 🚀 Combined scan + row build for text-equality WHERE queries.
    /// Reads the filter column, applies equality, AND builds output rows
    /// in a single pass — no intermediate indices Vec, no SelectColumnar.
    /// ~15% faster than scan_row_indices + materialize for WHERE col='val'.
    pub fn scan_text_eq_build(
        &self,
        filter_col: usize,
        filter_val: &str,
        project_cols: &[usize],
        col_types: &[ColumnType],
        limit: usize,
    ) -> Option<Vec<Vec<Value>>> {
        let segs = self.segments_snapshot();
        if segs.len() != 1 {
            return None;
        }
        let seg = &segs[0];
        let n = seg.sst.num_rows;
        let ftext = seg.sst.read_text(filter_col).ok()?;

        // Pre-read output columns.
        let ncols = project_cols.len();
        let fixed_cols: Vec<Option<crate::storage::lsm::columnar::FixedSegment>> = project_cols
            .iter()
            .map(|&pc| {
                if pc < seg.sst.column_tags.len() && seg.sst.column_tags[pc].is_fixed() {
                    seg.sst.read_fixed_i64_lenient(pc).ok()
                } else {
                    None
                }
            })
            .collect();
        let text_cols: Vec<Option<crate::storage::lsm::columnar::TextSegment>> = project_cols
            .iter()
            .map(|&pc| {
                if pc < seg.sst.column_tags.len()
                    && matches!(
                        seg.sst.column_tags[pc],
                        crate::storage::lsm::columnar::ColumnTypeTag::Text
                    )
                {
                    seg.sst.read_text(pc).ok()
                } else {
                    None
                }
            })
            .collect();

        // String pool for text output columns.
        let mut str_pool: std::collections::HashMap<&str, std::sync::Arc<str>> =
            std::collections::HashMap::with_capacity(64);

        let has_nulls = ftext.has_any_null();
        let has_deletions = seg.sst.row_map.has_any_deleted();

        let cap = if limit == usize::MAX { n / 2 } else { limit };
        let mut result: Vec<Vec<Value>> = Vec::with_capacity(cap.min(65536));

        // Tight inner loop: scan + filter + build in one pass.
        // Use Vec::with_capacity per row — the buffer reuse pattern doesn't
        // actually work because mem::take leaves a zero-capacity Vec.
        if !has_nulls && !has_deletions {
            for i in 0..n {
                // Inline equality check — avoids closure dispatch.
                let s = ftext.get_str_fast(i);
                if Some(s) == Some(filter_val) {
                    let mut row = Vec::with_capacity(ncols);
                    for (pi, &pc) in project_cols.iter().enumerate() {
                        let v = if let Some(Some(ref f)) = fixed_cols.get(pi) {
                            match col_types.get(pc) {
                                Some(ColumnType::Integer) => f.get_i64(i).map(Value::Integer),
                                Some(ColumnType::Float) => f.get_f64(i).map(Value::Float),
                                Some(ColumnType::Boolean) => f.get_bool(i).map(Value::Bool),
                                _ => None,
                            }
                        } else if let Some(Some(ref t)) = text_cols.get(pi) {
                            t.get_str(i).map(|s| {
                                let arc = str_pool.get(s).cloned().unwrap_or_else(|| {
                                    let a: std::sync::Arc<str> = std::sync::Arc::from(s);
                                    if str_pool.len() < 10000 {
                                        str_pool.insert(s, a.clone());
                                    }
                                    a
                                });
                                Value::Text(ArcString(arc))
                            })
                        } else {
                            // Vector / Spatial (NULL for anything else).
                            Some(seg.read_var_value_at(pc, i))
                        };
                        row.push(v.unwrap_or(Value::Null));
                    }
                    result.push(row);
                    if result.len() >= limit {
                        break;
                    }
                }
            }
        } else {
            // Slow path with null/deletion checks.
            for i in 0..n {
                if has_deletions && seg.sst.row_map.is_deleted(i) {
                    continue;
                }
                let s = if has_nulls {
                    ftext.get_str(i)
                } else {
                    Some(ftext.get_str_fast(i))
                };
                if s != Some(filter_val) {
                    continue;
                }
                let mut row = Vec::with_capacity(ncols);
                for (pi, &pc) in project_cols.iter().enumerate() {
                    let v = if let Some(Some(ref f)) = fixed_cols.get(pi) {
                        match col_types.get(pc) {
                            Some(ColumnType::Integer) => f.get_i64(i).map(Value::Integer),
                            Some(ColumnType::Float) => f.get_f64(i).map(Value::Float),
                            Some(ColumnType::Boolean) => f.get_bool(i).map(Value::Bool),
                            _ => None,
                        }
                    } else if let Some(Some(ref t)) = text_cols.get(pi) {
                        t.get_str(i).map(|s| {
                            let arc = str_pool.get(s).cloned().unwrap_or_else(|| {
                                let a: std::sync::Arc<str> = std::sync::Arc::from(s);
                                if str_pool.len() < 10000 {
                                    str_pool.insert(s, a.clone());
                                }
                                a
                            });
                            Value::Text(ArcString(arc))
                        })
                    } else {
                        // Vector / Spatial (NULL for anything else).
                        Some(seg.read_var_value_at(pc, i))
                    };
                    row.push(v.unwrap_or(Value::Null));
                }
                result.push(row);
                if result.len() >= limit {
                    break;
                }
            }
        }

        Some(result)
    }

    /// Streaming Top-K: read only the sort column, maintain a bounded heap of
    /// (value, key) pairs, return the K winning keys. Avoids materializing all
    /// N rows + sorting — O(N log K) with O(K) memory.
    ///
    /// For ORDER BY amount DESC LIMIT 10: reads only the amount column (1 col),
    /// keeps top 10 in a heap, then the caller fetches only those 10 full rows.
    pub fn topk_keys_by_fixed_col(&self, sort_col: usize, k: usize, ascending: bool) -> Vec<u64> {
        use std::collections::BinaryHeap;

        let segs = self.segments_snapshot();
        let single_seg = segs.len() <= 1;
        let mut seen: Option<std::collections::HashSet<u64>> = if single_seg {
            None
        } else {
            let total_rows: usize = segs.iter().map(|s| s.sst.num_rows).sum();
            Some(std::collections::HashSet::with_capacity(total_rows))
        };

        // Wrap f64 for total ordering (NaN-safe).
        #[derive(Clone)]
        struct OrdF64(f64);
        impl PartialEq for OrdF64 {
            fn eq(&self, o: &Self) -> bool {
                self.0 == o.0
            }
        }
        impl Eq for OrdF64 {}
        impl PartialOrd for OrdF64 {
            fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
                Some(self.cmp(o))
            }
        }
        impl Ord for OrdF64 {
            fn cmp(&self, o: &Self) -> std::cmp::Ordering {
                self.0
                    .partial_cmp(&o.0)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }
        }

        // BinaryHeap is a max-heap. To keep the K LARGEST (descending), we need
        // a min-heap so the smallest is evicted → wrap in Reverse.
        // To keep the K SMALLEST (ascending), we need a max-heap → no Reverse.
        let mut heap: BinaryHeap<(OrdF64, u64)> = BinaryHeap::with_capacity(k + 1);
        for seg in segs.iter().rev() {
            let n = seg.sst.num_rows;
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }
            let fseg = match seg.sst.read_fixed_i64_lenient(sort_col) {
                Ok(f) => f,
                Err(_) => continue,
            };
            for i in 0..n {
                let key = seg.sst.row_map.key(i);
                if let Some(ref mut s) = seen {
                    if !s.insert(key) {
                        continue;
                    }
                }
                if seg.sst.row_map.is_deleted(i) {
                    continue;
                }
                if let Some(v) = fseg
                    .get_f64(i)
                    .or_else(|| fseg.get_i64(i).map(|x| x as f64))
                {
                    let entry = if ascending {
                        (OrdF64(v), key)
                    } else {
                        // For descending: use negated value so max-heap keeps largest.
                        (OrdF64(-v), key)
                    };
                    heap.push(entry);
                    if heap.len() > k {
                        heap.pop();
                    }
                }
            }
        }

        let mut result: Vec<(f64, u64)> = heap
            .into_iter()
            .map(|(of, key)| {
                let v = if ascending { of.0 } else { -of.0 };
                (v, key)
            })
            .collect();
        // Sort by value descending (for DESC) or ascending (for ASC).
        if ascending {
            result.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        } else {
            result.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        }
        result.into_iter().map(|(_, key)| key).collect()
    }

    /// Snapshot of active segments (oldest→newest). Callers iterate directly
    /// for single-column reads (e.g. CREATE INDEX) without full-row decode.
    pub fn segments_snapshot(&self) -> Vec<Arc<Segment>> {
        // 🔴 0.18.8: one atomic load. Only when some segment file was found
        // damaged anywhere since the last look (rare, and then it stays rare)
        // are this table's segments looked at — a segment a read found
        // damaged is noted, and one whose keys are damaged is dropped.
        let epoch = crate::storage::lsm::columnar::damage_epoch();
        if epoch != self.damage_seen_epoch.load(Ordering::Acquire) {
            self.refresh_segment_damage();
            self.damage_seen_epoch.store(epoch, Ordering::Release);
        }
        self.segs().iter().cloned().collect()
    }

    /// 🔴 0.18.8: [`Self::segments_snapshot`] without the snapshot — bring
    /// the table's damage bookkeeping up to date. A statement calls it after
    /// reading (see `MoteDB::damage_found_since`).
    pub(crate) fn refresh_damage(&self) {
        let epoch = crate::storage::lsm::columnar::damage_epoch();
        if epoch != self.damage_seen_epoch.load(Ordering::Acquire) {
            self.refresh_segment_damage();
            self.damage_seen_epoch.store(epoch, Ordering::Release);
        }
    }

    /// Release mmap pages + clear col caches to reduce RSS after queries.
    /// Call after batch queries to keep memory low.
    /// Clear column decode caches to reduce heap memory. Does NOT release
    /// mmap pages (MADV_DONTNEED) — keeping them warm makes subsequent queries
    /// fast (no re-faulting). mmap pages count against OS page cache, not heap.
    /// Call after batch queries to release decode-cache heap allocations.
    pub fn release_query_memory(&self) {
        let segs = self.segs();
        for seg in segs.iter() {
            seg.clear_all_caches();
            seg.release_pages();
            seg.sst.advise_dontneed();
        }
    }

    /// Release mmap pages WITHOUT clearing col_cache. Keeps decoded column
    /// data in heap for fast repeated aggregate queries — up to the configured
    /// col_cache byte budget (see `set_col_cache_budget`); beyond it the
    /// decoded caches are dropped so sustained RSS stays flat as data grows.
    pub fn release_pages_only(&self) {
        let segs = self.segs();
        for seg in segs.iter() {
            seg.release_pages();
            seg.sst.advise_dontneed();
        }
        // 🚀 Purge jemalloc arenas so freed heap (from temp Vec<Value> results)
        // is returned to the OS. Without this, RSS stays high after large
        // SELECT * queries even though the data is freed — jemalloc retains
        // arena pages for reuse. Purging bounds RSS after query bursts.
        crate::purge_memory_to_os();
        self.trim_col_cache_to_budget();
    }

    /// Set the total decoded-bytes budget for this table's col_caches.
    /// Values below 1MB are clamped up (a 0 budget would clear caches on
    /// every query, thrashing decodes).
    pub fn set_col_cache_budget(&self, bytes: usize) {
        self.col_cache_budget_bytes
            .store(bytes.max(1024 * 1024), std::sync::atomic::Ordering::Relaxed);
    }

    /// Set the decoded-VECTOR cache budget (see
    /// DEFAULT_VECTOR_COL_CACHE_BUDGET_BYTES). Edge presets shrink this so a
    /// vector top-k cannot balloon RSS past the device's memory ceiling.
    pub fn set_vector_cache_budget(&self, bytes: usize) {
        self.vector_cache_budget_bytes
            .store(bytes.max(1024 * 1024), std::sync::atomic::Ordering::Relaxed);
    }

    /// Current col_cache budget in bytes.
    pub fn col_cache_budget(&self) -> usize {
        self.col_cache_budget_bytes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Current decoded-VECTOR cache budget in bytes (separate from the general
    /// col_cache budget — see DEFAULT_VECTOR_COL_CACHE_BUDGET_BYTES).
    pub fn vector_cache_budget(&self) -> usize {
        self.vector_cache_budget_bytes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Diagnostic: one line per segment with resident heap bytes.
    #[doc(hidden)]
    pub fn debug_memory_stats(&self) -> String {
        let segs = self.segs();
        let mut out = String::new();
        let mut tot_cache = 0usize;
        let mut tot_fd = 0usize;
        let mut tot_keys = 0usize;
        let mut tot_fence = 0usize;
        let mut tot_rows = 0usize;
        for seg in segs.iter() {
            let (cache, fd, keys, fence) = seg.debug_resident_bytes();
            tot_cache += cache;
            tot_fd += fd;
            tot_keys += keys;
            tot_fence += fence;
            tot_rows += seg.row_count;
        }
        out.push_str(&format!(
            "\n  store: segs={} rows={} colcache={:.1}MB file_data={:.1}MB keys={:.1}MB fence={:.1}KB writebuf=({} rows, {:.1}MB) budget={:.1}MB",
            segs.len(),
            tot_rows,
            tot_cache as f64 / 1048576.0,
            tot_fd as f64 / 1048576.0,
            tot_keys as f64 / 1048576.0,
            tot_fence as f64 / 1024.0,
            self.buffered_count.load(std::sync::atomic::Ordering::Relaxed),
            self.buffered_bytes() as f64 / 1048576.0,
            self.col_cache_budget() as f64 / 1048576.0
        ));
        out
    }

    /// Clear all segment col_caches if their combined decoded bytes exceed
    /// the budget. Returns the number of decoded bytes freed (0 = under
    /// budget, nothing cleared). Cost: one atomic load + N short Mutex locks
    /// (N = segment count), ~ns per segment.
    pub fn trim_col_cache_to_budget(&self) -> usize {
        // Split accounting: decoded VECTOR columns answer vector top-k from
        // RAM (~6ms vs ~80ms streamed) and get their own larger budget;
        // text/fixed decodes are cheap to re-stream and stay under the
        // general budget.
        let general_budget = self.col_cache_budget();
        let vector_budget = self.vector_cache_budget();
        let segs = self.segs();
        let mut vec_total = 0usize;
        let mut other_total = 0usize;
        for seg in segs.iter() {
            let (v, o) = seg.cached_bytes_split();
            vec_total += v;
            other_total += o;
        }
        if vec_total <= vector_budget && other_total <= general_budget {
            return 0;
        }
        for seg in segs.iter() {
            seg.clear_cache();
        }
        vec_total + other_total
    }

    /// Clear segment col_cache WITHOUT releasing mmap pages. Use this between
    /// queries to prevent decoded column data from accumulating, while keeping
    /// mmap pages resident for fast point queries.
    pub fn clear_cache(&self) {
        let segs = self.segs();
        for seg in segs.iter() {
            seg.clear_all_caches();
        }
    }

    /// After flush+compaction to a single segment, return that segment's SSTable
    /// as a shared Arc. Legacy read paths (aggregate, GROUP BY) read
    /// `columnar_sstables: DashMap<String, Arc<ColumnarSSTable>>`; this lets them
    /// observe the same SSTable without cloning (Arc shared). Returns None if
    /// the store has no segments.
    pub fn latest_segment_sst(
        &self,
    ) -> Option<Arc<crate::storage::lsm::columnar::ColumnarSSTable>> {
        self.segs().last().map(|seg| Arc::clone(&seg.sst))
    }

    /// Number of rows currently buffered in memory (not yet flushed to a segment).
    /// Count live (non-deleted, non-duplicated) rows across all segments.
    /// O(total_rows) but zero Value decode — fast for COUNT(*).
    /// Heuristic: does a single (compacted) segment possibly hold multiple
    /// versions of the same key? flush_buffer() runs dedup_keys_newest_wins, so
    /// a freshly-flushed single segment has unique keys. Duplicate keys can
    /// appear only when an UPDATE was buffered and NOT yet flushed/compacted.
    /// Returns false for the common case (no pending UPDATEs), letting the scan
    /// path skip dedup entirely (the v0.5.0 performance fix).
    pub fn may_have_duplicate_keys(&self) -> bool {
        // The write buffer can hold a newer version of an already-segmented key
        // (covered by the buf_n check). On-disk cross-segment overlap happens
        // only after an UPDATE/DELETE of a segmented key (overlap_possible),
        // and is cleared by a full merge. A tiered-compaction steady state of
        // [base, tail] with fresh inserts only needs no dedup.
        let buf_n = self.write_buf.lock().num_rows;
        if buf_n > 0 {
            return true;
        }
        self.segs().len() >= 2
            && self
                .overlap_possible
                .load(std::sync::atomic::Ordering::Acquire)
    }

    /// 🔒 Round-10 consistent aggregate view: [flush → lock write_buf →
    /// snapshot segments → collect the latest buffered row per key].
    ///
    /// The aggregate fast paths (count_filtered / aggregate_filtered /
    /// aggregate_multi_filtered) previously flushed and then scanned ONLY the
    /// segment snapshot — rows committed between their own flush and the
    /// snapshot sit in the write buffer and were silently INVISIBLE to
    /// COUNT/SUM/AVG (a SELECT could miss already-committed rows). Buffered
    /// rows are strictly newer than any segment version of the same key (a
    /// flush drains the whole buffer), so callers fold them FIRST and put
    /// their keys — including tombstones — into the dedup set to suppress
    /// the segment versions.
    ///
    /// `cols` are the column positions the caller needs decoded (filter +
    /// aggregate columns). Rows are decoded under the lock: after the entry
    /// flush the buffer only holds rows appended since, which is small under
    /// OLTP (bulk writers flush before querying anyway).
    fn consistent_agg_view(
        &self,
        cols: &[usize],
    ) -> (Arc<Vec<Arc<Segment>>>, Vec<(u64, bool, Vec<Value>)>) {
        let _ = self.flush_buffer();
        let col_types = self.col_types.load();
        let buf = self.write_buf.lock();
        let segs = self.segs();
        // Latest occurrence per key (rows are in append order, so the last
        // index wins — same newest-wins rule as get()).
        let mut latest: std::collections::HashMap<u64, usize> =
            std::collections::HashMap::with_capacity(buf.num_rows);
        for i in 0..buf.num_rows {
            latest.insert(buf.keys[i], i);
        }
        let mut rows: Vec<(u64, bool, Vec<Value>)> = Vec::with_capacity(latest.len());
        for (key, i) in latest {
            let deleted = buf.deleted[i];
            let vals: Vec<Value> = cols
                .iter()
                .map(|&c| {
                    if c < buf.column_buffers.len() && c < col_types.len() {
                        decode_buffered_value(&buf, c, i, &col_types[c])
                    } else {
                        Value::Null
                    }
                })
                .collect();
            rows.push((key, deleted, vals));
        }
        (segs, rows)
    }

    /// Value-level predicate for buffered rows in the aggregate fast paths
    /// (round-10). The buffered cell is viewed exactly like a segment cell of
    /// its column kind and goes through the same `cell_*_matches` functions —
    /// one set of rules for both sides.
    ///
    /// 🔴 It used to carry its own comparison with every number converted to
    /// f64: integers beyond 2^53 lost precision there (`big = 2^53 + 1`
    /// matched the 2^53 row) while the segment side compared them exactly, so
    /// a row's fate depended on whether it was still in the write buffer.
    fn buf_value_matches(
        v: Option<&Value>,
        op: &crate::sql::ast::BinaryOperator,
        target: &Value,
    ) -> bool {
        let Some(v) = v else {
            return false;
        };
        let ft = FilterTarget::new(target);
        match v {
            Value::Null => false,
            Value::Integer(i) => cell_i64_matches(Some(*i), op, &ft),
            Value::Timestamp(ts) => cell_i64_matches(Some(ts.as_micros()), op, &ft),
            Value::Date(d) => cell_i64_matches(Some(d.days() as i64), op, &ft),
            Value::Float(f) => cell_f64_matches(Some(*f), op, &ft),
            Value::Bool(b) => cell_bool_matches(Some(*b), op, &ft),
            Value::Text(s) => text_value_matches(Some(s.as_str()), op, &ft),
            Value::Blob(b) => bytes_value_matches(Some(b.as_slice()), op, &ft),
            _ => ft.incomparable(true, op),
        }
    }

    /// i64 fold shared by the Integer/Timestamp/Date arms (checked SUM with
    /// float promotion on overflow — same as the segment side).
    fn fold_i64(result: &mut AggregateResult, n: i64) {
        result.count += 1;
        if result.has_float {
            result.float_sum.add(n as f64);
        } else if let Some(s) = result.int_sum.checked_add(n) {
            result.int_sum = s;
        } else {
            result.has_float = true;
            result.float_sum = crate::types::CompSum::from_value(result.int_sum as f64);
            result.float_sum.add(n as f64);
        }
        if result.count == 1 {
            result.min_int = n;
            result.max_int = n;
        } else {
            result.min_int = result.min_int.min(n);
            result.max_int = result.max_int.max(n);
        }
    }

    /// Fold one decoded aggregate Value into an AggregateResult (round-10
    /// buffered-row path). Mirrors the segment-side typed folds: SUM overflow
    /// promotes to the compensated float accumulator; NULL counts toward
    /// null_count (COUNT(col) counts non-NULL only).
    fn fold_value_into_agg(result: &mut AggregateResult, v: Option<&Value>) {
        match v {
            Some(Value::Integer(n)) => {
                result.count += 1;
                if result.has_float {
                    result.float_sum.add(*n as f64);
                } else if let Some(s) = result.int_sum.checked_add(*n) {
                    result.int_sum = s;
                } else {
                    result.has_float = true;
                    result.float_sum = crate::types::CompSum::from_value(result.int_sum as f64);
                    result.float_sum.add(*n as f64);
                }
                if result.count == 1 {
                    result.min_int = *n;
                    result.max_int = *n;
                } else {
                    result.min_int = result.min_int.min(*n);
                    result.max_int = result.max_int.max(*n);
                }
            }
            Some(Value::Float(f)) => {
                result.count += 1;
                result.float_sum.add(*f);
                result.has_float = true;
                if result.count == 1 {
                    result.min_float = *f;
                    result.max_float = *f;
                } else {
                    result.min_float = result.min_float.min(*f);
                    result.max_float = result.max_float.max(*f);
                }
            }
            Some(Value::Bool(b)) => {
                result.count += 1;
                let n = *b as i64;
                if result.count == 1 {
                    result.min_int = n;
                    result.max_int = n;
                } else {
                    result.min_int = result.min_int.min(n);
                    result.max_int = result.max_int.max(n);
                }
            }
            // 🔑 Timestamp folds as micros, Date as days (round-11) — same
            // raw-i64 semantics as the segment-side fixed-column folds.
            Some(Value::Timestamp(ts)) => {
                Self::fold_i64(result, ts.as_micros());
            }
            Some(Value::Date(d)) => {
                Self::fold_i64(result, d.days() as i64);
            }
            Some(Value::Null) | None => {
                result.null_count += 1;
            }
            Some(_) => {
                // Non-numeric non-NULL (text/blob/…) — counted by COUNT(col).
                result.count += 1;
            }
        }
    }

    /// Count rows matching a filter WITHOUT materializing Value objects.
    /// Optimized for COUNT(*) WHERE col = val / col > val / col < val.
    ///
    /// For Integer/Float filter columns, compares raw i64/f64 bits directly.
    /// For Text filter columns, compares &str without ArcString allocation.
    /// This avoids the per-row Value::Text(s.into()) / Value::Integer(v)
    /// allocation that scan_projected_filtered does — the dominant cost for
    /// COUNT WHERE on large tables (was ~1ms for 20K rows).
    pub fn count_filtered(
        &self,
        filter_col: usize,
        op: &crate::sql::ast::BinaryOperator,
        target: &Value,
    ) -> usize {
        // 🔒 Round-10 consistent view: [flush → lock buf → snapshot segs →
        // collect latest buffered rows]. Previously the flush→snapshot gap
        // made rows committed in between invisible to COUNT. Buffered rows
        // are newer than any segment version of the same key → fold them
        // first, and their keys (incl. tombstones) suppress segment versions.
        let (segs, buf_rows) = self.consistent_agg_view(&[filter_col]);
        let need_dedup = self.may_have_duplicate_keys() || !buf_rows.is_empty();
        let mut seen: std::collections::HashSet<u64> = if need_dedup {
            std::collections::HashSet::with_capacity(segs.iter().map(|s| s.sst.num_rows).sum())
        } else {
            std::collections::HashSet::new()
        };

        let col_types = self.col_types.load();
        let target_norm = Self::normalize_filter_target(col_types.get(filter_col), target);
        let target = &target_norm;
        let ft = FilterTarget::new(target);
        let is_eq_filter = matches!(op, BinaryOperator::Eq);

        let mut count = 0usize;
        // 🔒 Round-10: fold buffered rows FIRST (newest per key). Their keys
        // enter `seen` — including tombstones, which suppress the older live
        // segment version of the same key.
        for (key, deleted, vals) in &buf_rows {
            seen.insert(*key);
            if *deleted {
                continue;
            }
            if Self::buf_value_matches(vals.first(), op, target) {
                count += 1;
            }
        }
        for seg in segs.iter().rev() {
            let n = seg.sst.num_rows;
            // 🔑 Only load full keys when dedup is needed (multi-segment).
            // On the fast path (single segment), keys aren't accessed, so
            // skip the 16MB allocation + disk read.
            // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            if need_dedup && seg.sst.load_full_keys().is_err() {
                continue;
            }
            if filter_col >= seg.sst.column_tags.len() {
                continue;
            }
            let tag = seg.sst.column_tags[filter_col];

            // Pre-decode the filter column once per segment.
            let fcol_fixed = if tag.is_fixed() {
                seg.read_fixed_cached(filter_col)
            } else {
                None
            };
            // 🔑 BLOB columns share the Text layout (bytes verbatim); they are
            // read through it and compared as bytes only.
            let fcol_text = if matches!(tag, ColumnTypeTag::Text | ColumnTypeTag::Blob) {
                seg.read_text_cached(filter_col)
            } else {
                None
            };

            let has_deletions = seg.sst.row_map.has_any_deleted();

            // 🚀 Segment-level fast path: text equality with no dedup/deletions.
            // Uses eq_count_matches (batch raw-byte scan) instead of per-row
            // eq_bytes closure dispatch.
            // BLOB columns are excluded: a text literal is incomparable with
            // a BLOB cell (see FilterTarget::incomparable), not equal to the
            // cell that happens to hold the same bytes.
            if is_eq_filter && tag != ColumnTypeTag::Blob && !need_dedup && !has_deletions {
                if let (Some(fcol), Some(text_bytes)) =
                    (fcol_text.as_ref(), ft.s.map(|s| s.as_bytes()))
                {
                    count += fcol.eq_count_matches(text_bytes);
                    continue;
                }
            }

            let order: Vec<usize> = if need_dedup {
                (0..n).rev().collect()
            } else {
                Vec::new()
            };
            let process_row = |i: usize, count: &mut usize| {
                let matches = if let Some(ref f) = fcol_fixed {
                    match tag {
                        ColumnTypeTag::Integer | ColumnTypeTag::Timestamp | ColumnTypeTag::Date => {
                            cell_i64_matches(f.get_i64(i), op, &ft)
                        }
                        ColumnTypeTag::Float => cell_f64_matches(f.get_f64(i), op, &ft),
                        ColumnTypeTag::Bool => cell_bool_matches(f.get_bool(i), op, &ft),
                        _ => false,
                    }
                } else if let Some(ref t) = fcol_text {
                    if tag == ColumnTypeTag::Blob {
                        cell_blob_matches(t, i, op, &ft)
                    } else {
                        cell_text_matches(t, i, op, &ft)
                    }
                } else {
                    false
                };
                if matches {
                    *count += 1;
                }
            };
            if need_dedup {
                for &i in &order {
                    let key = seg.sst.row_map.key(i);
                    if !seen.insert(key) {
                        continue;
                    }
                    if has_deletions && seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    process_row(i, &mut count);
                }
            } else {
                for i in 0..n {
                    if has_deletions && seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    process_row(i, &mut count);
                }
            }
        }
        count
    }

    /// Single-pass aggregate over a filtered column — computes COUNT/SUM/AVG/
    /// MIN/MAX in one scan without materializing Value objects per row.
    /// Returns (count, int_sum, float_sum, has_float, min_int, max_int,
    /// min_float, max_float). The caller picks the relevant fields per aggregate.
    ///
    /// 🔑 PERF: scan_projected_filtered materialized a Vec<Value> per row then
    /// did multi-pass collect()+sum(). This folds directly over raw i64/f64
    /// column bytes — zero per-row allocation, single pass.
    pub fn aggregate_filtered(
        &self,
        filter_col: Option<usize>,
        agg_col: usize,
        op: &crate::sql::ast::BinaryOperator,
        target: &Value,
    ) -> AggregateResult {
        // 🔒 Round-10 consistent view (see consistent_agg_view): buffered rows
        // join the fold; the flush→snapshot gap no longer hides committed rows.
        let view_cols: Vec<usize> = [filter_col.unwrap_or(0), agg_col].to_vec();
        let (segs, buf_rows) = self.consistent_agg_view(&view_cols);
        let col_types = self.col_types.load();
        let need_dedup = self.may_have_duplicate_keys() || !buf_rows.is_empty();
        let mut seen: std::collections::HashSet<u64> = if need_dedup {
            std::collections::HashSet::with_capacity(segs.iter().map(|s| s.sst.num_rows).sum())
        } else {
            std::collections::HashSet::new()
        };
        // Pre-extract filter target for comparison (in the filter column's
        // own representation — see normalize_filter_target).
        let target_norm =
            Self::normalize_filter_target(col_types.get(filter_col.unwrap_or(0)), target);
        let target = &target_norm;
        let ft = FilterTarget::new(target);
        let no_filter = filter_col.is_none();
        let fc = filter_col.unwrap_or(0);

        let mut result = AggregateResult::default();
        // 🔒 Round-10: buffered rows fold FIRST; their keys (incl. tombstones)
        // suppress the segment versions in the loop below.
        for (key, deleted, vals) in &buf_rows {
            seen.insert(*key);
            if *deleted {
                continue;
            }
            let passes = no_filter || Self::buf_value_matches(vals.first(), op, target);
            if !passes {
                continue;
            }
            Self::fold_value_into_agg(&mut result, vals.get(1));
        }
        for seg in segs.iter().rev() {
            let n = seg.sst.num_rows;
            // 🔑 Only load full keys when dedup is needed (multi-segment).
            // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            if need_dedup && seg.sst.load_full_keys().is_err() {
                continue;
            }
            if agg_col >= seg.sst.column_tags.len() {
                continue;
            }
            // Pre-decode filter + aggregate columns once per segment.
            let fcol_fixed = if !no_filter
                && fc < seg.sst.column_tags.len()
                && seg.sst.column_tags[fc].is_fixed()
            {
                seg.read_fixed_cached(fc)
            } else {
                None
            };
            // 🔑 BLOB filter columns share the Text layout (bytes verbatim).
            let fcol_text = if !no_filter
                && fc < seg.sst.column_tags.len()
                && matches!(
                    seg.sst.column_tags[fc],
                    ColumnTypeTag::Text | ColumnTypeTag::Blob
                ) {
                seg.read_text_cached(fc)
            } else {
                None
            };
            let agg_fixed = if seg.sst.column_tags[agg_col].is_fixed() {
                seg.read_fixed_cached(agg_col)
            } else {
                None
            };
            let agg_text = if agg_fixed.is_none()
                && agg_col < seg.sst.column_tags.len()
                && matches!(seg.sst.column_tags[agg_col], ColumnTypeTag::Text)
            {
                seg.read_text_cached(agg_col)
            } else {
                None
            };
            let agg_is_float = matches!(col_types.get(agg_col), Some(ColumnType::Float));

            let has_deletions = seg.sst.row_map.has_any_deleted();
            let process_agg = |i: usize, result: &mut AggregateResult| {
                // Apply filter predicate (zero-alloc, same as count_filtered).
                let passes = if no_filter {
                    true
                } else if let Some(ref f) = fcol_fixed {
                    match seg.sst.column_tags[fc] {
                        ColumnTypeTag::Integer | ColumnTypeTag::Timestamp | ColumnTypeTag::Date => {
                            cell_i64_matches(f.get_i64(i), op, &ft)
                        }
                        ColumnTypeTag::Float => cell_f64_matches(f.get_f64(i), op, &ft),
                        ColumnTypeTag::Bool => cell_bool_matches(f.get_bool(i), op, &ft),
                        _ => false,
                    }
                } else if let Some(ref t) = fcol_text {
                    if seg.sst.column_tags[fc] == ColumnTypeTag::Blob {
                        cell_blob_matches(t, i, op, &ft)
                    } else {
                        cell_text_matches(t, i, op, &ft)
                    }
                } else {
                    false
                };

                if !passes {
                    return;
                }

                // Fold aggregate value directly (no Value construction).
                if let Some(ref af) = agg_fixed {
                    if agg_is_float {
                        match af.get_f64(i) {
                            Some(v) => {
                                result.count += 1;
                                result.float_sum.add(v);
                                result.has_float = true;
                                if result.count == 1 {
                                    result.min_float = v;
                                    result.max_float = v;
                                } else {
                                    result.min_float = result.min_float.min(v);
                                    result.max_float = result.max_float.max(v);
                                }
                            }
                            None => {
                                result.null_count += 1;
                            }
                        }
                    } else {
                        match af.get_i64(i) {
                            Some(v) => {
                                result.count += 1;
                                // 🚨 Use checked_add, not wrapping_add: silent
                                // wraparound on SUM overflow returned wrong
                                // (negative) totals for large i64 columns.
                                // On overflow, promote to float accumulator.
                                if result.has_float {
                                    result.float_sum.add(v as f64);
                                } else if let Some(s) = result.int_sum.checked_add(v) {
                                    result.int_sum = s;
                                } else {
                                    result.has_float = true;
                                    result.float_sum =
                                        crate::types::CompSum::from_value(result.int_sum as f64);
                                    result.float_sum.add(v as f64);
                                }
                                if result.count == 1 {
                                    result.min_int = v;
                                    result.max_int = v;
                                } else {
                                    result.min_int = result.min_int.min(v);
                                    result.max_int = result.max_int.max(v);
                                }
                            }
                            None => {
                                result.null_count += 1;
                            }
                        }
                    }
                } else if let Some(ref at) = agg_text {
                    // Variable-width column (TEXT): COUNT(col) counts non-NULL rows.
                    if at.is_null(i) {
                        result.null_count += 1;
                    } else {
                        result.count += 1;
                    }
                } else {
                    // Unknown agg column — count as non-null.
                    result.count += 1;
                }
            };

            if need_dedup {
                let order: Vec<usize> = (0..n).rev().collect();
                for &i in &order {
                    let key = seg.sst.row_map.key(i);
                    if !seen.insert(key) {
                        continue;
                    }
                    if has_deletions && seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    process_agg(i, &mut result);
                }
            } else {
                // 🚀 Fast path: no-filter + fixed agg column + no deletions.
                // Iterate the raw i64 slice directly — skips per-row
                // get_i64() → slice() → match overhead. For SUM/AVG/MIN/MAX
                // over 2M rows this is 5-10× faster than the closure path.
                if let Some(af) = agg_fixed
                    .as_ref()
                    .filter(|_| no_filter && !has_deletions && agg_col < n)
                {
                    if agg_is_float {
                        // 🚀 Use typed f64 slice for auto-vectorizable iteration.
                        let raw = af.raw_f64_typed_slice();
                        let nulls = af.null_bitmap_bytes();
                        for (i, &v) in raw.iter().enumerate().take(n) {
                            if !nulls.is_empty() && (nulls[i / 8] >> (i % 8)) & 1 != 0 {
                                result.null_count += 1;
                                continue;
                            }
                            result.count += 1;
                            result.float_sum.add(v);
                            result.has_float = true;
                            if result.count == 1 {
                                result.min_float = v;
                                result.max_float = v;
                            } else {
                                result.min_float = result.min_float.min(v);
                                result.max_float = result.max_float.max(v);
                            }
                        }
                    } else {
                        let raw = af.raw_i64_slice();
                        let nulls = af.null_bitmap_bytes();
                        // 🚀 #3: i128 wrapping_add + 独立 min/max 累加器。
                        // checked_add 的溢出分支 + min/max 依赖链阻止自动向量化。
                        // i128 永不溢出（i64 绝对值之和 < 2^127），wrapping_add 可向量化。
                        // 循环后一次性提升到 i64/f64。
                        // has_float + i128 mixing: exact only when the float
                        // came from integer overflow promotion; use total().
                        let mut sum128: i128 = if result.has_float {
                            result.float_sum.total() as i128
                        } else {
                            result.int_sum as i128
                        };
                        let mut local_min = if result.count > 0 {
                            result.min_int
                        } else {
                            i64::MAX
                        };
                        let mut local_max = if result.count > 0 {
                            result.max_int
                        } else {
                            i64::MIN
                        };
                        let mut local_count: i64 = 0;
                        for (i, &v) in raw.iter().enumerate().take(n) {
                            if !nulls.is_empty() && (nulls[i / 8] >> (i % 8)) & 1 != 0 {
                                result.null_count += 1;
                                continue;
                            }
                            local_count += 1;
                            sum128 = sum128.wrapping_add(v as i128);
                            if v < local_min {
                                local_min = v;
                            }
                            if v > local_max {
                                local_max = v;
                            }
                        }
                        result.count += local_count;
                        if local_count > 0 {
                            result.min_int = local_min;
                            result.max_int = local_max;
                        }
                        // 一次性提升：i128 → i64（能放下）或 f64（溢出时）
                        if !result.has_float {
                            if let Ok(s) = i64::try_from(sum128) {
                                result.int_sum = s;
                            } else {
                                result.has_float = true;
                                result.float_sum = crate::types::CompSum::from_value(sum128 as f64);
                            }
                        } else {
                            result.float_sum.add(sum128 as f64);
                        }
                    }
                } else {
                    for i in 0..n {
                        if has_deletions && seg.sst.row_map.is_deleted(i) {
                            continue;
                        }
                        process_agg(i, &mut result);
                    }
                }
            }
        }
        result
    }

    /// Single-pass aggregate over a multi-term AND predicate, folding COUNT /
    /// SUM / AVG / MIN / MAX accumulators directly over raw column bytes.
    ///
    /// This is the multi-predicate generalization of `aggregate_filtered`
    /// (which only accepts one comparison). It exists because the executor's
    /// alternative for `WHERE ts >= a AND ts <= b AND device = 'x'` was to
    /// materialize every row passing the FIRST predicate as
    /// `Vec<(u64, Vec<Value>)>` (String allocs for text, one Vec per row) and
    /// then post-filter — ~180MB retained and 5-25ms on a 100K×384 table,
    /// versus sub-millisecond and zero allocation here.
    ///
    /// Unsupported leaf shapes (spatial/vector columns, missing columns in a
    /// segment) evaluate the predicate as false — the executor only routes
    /// supported column types here and falls back for anything exotic.
    pub fn aggregate_multi_filtered(
        &self,
        comparisons: &[(usize, crate::sql::ast::BinaryOperator, Value)],
        agg_cols: &[usize],
    ) -> MultiAggResult {
        use crate::sql::ast::BinaryOperator;
        // 🔒 Round-10 consistent view (see consistent_agg_view): buffered rows
        // join the fold; the flush→snapshot gap no longer hides committed rows.
        let mut view_cols: Vec<usize> = comparisons.iter().map(|(c, _, _)| *c).collect();
        view_cols.extend_from_slice(agg_cols);
        let (segs, buf_rows) = self.consistent_agg_view(&view_cols);
        let need_dedup = self.may_have_duplicate_keys() || !buf_rows.is_empty();
        let mut seen: std::collections::HashSet<u64> = if need_dedup {
            std::collections::HashSet::with_capacity(segs.iter().map(|s| s.sst.num_rows).sum())
        } else {
            std::collections::HashSet::new()
        };

        // Each predicate's literal, in its filter column's own representation
        // (see normalize_filter_target), split into typed views. The buffered
        // rows below compare against the same normalized literal as the
        // segments.
        let col_types = self.col_types.load();
        let pred_norm: Vec<Value> = comparisons
            .iter()
            .map(|(c, _, t)| Self::normalize_filter_target(col_types.get(*c), t))
            .collect();
        let pred_targets: Vec<FilterTarget<'_>> = pred_norm.iter().map(FilterTarget::new).collect();

        let mut result = MultiAggResult {
            rows: 0,
            per_col: agg_cols
                .iter()
                .map(|_| AggregateResult::default())
                .collect(),
        };

        // 🔒 Round-10: buffered rows fold FIRST (newest per key; their keys —
        // incl. tombstones — suppress segment versions below). vals layout:
        // [comparison cols..., agg cols...].
        for (key, deleted, vals) in &buf_rows {
            seen.insert(*key);
            if *deleted {
                continue;
            }
            let passes = comparisons
                .iter()
                .enumerate()
                .all(|(ci, (_, op, _))| Self::buf_value_matches(vals.get(ci), op, &pred_norm[ci]));
            if !passes {
                continue;
            }
            result.rows += 1;
            for (ai, _) in agg_cols.iter().enumerate() {
                let v = vals.get(comparisons.len() + ai);
                Self::fold_value_into_agg(&mut result.per_col[ai], v);
            }
        }

        for seg in segs.iter().rev() {
            let n = seg.sst.num_rows;
            // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            if need_dedup && seg.sst.load_full_keys().is_err() {
                continue;
            }
            // Decode each DISTINCT predicate column once per segment.
            let mut preds: Vec<(
                usize,
                BinaryOperator,
                Option<FixedSegment>,
                Option<TextSegment>,
            )> = Vec::with_capacity(comparisons.len());
            for (col, op, _) in comparisons.iter() {
                if *col < seg.sst.column_tags.len() {
                    if seg.sst.column_tags[*col].is_fixed() {
                        preds.push((*col, op.clone(), seg.read_fixed_cached(*col), None));
                    } else if matches!(
                        seg.sst.column_tags[*col],
                        ColumnTypeTag::Text | ColumnTypeTag::Blob
                    ) {
                        // 🔑 BLOB columns share the Text layout (bytes verbatim).
                        preds.push((*col, op.clone(), None, seg.read_text_cached(*col)));
                    } else {
                        preds.push((*col, op.clone(), None, None));
                    }
                } else {
                    preds.push((*col, op.clone(), None, None));
                }
            }
            // Decode each aggregate column once per segment. The tag drives
            // the fold: Bool columns are 1 byte wide — get_i64/get_f64 would
            // stride 8 bytes and read past the column.
            let aggs: Vec<(Option<FixedSegment>, Option<TextSegment>, ColumnTypeTag)> = agg_cols
                .iter()
                .map(|&ac| {
                    if ac < seg.sst.column_tags.len() {
                        let tag = seg.sst.column_tags[ac];
                        if tag.is_fixed() {
                            (seg.read_fixed_cached(ac), None, tag)
                        } else if matches!(tag, ColumnTypeTag::Text) {
                            (None, seg.read_text_cached(ac), ColumnTypeTag::Text)
                        } else {
                            (None, None, ColumnTypeTag::Text)
                        }
                    } else {
                        (None, None, ColumnTypeTag::Text)
                    }
                })
                .collect();

            let has_deletions = seg.sst.row_map.has_any_deleted();

            // Evaluate ALL predicates for one row (AND semantics; NULL or
            // unsupported leaves are false — SQL three-valued AND).
            let row_passes = |i: usize| -> bool {
                for (pi, (col, op, fixed, text)) in preds.iter().enumerate() {
                    let pt = &pred_targets[pi];
                    let ok = if let Some(ref f) = fixed {
                        match seg.sst.column_tags[*col] {
                            ColumnTypeTag::Integer
                            | ColumnTypeTag::Timestamp
                            | ColumnTypeTag::Date => cell_i64_matches(f.get_i64(i), op, pt),
                            ColumnTypeTag::Float => cell_f64_matches(f.get_f64(i), op, pt),
                            ColumnTypeTag::Bool => cell_bool_matches(f.get_bool(i), op, pt),
                            _ => false,
                        }
                    } else if let Some(ref t) = text {
                        if seg.sst.column_tags[*col] == ColumnTypeTag::Blob {
                            cell_blob_matches(t, i, op, pt)
                        } else {
                            cell_text_matches(t, i, op, pt)
                        }
                    } else {
                        false
                    };
                    if !ok {
                        return false;
                    }
                }
                true
            };

            let fold_row = |i: usize, result: &mut MultiAggResult| {
                if !row_passes(i) {
                    return;
                }
                result.rows += 1;
                for (ai, (fixed, text, tag)) in aggs.iter().enumerate() {
                    let r = &mut result.per_col[ai];
                    if let Some(ref af) = fixed {
                        match tag {
                            ColumnTypeTag::Float => match af.get_f64(i) {
                                Some(v) => {
                                    r.count += 1;
                                    r.float_sum.add(v);
                                    r.has_float = true;
                                    if r.count == 1 {
                                        r.min_float = v;
                                        r.max_float = v;
                                    } else {
                                        r.min_float = r.min_float.min(v);
                                        r.max_float = r.max_float.max(v);
                                    }
                                }
                                None => r.null_count += 1,
                            },
                            ColumnTypeTag::Integer
                            | ColumnTypeTag::Timestamp
                            | ColumnTypeTag::Date => {
                                match af.get_i64(i) {
                                    Some(v) => {
                                        r.count += 1;
                                        // checked_add with float promotion on
                                        // overflow (same contract as
                                        // aggregate_filtered).
                                        if r.has_float {
                                            r.float_sum.add(v as f64);
                                        } else if let Some(s) = r.int_sum.checked_add(v) {
                                            r.int_sum = s;
                                        } else {
                                            r.has_float = true;
                                            r.float_sum =
                                                crate::types::CompSum::from_value(r.int_sum as f64);
                                            r.float_sum.add(v as f64);
                                        }
                                        if r.count == 1 {
                                            r.min_int = v;
                                            r.max_int = v;
                                        } else {
                                            r.min_int = r.min_int.min(v);
                                            r.max_int = r.max_int.max(v);
                                        }
                                    }
                                    None => r.null_count += 1,
                                }
                            }
                            // Bool: count-only via the 1-byte decoder (an 8-byte
                            // stride would read past the column).
                            _ => match af.get_bool(i) {
                                Some(_) => r.count += 1,
                                None => r.null_count += 1,
                            },
                        }
                    } else if let Some(ref at) = text {
                        if at.is_null(i) {
                            r.null_count += 1;
                        } else {
                            r.count += 1;
                        }
                    } else {
                        // Column absent from this segment (ALTER ADD) or an
                        // unsupported tag: value is NULL for these rows.
                        r.null_count += 1;
                    }
                }
            };

            if need_dedup {
                for i in (0..n).rev() {
                    let key = seg.sst.row_map.key(i);
                    if !seen.insert(key) {
                        continue;
                    }
                    if has_deletions && seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    fold_row(i, &mut result);
                }
            } else {
                for i in 0..n {
                    if has_deletions && seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    fold_row(i, &mut result);
                }
            }
        }
        result
    }

    pub fn count_live_rows(&self) -> usize {
        // Fast path: single segment, no buffer, no deletions → just return num_rows.
        // This covers the common case (fresh insert, no UPDATE/DELETE history).
        let buf = self.write_buf.lock();
        let buf_count = buf.num_rows;
        let segs = self.segs();
        if segs.len() == 1 && buf_count == 0 {
            let seg = &segs[0];
            if !seg.sst.row_map.has_any_deleted() {
                return seg.sst.num_rows;
            }
            // Single segment with deletions: count non-deleted rows directly
            // (O(n) scan of the row_map, no HashMap allocation).
            let mut count = 0usize;
            for i in 0..seg.sst.num_rows {
                if !seg.sst.row_map.is_deleted(i) {
                    count += 1;
                }
            }
            return count;
        }
        drop(buf);

        // Slow path: multi-segment with UPDATE/DELETE history.
        // Newest-version-wins across buffer + segments.
        let mut liveness: std::collections::HashMap<u64, bool> = {
            let buf = self.write_buf.lock();
            buf.latest_entries().into_iter().collect()
        };
        // Newest-version-wins: iterate segments newest→oldest.
        for seg in segs.iter().rev() {
            if seg.sst.load_full_keys().is_err() {
                // 🔴 0.18.8: 键读不出来的段, 它的行不交出去 —— nor counted.
                // Said as it happens, so that the segment being taken out of
                // the table while this count runs cannot take rows off the
                // counter that the counter never held (`drop_segment`). Ids
                // are never handed out again, so the note may simply stay.
                self.uncounted_segments.lock().insert(seg.id);
                continue;
            }
            for i in (0..seg.sst.num_rows).rev() {
                let key = seg.sst.row_map.key(i);
                if liveness.contains_key(&key) {
                    continue;
                }
                liveness.insert(key, seg.sst.row_map.is_deleted(i));
            }
        }
        liveness.values().filter(|&&deleted| !deleted).count()
    }

    /// Group-by scan: iterate the group column directly (TextSegment), returning
    /// Count + Sum with a text filter: iterate filter col (TextSegment) + sum col
    /// (FixedSegment) directly. Returns (count, sum). Zero Vec<Value> allocation.
    /// Optimized for SELECT COUNT(*), SUM(col) WHERE text_col = 'val'.
    pub fn count_sum_text_filter(
        &self,
        filter_col: usize,
        filter_val: &str,
        sum_col: usize,
    ) -> (i64, f64) {
        let segs = self.segments_snapshot();
        let single_seg = segs.len() <= 1;
        let mut seen: Option<std::collections::HashSet<u64>> = if single_seg {
            None
        } else {
            Some(std::collections::HashSet::new())
        };
        let mut count = 0i64;
        let mut sum = 0.0f64;
        for seg in segs.iter().rev() {
            let n = seg.sst.num_rows;
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }
            let ftext = seg.sst.read_text(filter_col).ok();
            let fsum = seg.sst.read_fixed_i64_lenient(sum_col).ok();
            if let Some(tseg) = ftext.as_ref() {
                for i in 0..n {
                    let key = seg.sst.row_map.key(i);
                    if let Some(ref mut s) = seen {
                        if !s.insert(key) {
                            continue;
                        }
                    }
                    if seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    if tseg.get_str(i) == Some(filter_val) {
                        count += 1;
                        if let Some(ref f) = fsum {
                            if let Some(v) = f.get_f64(i) {
                                sum += v;
                            } else if let Some(v) = f.get_i64(i) {
                                sum += v as f64;
                            }
                        }
                    }
                }
            }
        }
        (count, sum)
    }

    /// Count + Min + Max with a text filter. Returns (count, min, max).
    pub fn count_min_max_text_filter(
        &self,
        filter_col: usize,
        filter_val: &str,
        agg_col: usize,
    ) -> (i64, f64, f64) {
        let segs = self.segments_snapshot();
        let single_seg = segs.len() <= 1;
        let mut seen: Option<std::collections::HashSet<u64>> = if single_seg {
            None
        } else {
            Some(std::collections::HashSet::new())
        };
        let mut count = 0i64;
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for seg in segs.iter().rev() {
            let n = seg.sst.num_rows;
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }
            let ftext = seg.sst.read_text(filter_col).ok();
            let fagg = seg.sst.read_fixed_i64_lenient(agg_col).ok();
            if let Some(tseg) = ftext.as_ref() {
                for i in 0..n {
                    let key = seg.sst.row_map.key(i);
                    if let Some(ref mut s) = seen {
                        if !s.insert(key) {
                            continue;
                        }
                    }
                    if seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    if tseg.get_str(i) == Some(filter_val) {
                        count += 1;
                        if let Some(ref f) = fagg {
                            let v = f
                                .get_f64(i)
                                .unwrap_or_else(|| f.get_i64(i).map(|i| i as f64).unwrap_or(0.0));
                            min = min.min(v);
                            max = max.max(v);
                        }
                    }
                }
            }
        }
        (count, min.max(f64::NEG_INFINITY), max.min(f64::INFINITY))
    }

    /// Combined COUNT + SUM + MIN + MAX with a text filter in a SINGLE pass.
    /// Returns (count, sum, min, max). Replaces the old 2-scan approach
    /// (count_min_max_text_filter + count_sum_text_filter) which doubled latency.
    /// COUNT + SUM + MIN + MAX over an aggregate column, filtered by
    /// `filter_col = filter_val` (a TEXT equality). Returns
    /// `(count, sum, min, max)` where sum/min/max are accumulated in **i64**
    /// for integer aggregate columns and **f64** for float columns, depending
    /// on `agg_type`.
    ///
    /// For an empty result set (count == 0), `min_i/max_i/min_f/max_f` are
    /// returned as their sentinels so the caller can distinguish "empty" from
    /// "real zero" (callers map empty → NULL).
    pub fn count_sum_min_max_text_filter(
        &self,
        filter_col: usize,
        filter_val: &str,
        agg_col: usize,
        agg_type: ColumnType,
    ) -> AggStats {
        let segs = self.segments_snapshot();
        let single_seg = segs.len() <= 1;
        let mut seen: Option<std::collections::HashSet<u64>> = if single_seg {
            None
        } else {
            Some(std::collections::HashSet::new())
        };
        let is_int = matches!(agg_type, ColumnType::Integer);
        // 🔑 Flush buffered writes so they're visible to this scan (matches
        // aggregate_filtered; without it, unflushed INSERTs were invisible).
        let _ = self.flush_buffer();
        let mut count = 0i64;
        let mut null_count = 0i64;
        let mut sum_i = 0i64;
        let mut min_i = i64::MAX;
        let mut max_i = i64::MIN;
        let mut sum_f = crate::types::CompSum::default();
        let mut min_f = f64::INFINITY;
        let mut max_f = f64::NEG_INFINITY;
        for seg in segs.iter().rev() {
            let n = seg.sst.num_rows;
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }
            let ftext = seg.sst.read_text(filter_col).ok();
            let fagg = seg.sst.read_fixed_i64_lenient(agg_col).ok();
            if let Some(tseg) = ftext.as_ref() {
                for i in 0..n {
                    let key = seg.sst.row_map.key(i);
                    if let Some(ref mut s) = seen {
                        if !s.insert(key) {
                            continue;
                        }
                    }
                    if seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    if tseg.get_str(i) == Some(filter_val) {
                        // 🔑 count tracks NON-NULL aggregate values (COUNT(col)
                        // semantics; it previously counted every matching row,
                        // inflating COUNT(col) and AVG denominators when the
                        // agg column held NULLs). COUNT(*) = count + null_count.
                        let mut folded = false;
                        if let Some(ref f) = fagg {
                            if is_int {
                                // 🔑 Integer column: read as i64. Previously
                                // this called get_f64 first, reinterpreting the
                                // integer's bytes as a garbage float.
                                if let Some(v) = f.get_i64(i) {
                                    count += 1;
                                    folded = true;
                                    sum_i = sum_i.saturating_add(v);
                                    if v < min_i {
                                        min_i = v;
                                    }
                                    if v > max_i {
                                        max_i = v;
                                    }
                                }
                            } else if let Some(v) = f.get_f64(i) {
                                count += 1;
                                folded = true;
                                sum_f.add(v);
                                if v < min_f {
                                    min_f = v;
                                }
                                if v > max_f {
                                    max_f = v;
                                }
                            }
                        }
                        if !folded {
                            null_count += 1;
                        }
                    }
                }
            }
        }
        AggStats {
            count,
            null_count,
            is_int,
            sum_i,
            min_i,
            max_i,
            sum_f,
            min_f,
            max_f,
        }
    }

    /// Find the row indices of the top-K rows by a single fixed (numeric)
    /// column, without materializing any Vec<Value> rows. Returns
    /// (segment_index, local_row_idx) pairs for the K rows with the largest
    /// (descending) or smallest (ascending) values.
    ///
    /// This is the key optimization for `ORDER BY col LIMIT K`: instead of
    /// building 300K projected rows and sorting them (the old path, ~10ms), it
    /// scans just one column keeping a bounded min/max-heap of size K — O(N)
    /// with O(K) memory and zero per-row allocation (~1ms for K=10 on 300K).
    /// Decode specific rows by their (segment_index, row_index) for the given
    /// output columns. Used by ORDER BY LIMIT top-K: find the K row indices via
    /// top_k_row_indices_typed (scans only the sort column), then decode the
    /// output columns for just those K rows — not all N.
    /// 🔑 Batch-decodes each output column ONCE per segment (not per row),
    /// avoiding K× redundant column segment decompressions.
    pub fn decode_rows_at(
        &self,
        indices: &[(usize, usize)],
        out_cols: &[usize],
    ) -> Vec<Vec<Value>> {
        if indices.is_empty() {
            return Vec::new();
        }
        let col_types = self.col_types.load();
        let segs = self.segments_snapshot();
        let mut result: Vec<Vec<Value>> = Vec::with_capacity(indices.len());
        // 🔑 Pre-decode each output column ONCE per segment (not per row).
        // Previously this was inside the per-row loop causing O(N×K) re-decode.
        // Now: decode at most |out_cols| × |segments| times regardless of K.
        use std::collections::HashMap;
        let mut pre_fixed: HashMap<(usize, usize), crate::storage::lsm::columnar::FixedSegment> =
            HashMap::new();
        let mut pre_text: HashMap<(usize, usize), crate::storage::lsm::columnar::TextSegment> =
            HashMap::new();
        for &(seg_idx, _) in indices {
            let Some(seg) = segs.get(seg_idx) else {
                continue;
            };
            for &ci in out_cols {
                let key = (seg_idx, ci);
                if pre_fixed.contains_key(&key) || pre_text.contains_key(&key) {
                    continue;
                }
                let tag = seg.sst.column_tags.get(ci).copied();
                if matches!(tag, Some(t) if t.is_fixed()) {
                    if let Ok(f) = seg.sst.read_fixed_i64_lenient(ci) {
                        pre_fixed.insert(key, f);
                    }
                } else if matches!(
                    tag,
                    Some(crate::storage::lsm::columnar::ColumnTypeTag::Text)
                ) {
                    if let Ok(t) = seg.sst.read_text(ci) {
                        pre_text.insert(key, t);
                    }
                }
            }
        }
        for &(seg_idx, row_idx) in indices {
            let Some(seg) = segs.get(seg_idx) else {
                continue;
            };
            if row_idx >= seg.sst.num_rows {
                continue;
            }
            if seg.sst.row_map.has_any_deleted() && seg.sst.row_map.is_deleted(row_idx) {
                continue;
            }
            let mut row = Vec::with_capacity(out_cols.len());
            for &ci in out_cols {
                // 🔑 Use pre-decoded column (decoded once per segment above),
                // NOT per-row read_fixed_i64/read_text which re-decodes the
                // entire column on every row (O(N×K) → O(N+K)).
                let v = if let Some(f) = pre_fixed.get(&(seg_idx, ci)) {
                    match col_types.get(ci) {
                        Some(ColumnType::Integer) => f.get_i64(row_idx).map(Value::Integer),
                        Some(ColumnType::Float) => f.get_f64(row_idx).map(Value::Float),
                        Some(ColumnType::Boolean) => f.get_bool(row_idx).map(Value::Bool),
                        Some(ColumnType::Timestamp) => f
                            .get_i64(row_idx)
                            .map(|v| Value::Timestamp(crate::types::Timestamp::from_micros(v))),
                        // 🔴 DATE 同族缺口: 此前落 `_ => None` → ORDER BY …
                        // LIMIT k 投影 DATE 列返回 NULL（#18 变体一致性家族）。
                        Some(ColumnType::Date) => f
                            .get_i64(row_idx)
                            .map(|v| Value::Date(crate::types::Date::from_days(v as i32))),
                        _ => None,
                    }
                } else if let Some(t) = pre_text.get(&(seg_idx, ci)) {
                    t.get_str(row_idx)
                        .map(|s| Value::Text(ArcString(std::sync::Arc::from(s))))
                } else {
                    // Vector / Spatial: not pre-decoded (a whole vector column
                    // is far larger than the K rows we need) — bounded per-row
                    // read. These used to fall out as NULL, so
                    // `SELECT emb … ORDER BY id LIMIT k` never returned an
                    // embedding.
                    Some(seg.read_var_value_at(ci, row_idx))
                };
                row.push(v.unwrap_or(Value::Null));
            }
            result.push(row);
        }
        result
    }

    pub fn top_k_row_indices(&self, order_col: usize, k: usize, desc: bool) -> Vec<(usize, usize)> {
        // Delegates to the type-aware variant, assuming an Integer column.
        // Callers that know the column is Float should use top_k_row_indices_typed.
        self.top_k_row_indices_typed(order_col, k, desc, false)
    }

    /// 🚀 H1: parallel morsel top-K over the sort column only. Bounded
    /// per-morsel candidate buffers (sorted-insert with threshold early-out —
    /// after warmup a row costs one compare) replace the old path's
    /// all-entries materialization + select_nth (~24MB and ~4.7ms at 1M
    /// rows). Eligible when keys are unique across segments (single segment
    /// or an INSERT-only store): no cross-segment dedup needed; tombstones
    /// and NULLs are handled per row exactly like the fallback path.
    /// Returns None when ineligible — caller uses the heap path.
    fn top_k_row_indices_parallel(
        &self,
        order_col: usize,
        k: usize,
        desc: bool,
        is_float: bool,
    ) -> Option<Vec<(usize, usize)>> {
        if k == 0 {
            return Some(Vec::new());
        }
        #[cfg(not(feature = "rayon"))]
        {
            let _ = (order_col, desc, is_float);
            None
        }
        #[cfg(feature = "rayon")]
        {
            use rayon::prelude::*;

            let segs = self.segments_snapshot();
            if segs.len() > 1 && self.may_have_duplicate_keys() {
                return None; // cross-segment newest-wins dedup — fallback
            }

            const CHUNK: usize = 128 * 1024;
            let mut work: Vec<(usize, usize, usize)> = Vec::new();
            for (sidx, seg) in segs.iter().enumerate() {
                let n = seg.sst.num_rows;
                let mut start = 0usize;
                while start < n {
                    let end = (start + CHUNK).min(n);
                    work.push((sidx, start, end));
                    start = end;
                }
            }
            if work.is_empty() {
                return Some(Vec::new());
            }

            // 🔑 G1-lesson: pre-read each segment's sort column ONCE and
            // share the decode via Arc — per-morsel cache reads each cloned
            // the column bytes (Owned Vec memcpy).
            let mut seg_cols: Vec<Option<std::sync::Arc<FixedSegment>>> =
                Vec::with_capacity(segs.len());
            for seg in segs.iter() {
                seg_cols.push(seg.read_fixed_cached_arc(order_col));
            }

            let partials: Vec<Vec<(u64, u32, u32)>> = work
                .into_par_iter()
                .map(|(sidx, r0, r1)| {
                    let seg = &segs[sidx];
                    let has_deletions = seg.sst.row_map.has_any_deleted();
                    let Some(fseg) = seg_cols[sidx].clone() else {
                        return Vec::new();
                    };
                    // Local top-k: kept sorted ascending by ord; a row first
                    // pays the threshold compare, insert only when it beats
                    // the current k-th (rare after warmup).
                    let mut local: Vec<(u64, u32, u32)> = Vec::with_capacity(k.min(64));
                    macro_rules! offer {
                        ($ord:expr, $row:expr) => {{
                            let ord = $ord;
                            if local.len() < k {
                                let pos = local.partition_point(|(o, _, _)| *o <= ord);
                                local.insert(pos, (ord, sidx as u32, $row as u32));
                            } else if ord < local[k - 1].0 {
                                local.pop();
                                let pos = local.partition_point(|(o, _, _)| *o <= ord);
                                local.insert(pos, (ord, sidx as u32, $row as u32));
                            }
                        }};
                    }
                    if is_float {
                        let has_nulls = fseg.has_nulls();
                        let raw = fseg.raw_f64_typed_slice();
                        for i in r0..r1 {
                            if has_deletions && seg.sst.row_map.is_deleted(i) {
                                continue;
                            }
                            if has_nulls && fseg.is_null(i) {
                                // NULL sorts as the smallest value (NULLs
                                // first ASC / last DESC) — engine-wide
                                // order_by_cmp semantics.
                                offer!(if desc { u64::MAX } else { u64::MIN }, i);
                                continue;
                            }
                            let v = raw[i];
                            let bits = v.to_bits();
                            let to = if bits & (1u64 << 63) != 0 {
                                !bits
                            } else {
                                bits ^ (1u64 << 63)
                            };
                            offer!(if desc { u64::MAX - to } else { to }, i);
                        }
                    } else {
                        let has_nulls = fseg.has_nulls();
                        let raw = fseg.raw_i64_slice();
                        for i in r0..r1 {
                            if has_deletions && seg.sst.row_map.is_deleted(i) {
                                continue;
                            }
                            if has_nulls && fseg.is_null(i) {
                                offer!(if desc { u64::MAX } else { u64::MIN }, i);
                                continue;
                            }
                            let key = (raw[i] as u64) ^ (1u64 << 63);
                            offer!(if desc { !key } else { key }, i);
                        }
                    }
                    local
                })
                .collect();

            // Merge: global top-k over all candidates (ascending ord = the
            // requested order, same encoding as the fallback path).
            let mut merged: Vec<(u64, u32, u32)> = Vec::with_capacity(k.min(64));
            for part in partials {
                for c in part {
                    if merged.len() < k {
                        let pos = merged.partition_point(|(o, _, _)| *o <= c.0);
                        merged.insert(pos, c);
                    } else if c.0 < merged[k - 1].0 {
                        merged.pop();
                        let pos = merged.partition_point(|(o, _, _)| *o <= c.0);
                        merged.insert(pos, c);
                    }
                }
            }
            Some(
                merged
                    .into_iter()
                    .map(|(_, s, r)| (s as usize, r as usize))
                    .collect(),
            )
        }
    }

    /// Type-aware top-K. `is_float` selects the correct decoder so Float columns
    /// are not misread as Integer (their 8-byte fixed slot decodes as garbage i64).
    pub fn top_k_row_indices_typed(
        &self,
        order_col: usize,
        k: usize,
        desc: bool,
        is_float: bool,
    ) -> Vec<(usize, usize)> {
        if k == 0 {
            return Vec::new();
        }
        // 🚀 H1: parallel morsel kernel for unique-key tables; the heap path
        // below remains the general (dedup/newest-wins) fallback.
        if let Some(v2) = self.top_k_row_indices_parallel(order_col, k, desc, is_float) {
            return v2;
        }
        let segs = self.segments_snapshot();
        let single_seg = segs.len() <= 1;
        let mut dedup: Option<std::collections::HashSet<u64>> = if single_seg {
            None
        } else {
            Some(std::collections::HashSet::new())
        };
        // Convert f64 to a totally-ordered u64 key (NaN-safe total order) so it
        // works with BinaryHeap (which requires Ord). For DESC keep a MIN-heap
        // of the largest K (store !bits so the max-heap evicts the smallest);
        // for ASC a MAX-heap of the smallest K (store !bits evicts largest).
        let to_ord = |v: f64| -> u64 {
            // IEEE 754 total-order bits: flip sign bit for normal ordering, flip
            // all bits for negative numbers.
            let bits = v.to_bits();
            if bits & (1u64 << 63) != 0 {
                !bits
            } else {
                bits ^ (1u64 << 63)
            }
        };
        let mut heap: std::collections::BinaryHeap<(u64, usize, usize)> =
            std::collections::BinaryHeap::with_capacity(k + 1);
        let push_capped = |heap: &mut std::collections::BinaryHeap<(u64, usize, usize)>,
                           ord_key: u64,
                           seg_idx: usize,
                           ri: usize| {
            heap.push((ord_key, seg_idx, ri));
            if heap.len() > k {
                heap.pop();
            }
        };
        // 🔴 新段优先（同族修复）: 去重"首见即赢"必须意味着**最新版本**赢。
        // 此前正序遍历使最旧段先占坑——DELETE 墓碑（永远写在新段）被
        // `!seen.insert` 挡在门外，`ORDER BY … LIMIT k` 让已删行复活
        // （分页用户在第一页看到已删数据）。输出序不受影响（末尾按
        // ord_key 全排序）。
        for (sidx, seg) in segs.iter().enumerate().rev() {
            let n = seg.sst.num_rows;
            // 🔑 Only load full keys for dedup (multi-segment). Single-segment
            // top-K doesn't need keys — saves 16MB allocation.
            // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            if dedup.is_some() && seg.sst.load_full_keys().is_err() {
                continue;
            }
            let has_deletions = seg.sst.row_map.has_any_deleted();
            // Read via the decoder matching the column's stored type. Reading a
            // Float column as i64 reinterprets the bits → garbage sort keys.
            if is_float {
                if let Ok(fseg) = seg.sst.read_fixed_f64(order_col) {
                    let has_nulls = fseg.has_nulls();
                    // 🚀 Fast path: no nulls/deletions/dedup — use select_nth_unstable.
                    // Collect all (ord_key, seg_idx, row_idx), then partition.
                    // This is O(N) instead of O(N log K) for the heap.
                    if !has_nulls && !has_deletions && dedup.is_none() && n > k * 4 {
                        let raw = fseg.raw_f64_typed_slice();
                        let mut entries: Vec<(u64, usize, usize)> = Vec::with_capacity(n);
                        for (i, &v) in raw.iter().enumerate().take(n) {
                            let ord_key = if desc {
                                u64::MAX - to_ord(v)
                            } else {
                                to_ord(v)
                            };
                            entries.push((ord_key, sidx, i));
                        }
                        // O(N) selection of top-K.
                        let k_actual = k.min(entries.len());
                        if k_actual > 0 && k_actual < entries.len() {
                            entries.select_nth_unstable_by(k_actual - 1, |a, b| a.0.cmp(&b.0));
                        }
                        entries.truncate(k_actual);
                        // Merge into global heap (for multi-seg) or use directly.
                        for (ord_key, si, ri) in entries {
                            push_capped(&mut heap, ord_key, si, ri);
                        }
                        continue;
                    }
                    // Heap fallback
                    let raw = fseg.raw_f64_typed_slice();
                    if !has_nulls && !has_deletions && dedup.is_none() {
                        for (i, &v) in raw.iter().enumerate().take(n) {
                            let ord_key = if desc {
                                u64::MAX - to_ord(v)
                            } else {
                                to_ord(v)
                            };
                            push_capped(&mut heap, ord_key, sidx, i);
                        }
                        continue;
                    }
                    // Fallback: per-row API (nulls/deletes/multi-seg)
                    for i in 0..n {
                        if has_deletions && seg.sst.row_map.is_deleted(i) {
                            continue;
                        }
                        // 🔑 NULL sorts as the SMALLEST value (engine-wide
                        // order_by_cmp semantics: NULLs first ASC / last DESC).
                        // It was previously coerced to NaN — the total-order
                        // MAXIMUM — so ASC top-k DROPPED null rows while DESC
                        // ranked them FIRST: `ORDER BY x LIMIT k` disagreed
                        // with the unlimited ORDER BY. ord 0 sits below every
                        // finite to_ord key (−inf maps to 0x..01).
                        let ord_key = match fseg.get_f64(i) {
                            Some(v) => {
                                if desc {
                                    u64::MAX - to_ord(v)
                                } else {
                                    to_ord(v)
                                }
                            }
                            None => {
                                if desc {
                                    u64::MAX
                                } else {
                                    u64::MIN
                                }
                            }
                        };
                        push_capped(&mut heap, ord_key, sidx, i);
                    }
                }
            } else if let Ok(fseg) = seg.sst.read_fixed_i64_lenient(order_col) {
                let has_nulls = fseg.has_nulls();
                // 🚀 Fast path: no nulls/deletions/dedup — select_nth_unstable.
                if !has_nulls && !has_deletions && dedup.is_none() && n > k * 4 {
                    let raw = fseg.raw_i64_slice();
                    let mut entries: Vec<(u64, usize, usize)> = Vec::with_capacity(n);
                    for (i, &v) in raw.iter().enumerate().take(n) {
                        // Direct u64 ordering for i64 (XOR sign bit).
                        let ord_key = if desc {
                            !(v as u64 ^ (1u64 << 63))
                        } else {
                            v as u64 ^ (1u64 << 63)
                        };
                        entries.push((ord_key, sidx, i));
                    }
                    let k_actual = k.min(entries.len());
                    if k_actual > 0 && k_actual < entries.len() {
                        entries.select_nth_unstable_by(k_actual - 1, |a, b| a.0.cmp(&b.0));
                    }
                    entries.truncate(k_actual);
                    for (ord_key, si, ri) in entries {
                        push_capped(&mut heap, ord_key, si, ri);
                    }
                } else if !has_nulls && !has_deletions && dedup.is_none() {
                    let raw = fseg.raw_i64_slice();
                    for (i, &v) in raw.iter().enumerate().take(n) {
                        let vf = v as f64;
                        let ord_key = if desc {
                            u64::MAX - to_ord(vf)
                        } else {
                            to_ord(vf)
                        };
                        push_capped(&mut heap, ord_key, sidx, i);
                    }
                } else {
                    for i in 0..n {
                        let key = seg.sst.row_map.key(i);
                        if let Some(ref mut s) = dedup {
                            if !s.insert(key) {
                                continue;
                            }
                        }
                        if has_deletions && seg.sst.row_map.is_deleted(i) {
                            continue;
                        }
                        let v = fseg.get_i64(i).unwrap_or(i64::MIN) as f64;
                        let ord_key = if desc {
                            u64::MAX - to_ord(v)
                        } else {
                            to_ord(v)
                        };
                        push_capped(&mut heap, ord_key, sidx, i);
                    }
                }
            }
        }
        let _ = single_seg;
        // Extract and sort the K results in the requested order.
        // ord_key is encoded so that ascending ord_key always yields the
        // requested order:
        //   ASC : ord_key == to_ord(v)        → ascending ord_key = ascending value
        //   DESC: ord_key == u64::MAX - to_ord(v)
        //                                    → ascending ord_key = descending value
        let mut out: Vec<(u64, usize, usize)> = heap.into_vec();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        let result: Vec<(usize, usize)> = out.into_iter().map(|(_, s, r)| (s, r)).collect();
        result
    }

    /// Top-K over a PRE-FILTERED set of row indices (e.g. rows matched by a
    /// WHERE text-eq via scan_row_indices_eq). Groups indices by segment so the
    /// sort column is decoded ONCE per segment (critical in compact mode where
    /// each read_fixed_* is a full-column zstd decompression), then keeps a
    /// bounded heap of the K best keys. NULL sort keys order as the smallest
    /// value (NULLs first ASC / last DESC), matching
    /// top_k_row_indices_typed's semantics.
    pub fn top_k_from_indices_typed(
        &self,
        order_col: usize,
        k: usize,
        desc: bool,
        is_float: bool,
        indices: &[(usize, usize)],
    ) -> Vec<(usize, usize)> {
        if k == 0 || indices.is_empty() {
            return Vec::new();
        }
        let mut by_seg: std::collections::HashMap<usize, Vec<usize>> =
            std::collections::HashMap::new();
        for &(seg_idx, local_row) in indices {
            by_seg.entry(seg_idx).or_default().push(local_row);
        }
        let segs = self.segments_snapshot();
        let mut heap: std::collections::BinaryHeap<(u64, usize, usize)> =
            std::collections::BinaryHeap::with_capacity(k + 1);
        let mut push_capped = |key: u64, s: usize, r: usize| {
            heap.push((key, s, r));
            if heap.len() > k {
                heap.pop();
            }
        };
        for (seg_idx, rows) in &by_seg {
            let seg = match segs.get(*seg_idx) {
                Some(s) => s,
                None => continue,
            };
            if order_col >= seg.sst.column_tags.len() {
                continue;
            }
            // Sort column via col_cache (cross-query reuse of the decoded
            // column — in compact mode each miss is a full-column zstd
            // decompression). FixedSegment supports both get_f64 and get_i64
            // on the same decoded bytes. Per-row getters are null-aware.
            if let Some(fseg) = seg.read_fixed_cached(order_col) {
                if is_float {
                    for &i in rows {
                        // 🔑 NULL = smallest (NULLs first ASC / last DESC) —
                        // matches top_k_row_indices_typed. It was previously
                        // SKIPPED, so `WHERE … ORDER BY x LIMIT k` dropped
                        // null rows the unlimited ORDER BY kept.
                        let ord = match fseg.get_f64(i) {
                            Some(v) => {
                                let bits = v.to_bits();
                                if bits & (1u64 << 63) != 0 {
                                    !bits
                                } else {
                                    bits ^ (1u64 << 63)
                                }
                            }
                            None => u64::MIN,
                        };
                        push_capped(if desc { u64::MAX - ord } else { ord }, *seg_idx, i);
                    }
                } else {
                    for &i in rows {
                        // NULL = smallest (same semantics as the float arm).
                        let ord = match fseg.get_i64(i) {
                            // Order-preserving i64 → u64 (sign-flip), no f64
                            // roundtrip so |v| > 2^53 keeps exact ordering.
                            Some(v) => (v as u64) ^ (1u64 << 63),
                            None => u64::MIN,
                        };
                        push_capped(if desc { u64::MAX - ord } else { ord }, *seg_idx, i);
                    }
                }
            }
        }
        let mut out: Vec<(u64, usize, usize)> = heap.into_vec();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out.into_iter().map(|(_, s, r)| (s, r)).collect()
    }

    /// Exact distinct values of a TEXT column, with NULL reported separately.
    ///
    /// Every live row is visited (newest version of a key wins, tombstones
    /// suppress older versions) — no early exit and no value cap. `SELECT
    /// DISTINCT col` is a set, not a sample: the adaptive
    /// [`Self::distinct_text_values`] stops after 4096 rows without a new
    /// value, which on value-clustered data (rows grouped by host / region /
    /// user — the common layout of logs and time-ordered tables) silently
    /// drops every value stored after the first cluster, and it caps at
    /// 10,000 values. It also renders NULL as `""` (or drops it once the
    /// table has a tombstone); here NULL is a distinct value of its own.
    pub fn distinct_text_values_exact(&self, col: usize) -> (Vec<String>, bool) {
        let segs = self.segments_snapshot();
        let live = self.segs();
        let snapshot_is_live = live.len() == segs.len()
            && live.iter().zip(segs.iter()).all(|(a, b)| Arc::ptr_eq(a, b));
        let may_overlap = !snapshot_is_live || self.may_have_duplicate_keys();
        let mut seen_keys: std::collections::HashSet<u64> = std::collections::HashSet::new();
        // Only first sightings allocate (one Arc per distinct value).
        let mut values: std::collections::HashSet<Arc<str>> = std::collections::HashSet::new();
        let mut has_null = false;
        // Newest-first: the first version of a key seen is its live one.
        for s in (0..segs.len()).rev() {
            let seg = &segs[s];
            // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            if may_overlap && seg.sst.load_full_keys().is_err() {
                continue;
            }
            let Ok(text) = seg.sst.read_text(col) else {
                continue;
            };
            let has_deletions = seg.sst.row_map.has_any_deleted();
            let has_nulls = text.has_any_null();
            for i in 0..seg.sst.num_rows {
                if may_overlap && !seen_keys.insert(seg.sst.row_map.key(i)) {
                    continue;
                }
                if has_deletions && seg.sst.row_map.is_deleted(i) {
                    continue;
                }
                // get_str_fast is not null-aware — only use it when the
                // column segment has no NULL at all.
                let v = if has_nulls {
                    text.get_str(i)
                } else {
                    Some(text.get_str_fast(i))
                };
                match v {
                    None => has_null = true,
                    Some(v) => {
                        if !values.contains(v) {
                            values.insert(Arc::from(v));
                        }
                    }
                }
            }
        }
        (
            values.into_iter().map(|v| v.to_string()).collect(),
            has_null,
        )
    }

    /// Distinct values from a text column with early exit. Returns unique
    /// string values. Stops scanning once `max_values` unique values are found
    /// (for SELECT DISTINCT with known cardinality bounds).
    /// Uses &str directly from TextSegment — zero Value allocation.
    pub fn distinct_text_values(&self, col: usize, max_values: usize) -> Vec<String> {
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        let segs = self.segments_snapshot();
        let single_seg = segs.len() <= 1;
        let mut dedup: Option<std::collections::HashSet<u64>> = if single_seg {
            None
        } else {
            let total_rows: usize = segs.iter().map(|s| s.sst.num_rows).sum();
            Some(std::collections::HashSet::with_capacity(total_rows))
        };
        // Adaptive early-exit for low-cardinality columns: once we stop seeing
        // new values, assume the column has few uniques and bail out. This turns
        // SELECT DISTINCT region (2 values) from a full 300K-row scan into a
        // few-thousand-row scan, with no cardinality hint needed from the caller.
        // The stable window is chosen so a high-cardinality column (>~10% unique)
        // is still scanned fully, while truly low-cardinality columns short-circuit.
        let mut rows_since_new: usize = 0;
        let stable_window: usize = 4096;
        'outer: for seg in segs.iter().rev() {
            let n = seg.sst.num_rows;
            let has_deletions = seg.sst.row_map.has_any_deleted();
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }
            if let Ok(tseg) = seg.sst.read_text(col) {
                for i in 0..n {
                    let key = seg.sst.row_map.key(i);
                    if let Some(ref mut s) = dedup {
                        if !s.insert(key) {
                            continue;
                        }
                    }
                    if has_deletions && seg.sst.row_map.is_deleted(i) {
                        rows_since_new += 1;
                        continue;
                    }
                    let s = if has_deletions {
                        match tseg.get_str(i) {
                            Some(s) => s,
                            None => {
                                continue;
                            }
                        }
                    } else {
                        tseg.get_str_fast(i)
                    };
                    if seen.insert(s.to_string()) {
                        rows_since_new = 0;
                        if seen.len() >= max_values {
                            break 'outer;
                        }
                    } else {
                        rows_since_new += 1;
                        if !seen.is_empty() && rows_since_new >= stable_window {
                            break 'outer;
                        }
                    }
                }
            } else if let Ok(fseg) = seg.sst.read_fixed_i64_lenient(col) {
                for i in 0..n {
                    let key = seg.sst.row_map.key(i);
                    if let Some(ref mut s) = dedup {
                        if !s.insert(key) {
                            continue;
                        }
                    }
                    if has_deletions && seg.sst.row_map.is_deleted(i) {
                        rows_since_new += 1;
                        continue;
                    }
                    let v = fseg.get_i64(i).unwrap_or(0).to_string();
                    if seen.insert(v) {
                        rows_since_new = 0;
                        if seen.len() >= max_values {
                            break 'outer;
                        }
                    } else {
                        rows_since_new += 1;
                        if !seen.is_empty() && rows_since_new >= stable_window {
                            break 'outer;
                        }
                    }
                }
            }
        }
        seen.into_iter().collect()
    }

    pub fn buffered_row_count(&self) -> usize {
        self.write_buf.lock().num_rows
    }

    /// 🔴 向量索引新鲜度护栏用的两个数（`col_pos` 是 Vector 列）。
    ///
    /// - 第一个: 各段里"值不是 NULL、没被删除"的条目数之和（每段只读开头的 NULL 位图,
    ///   见 [`ColumnarSSTable::count_non_null_live`]）, 加上写缓冲里带向量的活行数。这是
    ///   表里带向量的活行数的**上界** —— 多算了被新版本盖住的旧条目。
    /// - 第二个: 可能盖住旧条目的条目数（第 2 段起的全部条目 + 写缓冲里的全部条目）。
    ///   每个新条目最多盖住一个旧条目, 所以上界减去它是活行数的**下界**。
    ///
    /// 向量列被压缩过（读不了位图）时返回 `None`。
    pub(crate) fn vector_live_bounds(&self, col_pos: usize) -> Option<(usize, usize)> {
        let segs = self.segs();
        let mut upper = 0usize;
        let mut newer = 0usize;
        for (i, seg) in segs.iter().enumerate() {
            upper += seg.sst.count_non_null_live(col_pos)?;
            if i > 0 {
                newer += seg.sst.num_rows;
            }
        }
        let buf = self.write_buf.lock();
        upper += buf
            .vector_column_snapshot(col_pos)
            .iter()
            .filter(|(_, v)| v.is_some())
            .count();
        newer += buf.num_rows;
        Some((upper, newer))
    }

    /// 🔒 B3（0.18）: 写缓冲中 **Vector 列**的全部未删值（composite_key,
    /// ArcVec）——向量索引的新鲜度合并层用（图冻结于构建时刻，缓冲里的
    /// 新行对索引路径不可见 → 新锚点查询漏候选）。
    pub fn buffered_vector_column(&self, col_pos: usize) -> Vec<(u64, crate::types::ArcVec)> {
        self.write_buf
            .lock()
            .vector_column_snapshot(col_pos)
            .into_iter()
            .filter_map(|(key, v)| v.map(|v| (key, v)))
            .collect()
    }

    /// Estimated heap bytes consumed by the write buffer. Used to trigger
    /// memory-aware flushes so RSS doesn't grow with buffered row count.
    pub fn buffered_bytes(&self) -> usize {
        self.write_buf.lock().buffered_bytes()
    }

    /// Get cached IN-hash row indices for (col_pos, set_signature).
    pub fn get_in_hash_cache(&self, col_pos: usize, set_sig: u64) -> Option<Vec<usize>> {
        let key = ((col_pos as u128) << 64) | (set_sig as u128);
        self.in_hash_cache.read().get(&key).cloned()
    }

    /// Store IN-hash row indices for (col_pos, set_signature).
    pub fn put_in_hash_cache(&self, col_pos: usize, set_sig: u64, indices: Vec<usize>) {
        let key = ((col_pos as u128) << 64) | (set_sig as u128);
        let mut cache = self.in_hash_cache.write();
        if cache.len() < 8 {
            cache.insert(key, indices);
        }
    }

    /// GROUP BY with COUNT + SUM aggregation in a single pass.
    /// Returns (group_value, count, sum) tuples. Reads only the group column
    /// and the aggregate column — no full-row decode.
    pub fn group_by_count_sum(&self, group_col: usize, agg_col: usize) -> Vec<(String, i64, f64)> {
        // Check the group-by cache first (avoids re-scanning on repeated calls).
        // Cache key: (group_col, agg_col) — invalidated on writes via clear_cache().
        {
            let cache = self.groupby_cache.read();
            let key = ((group_col as u64) << 32) | (agg_col as u64);
            if let Some(result) = cache.get(&key) {
                return result.clone();
            }
        }

        let result = self.group_by_count_sum_uncached(group_col, agg_col);

        // Cache the result.
        {
            let mut cache = self.groupby_cache.write();
            let key = ((group_col as u64) << 32) | (agg_col as u64);
            if cache.len() < 8 {
                cache.insert(key, result.clone());
            }
        }
        result
    }

    fn group_by_count_sum_uncached(
        &self,
        group_col: usize,
        agg_col: usize,
    ) -> Vec<(String, i64, f64)> {
        // Direct HashMap<String, (i64, f64)> — Rust's SipHash is slower per-hash
        // but avoids the manual FNV loop + collision checking overhead.
        // Pre-allocate capacity to avoid rehashing during insertion.
        let mut groups: std::collections::HashMap<String, (i64, f64)> =
            std::collections::HashMap::with_capacity(32768);

        let segs = self.segments_snapshot();
        let single_seg = segs.len() <= 1;
        let mut seen: Option<std::collections::HashSet<u64>> = if single_seg {
            None
        } else {
            let total_rows: usize = segs.iter().map(|s| s.sst.num_rows).sum();
            Some(std::collections::HashSet::with_capacity(total_rows))
        };
        for seg in segs.iter().rev() {
            let n = seg.sst.num_rows;
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }
            let gtext = seg.sst.read_text(group_col).ok();
            let afix = seg.sst.read_fixed_i64_lenient(agg_col).ok();
            let has_deletions = seg.sst.row_map.has_any_deleted();
            if let Some(tseg) = gtext.as_ref() {
                let has_nulls = tseg.has_any_null();
                for i in 0..n {
                    let key = seg.sst.row_map.key(i);
                    if let Some(ref mut s) = seen {
                        if !s.insert(key) {
                            continue;
                        }
                    }
                    if has_deletions && seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    let gval = if has_nulls {
                        tseg.get_str(i).unwrap_or("")
                    } else {
                        tseg.get_str_fast(i)
                    };
                    let av = afix
                        .as_ref()
                        .and_then(|f| f.get_f64(i).or_else(|| f.get_i64(i).map(|x| x as f64)));

                    // Fast path: entry exists → update count+sum (no String alloc).
                    if let Some(entry) = groups.get_mut(gval) {
                        entry.0 += 1;
                        if let Some(v) = av {
                            entry.1 += v;
                        }
                    } else {
                        groups.insert(gval.to_string(), (1, av.unwrap_or(0.0)));
                    }
                }
            }
        }
        groups.into_iter().map(|(k, (c, s))| (k, c, s)).collect()
    }

    /// GROUP BY with COUNT + SUM for a fixed-type (Integer/Boolean) group column.
    /// Returns (i64_group_value, count, sum) tuples.
    pub fn group_by_count_sum_fixed_group(
        &self,
        group_col: usize,
        agg_col: usize,
    ) -> Vec<(i64, i64, f64)> {
        let mut groups: std::collections::HashMap<i64, (i64, f64)> =
            std::collections::HashMap::new();
        let segs = self.segments_snapshot();
        let single_seg = segs.len() <= 1;
        let mut seen: Option<std::collections::HashSet<u64>> = if single_seg {
            None
        } else {
            let total_rows: usize = segs.iter().map(|s| s.sst.num_rows).sum();
            Some(std::collections::HashSet::with_capacity(total_rows))
        };
        for seg in segs.iter().rev() {
            let n = seg.sst.num_rows;
            if seg.sst.load_full_keys().is_err() {
                continue; // 🔴 0.18.8: 键读不出来的段, 它的行不交出去
            }
            let gfix = seg.sst.read_fixed_i64_lenient(group_col).ok();
            let afix = seg.sst.read_fixed_i64_lenient(agg_col).ok();
            if let Some(gseg) = gfix.as_ref() {
                for i in 0..n {
                    let key = seg.sst.row_map.key(i);
                    if let Some(ref mut s) = seen {
                        if !s.insert(key) {
                            continue;
                        }
                    }
                    if seg.sst.row_map.is_deleted(i) {
                        continue;
                    }
                    if let Some(gval) = gseg.get_i64(i) {
                        let entry = groups.entry(gval).or_insert((0, 0.0));
                        entry.0 += 1;
                        if let Some(ref f) = afix {
                            if let Some(v) = f.get_f64(i).or_else(|| f.get_i64(i).map(|x| x as f64))
                            {
                                entry.1 += v;
                            }
                        }
                    }
                }
            }
        }
        groups.into_iter().map(|(k, (c, s))| (k, c, s)).collect()
    }

    /// Recover segments from disk after a restart. Reads the MANIFEST to find
    /// active segment ids, opens each .sst file, and loads them into memory.
    /// Ensures no data loss on crash (ACID durability).
    pub fn recover_from_disk(&self) {
        // 🔑 F1: take this table's slice from the manifest's IN-MEMORY
        // incrementally-maintained state — the file is parsed once per
        // database open, not once per store.
        let (dropped, state) = {
            let m = self.manifest.lock();
            (m.is_dropped(self.table_id), m.table_snapshot(self.table_id))
        };
        if dropped {
            // DropTable recorded: any files here are stale deletions, not
            // orphans — wipe them and start clean.
            if let Ok(entries) = std::fs::read_dir(&self.dir) {
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    if name.to_str().is_some_and(|n| n.ends_with(".sst")) {
                        let _ = std::fs::remove_file(entry.path());
                    }
                }
            }
            return;
        }

        // Find the highest segment id to continue numbering.
        let mut max_id = 0u64;
        for &id in &state.active_segments {
            max_id = max_id.max(id);
        }
        // Scan files on disk: adopt orphans, clean retired leftovers.
        // With deferred manifest fsync a crash can leave complete segment
        // files whose manifest record was never durable. Segment files are
        // fsync'd BEFORE their manifest record is appended, so an orphan
        // (id never mentioned by any record) is a complete, durable segment —
        // adopt it. A file whose id WAS mentioned but is no longer active was
        // superseded/GC'd — delete it.
        // F1: set-membership for the per-file scan (Vec contains was linear
        // in lifetime history; ever_seen can hold thousands of ids between
        // manifest compactions).
        let known: std::collections::HashSet<u64> = state.ever_seen.iter().copied().collect();
        let mut orphans: Vec<u64> = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&self.dir) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if name.ends_with(".sst") {
                        if let Ok(id) = name.trim_end_matches(".sst").parse::<u64>() {
                            max_id = max_id.max(id);
                            if known.contains(&id) {
                                continue;
                            }
                            orphans.push(id);
                        }
                    }
                }
            }
        }
        orphans.sort_unstable();
        self.next_segment_id.store(max_id + 1, Ordering::Relaxed);

        // Load each active segment.
        let mut loaded: Vec<Arc<Segment>> = Vec::new();
        let mut loaded_ids: Vec<u64> = Vec::new();
        let mut loadable: Vec<u64> = state
            .active_segments
            .iter()
            .copied()
            .chain(orphans.iter().copied())
            .collect();
        loadable.sort_unstable();
        loadable.dedup();
        // 🔴 B-16 residue (0.16.0 bricked directories): the crash-at-close
        // wrote segment files whose row_map entries were never appended —
        // rows with key=0/ts=0 that key-based dedup cannot collapse against
        // the real row, so every full scan emitted a ghost duplicate (PK
        // point reads were fine), and a later checkpoint merged the ghost
        // INTO the real segment. Classify each segment by its two end keys:
        // a segment with NO key of this table is pure residue and is not
        // loaded at all (its file is deleted when it was never recorded —
        // the crash shape — or queued for GC otherwise); a MIXED segment is
        // healed below by one filtering full merge. A clean directory pays
        // two key reads per segment.
        let mut needs_repair_merge = false;
        for id in loadable {
            let path = self.dir.join(format!("{:010}.sst", id));
            if !path.exists() {
                // Only an id the manifest lists can be absent: orphans were
                // just found on disk.
                warn_log!(
                    "[Recovery] table '{}': segment {:010}.sst is in the manifest but its \
                     file is missing — its rows are not read and the table takes no new rows \
                     {}; `doctor()` reports it",
                    self.table_name,
                    id,
                    self.missing_segment_way_out()
                );
                self.note_unopenable_segment(id, UnopenableKind::Missing, "its file is missing");
                continue;
            }
            // 🔴 0.18.7: 此前打不开的段一声不响地跳过 —— 行消失、没有任何记录; 那一段里
            // 有的主键还能再插一次, 文件修好放回去之后新行顶掉了原来那一行; ADD COLUMN 照常
            // 成功, 放回去之后 COUNT(*) 是 0、按键查却有行。现在记下来（`doctor()` 报告）,
            // 表不再收新行, 忘记行的合并不做, 文件原样留着。
            let seg = match Segment::open(&path, id) {
                Ok(seg) => seg,
                Err(e) => {
                    warn_log!(
                        "[Recovery] table '{}': segment {:010}.sst cannot be opened ({}) — \
                         not loaded; the file is kept and `doctor()` reports it",
                        self.table_name,
                        id,
                        e
                    );
                    self.note_unopenable_segment(id, UnopenableKind::Damaged, &e.to_string());
                    continue;
                }
            };
            match self.segment_key_status(&seg) {
                SegmentKeyStatus::Clean => {}
                SegmentKeyStatus::Mixed => needs_repair_merge = true,
                SegmentKeyStatus::AllForeign => {
                    warn_log!(
                        "[Recovery] table '{}': segment {} holds no row of this table (crash residue) — discarded",
                        self.table_name,
                        id
                    );
                    drop(seg);
                    if orphans.contains(&id) {
                        let _ = std::fs::remove_file(&path);
                    } else {
                        self.pending_gc.lock().push(id);
                    }
                    continue;
                }
            }
            loaded.push(Arc::new(seg));
            loaded_ids.push(id);
            // 🔴 0.18.8: loaded, so whatever was said of this segment earlier
            // — the store is recovered twice at open, and a file that was
            // missing or damaged the first time may be there and whole the
            // second — is off the list.
            self.retain_unopenable_segments(|s| s.id != id);
        }
        self.segments.store(Arc::new(loaded));
        let _ = loaded_ids; // (kept for crash-recovery debugging)
                            // Clean up files for ids the manifest retired (superseded by
                            // compaction or already GC'd — their records were durable).
        for &id in &state.ever_seen {
            if !state.active_segments.contains(&id) {
                // 🔴 0.18.8: not a segment that was given up. Nobody scheduled
                // its file for deletion — the file was simply gone — so a file
                // that turns up under its id is not a leftover to remove: it
                // is left alone, and `doctor()` says it is there.
                if state.forgotten.contains(&id) {
                    continue;
                }
                // 🔖 Defer to the GC-filter path instead of deleting here:
                // at construction time the dataset filter isn't installed
                // yet, and a pinned segment (COMMIT DATASET) retired by an
                // earlier compaction must survive the reopen. sync_manifest
                // re-checks the filter at every sync point.
                self.pending_gc.lock().push(id);
            }
        }

        // Already in push order (ascending id) — correct.

        // Mixed segments: one O(table) rewrite per corrupted directory; the
        // merge never emits foreign-key rows, and because at least one real
        // key is present the output is never empty.
        if needs_repair_merge {
            let all: Vec<Arc<Segment>> = self.segs().iter().cloned().collect();
            let _guard = self.flush_merge_lock.lock();
            match self.merge_segments_locked(all) {
                Ok(()) => warn_log!(
                    "[Recovery] table '{}': dropped foreign-key rows from segment files (crash residue)",
                    self.table_name
                ),
                Err(e) => warn_log!(
                    "[Recovery] table '{}': foreign-key rows present but the repair merge failed: {:?}",
                    self.table_name,
                    e
                ),
            }
        }

        // Conservative on reopen: if 2+ segments were persisted, an
        // un-compacted UPDATE/DELETE overlap may exist on disk. A full merge
        // will clear it.
        if self.segs().len() >= 2 {
            self.note_overlapping_write();
        }
    }
    /// 🔒 B1 共享只读（0.18, `open_shared_readonly`）: strictly-no-mutation
    /// 的恢复变体。与 `recover_from_disk` 的差异:
    /// - 不删除任何文件（孤儿段 / DROP 残留一律保留原样）;
    /// - 不修复（B-16 混段不做过滤合并）;
    /// - 不推进 pending_gc / 不写 manifest;
    /// - **目录必须与 manifest 完全一致**: 磁盘 .sst 集合 == manifest
    ///   active 集合，且每段首尾键都属于本表。任何不一致 → Err（调用
    ///   方提示"先以写模式 open+close 一次或 checkpoint"）——只读者不
    ///   修复，修复是写者的职责（SQLite rollback-journal 模式同语义）。
    pub fn recover_from_disk_strict_clean(&self) -> Result<()> {
        let (dropped, state) = {
            let m = self.manifest.lock();
            (m.is_dropped(self.table_id), m.table_snapshot(self.table_id))
        };
        if dropped {
            // DROP 已记录但目录仍在: 干净关闭下 close 会清掉文件——仍有
            // .sst 即为脏。
            if let Ok(entries) = std::fs::read_dir(&self.dir) {
                for entry in entries.flatten() {
                    if entry
                        .file_name()
                        .to_str()
                        .is_some_and(|n| n.ends_with(".sst"))
                    {
                        return Err(crate::error::StorageError::InvalidData(format!(
                            "table '{}': dropped-table segment files remain \
                             (dirty close) — open read-write once to repair",
                            self.table_name
                        )));
                    }
                }
            }
            self.segments.store(Arc::new(Vec::new()));
            return Ok(());
        }

        // 磁盘 .sst 集合。🔴 0.18.8: 一个给掉了的段的文件回来了 —— 它不是表的一部分
        // （不会被领养）, 也不是孤儿: 留在原地, `doctor()` 报告它。
        let mut on_disk: Vec<u64> = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&self.dir) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if name.ends_with(".sst") {
                        if let Ok(id) = name.trim_end_matches(".sst").parse::<u64>() {
                            if !state.forgotten.contains(&id) {
                                on_disk.push(id);
                            }
                        }
                    }
                }
            }
        }
        on_disk.sort_unstable();

        // 严格一致: active == on_disk（无孤儿、无退役残留）。
        let active_sorted = {
            let mut a = state.active_segments.clone();
            a.sort_unstable();
            a
        };
        if on_disk != active_sorted {
            let orphaned: Vec<u64> = on_disk
                .iter()
                .filter(|id| !active_sorted.contains(id))
                .copied()
                .collect();
            let missing: Vec<u64> = active_sorted
                .iter()
                .filter(|id| !on_disk.contains(id))
                .copied()
                .collect();
            if orphaned.is_empty() {
                // 🔴 0.18.7: 不是脏关闭 —— 文件不在了, 以写模式打开也修不回来。
                // 🔴 0.18.8: 两条出路 —— 放回去, 或者了结它。
                let files: Vec<String> = missing.iter().map(|id| format!("{id:010}.sst")).collect();
                return Err(crate::error::StorageError::InvalidData(format!(
                    "table '{}': the manifest lists segment(s) {} but {} file{} missing, so \
                     {} rows are not there to read — put {} back, or open the database \
                     read-write and give {} up with ALTER TABLE {} FORGET MISSING SEGMENTS",
                    self.table_name,
                    files.join(", "),
                    if missing.len() == 1 { "its" } else { "their" },
                    if missing.len() == 1 { " is" } else { "s are" },
                    if missing.len() == 1 { "its" } else { "their" },
                    if missing.len() == 1 { "it" } else { "them" },
                    if missing.len() == 1 { "it" } else { "them" },
                    self.table_name
                )));
            }
            return Err(crate::error::StorageError::InvalidData(format!(
                "table '{}': segment files disagree with manifest \
                 (orphans {orphaned:?}, missing {missing:?}) — dirty close; \
                 open read-write once to repair",
                self.table_name
            )));
        }

        // 逐段加载 + 键归属校验（B-16 残渣在此暴露为 Err 而非修复）。
        let mut loaded: Vec<Arc<Segment>> = Vec::with_capacity(on_disk.len());
        for id in &on_disk {
            let path = self.dir.join(format!("{:010}.sst", id));
            let seg = Segment::open(&path, *id).map_err(|e| {
                crate::error::StorageError::InvalidData(format!(
                    "table '{}': segment {id:010}.sst cannot be opened: {e}",
                    self.table_name
                ))
            })?;
            match self.segment_key_status(&seg) {
                SegmentKeyStatus::Clean => loaded.push(Arc::new(seg)),
                SegmentKeyStatus::Mixed => {
                    return Err(crate::error::StorageError::InvalidData(format!(
                        "table '{}': segment {id} mixes foreign-key rows \
                         (crash residue) — open read-write once to repair",
                        self.table_name
                    )));
                }
                SegmentKeyStatus::AllForeign => {
                    return Err(crate::error::StorageError::InvalidData(format!(
                        "table '{}': segment {id} holds no row of this table \
                         (crash residue) — open read-write once to repair",
                        self.table_name
                    )));
                }
            }
        }
        self.next_segment_id.store(
            state
                .ever_seen
                .iter()
                .copied()
                .chain(on_disk.iter().copied())
                .max()
                .unwrap_or(0)
                + 1,
            Ordering::Relaxed,
        );
        self.segments.store(Arc::new(loaded));
        // 只读者不 compact、不修复 —— 重叠标记不置位（那会引导后续合并写）。
        Ok(())
    }

    /// Returns a cheap `Arc<Vec<ColumnType>>` snapshot of the current column
    /// types. The Arc keeps the snapshot alive even if a concurrent ALTER
    /// swaps in a new one. Index via Deref: `ct[pc]`, `ct.len()`, `ct.get(i)`.
    pub fn col_types(&self) -> Arc<Vec<ColumnType>> {
        self.col_types.load_full()
    }

    pub fn needs_compaction(&self) -> bool {
        self.segs().len() >= COMPACTION_SEGMENT_THRESHOLD
    }

    /// Run one compaction pass (synchronous; called by bg thread or test).
    /// Merges all active segments into one, deduplicating keys and dropping
    /// tombstoned/superseded versions.
    pub fn compact_once(&self) -> Result<()> {
        // 🔒 Round-9: snapshot the merge set UNDER flush_merge_lock. The old
        // shape (snapshot → lock inside merge_segments) let a flush publish a
        // NEWER segment between the snapshot and the merge; the merge output
        // (older data) was then appended at the list TAIL, so point reads
        // (.rev() scan) and later rank-based merges preferred the older
        // version over the newer outside segment — the durable transfer-drift
        // residue.
        let _guard = self.flush_merge_lock.lock();
        let old_segs: Vec<Arc<Segment>> = {
            let segs = self.segs();
            if segs.len() < COMPACTION_SEGMENT_THRESHOLD {
                return Ok(());
            }
            segs.iter().cloned().collect()
        };
        self.merge_segments_locked(old_segs)
    }

    /// Force-merge ALL segments into one, ignoring the count threshold.
    /// Used by the explicit reclamation points (VACUUM, `prepare_for_query`
    /// once the tail has grown to half the base). No-op if < 2 segments.
    /// 🔴 Not for read paths: until 0.18.6 `sync_col_segment_to_sstables`
    /// ran it on any multi-segment table, so one legacy-shaped query rewrote
    /// the whole table.
    pub fn force_compact_all(&self) -> Result<()> {
        // 🔴 0.18.7: said here, before the count check, so VACUUM reports a
        // table whose damaged segment is its only one.
        if let Some(e) = self.merge_refusal() {
            return Err(e);
        }
        // 🔒 Round-9: same lock-first snapshot protocol as compact_once.
        let _guard = self.flush_merge_lock.lock();
        let old_segs: Vec<Arc<Segment>> = {
            let segs = self.segs();
            if segs.len() < 2 {
                return Ok(());
            }
            segs.iter().cloned().collect()
        };
        self.merge_segments_locked(old_segs)
    }

    /// 🔴 checkpoint 用的合并: 不为一个小尾巴重写整张表。
    ///
    /// 最老的一段当"底", 其余是"尾巴"。尾巴比底小得多（不到底的一半）时只合并尾巴自己
    /// —— 写了多少就合并多少; 墓碑留着（它们还得遮住底里的旧版本）。尾巴只有一段就
    /// 什么都不做: 两三段对读路径不算事, 底里的旧行、旧版本留到下一次整体合并再清。
    /// 尾巴不比底小、或者各段差不多大（批量导入那种, 没有可以留守的底）时全部合并
    /// 成一段、清掉墓碑 —— 与 `force_compact_all` 相同。
    ///
    /// 此前 checkpoint 一律 `force_compact_all`: 表里一有两个段就全量重写 —— 10 万行的
    /// 表上插入 2 行再 checkpoint 要 52 ms（全在合并上）, 100 万行约 3.4 s; 自动
    /// checkpoint 和 `close()` 走的也是这一条。之后每写一点、每次 checkpoint 都重来。
    /// 现在 16–20 ms / 15–22 ms, 与表的大小无关（release 实测, 两种代码背靠背）。
    pub fn compact_for_checkpoint(&self) -> Result<()> {
        // 🔒 与其它合并一样先拿锁再取快照（见 compact_once）
        let _guard = self.flush_merge_lock.lock();
        let segs = self.segs();
        if segs.len() < 2 {
            return Ok(());
        }
        let base_rows = segs[0].row_count as u64;
        let tail_rows: u64 = segs[1..].iter().map(|s| s.row_count as u64).sum();
        if tail_rows * 2 < base_rows {
            if segs.len() > 2 {
                let tail: Vec<Arc<Segment>> = segs[1..].to_vec();
                drop(segs);
                self.merge_segments_locked_with_default(tail, None, true)?;
            }
            return Ok(());
        }
        let all: Vec<Arc<Segment>> = segs.iter().cloned().collect();
        drop(segs);
        self.merge_segments_locked(all)
    }

    /// Return the maximum row_id (key & 0xFFFFFFFF) across all segments + buffer.
    /// Used on reopen to initialize next_row_id so new INSERTs don't reuse a
    /// row_id from a previous session (which would collide with existing data).
    /// 🔑 Keys are stored sorted per segment, so this reads ONE 8-byte key per
    /// segment (`last_key_hint`) instead of loading every segment's full keys
    /// array — the O(N) load dominated cold-boot time on large tables
    /// (378ms reopen on a 100K-row edge-preset DB).
    pub fn max_row_id(&self) -> u64 {
        let mut max = self.max_row_id_seen.load(Ordering::Relaxed);
        for (key, _) in self.write_buf.lock().latest_entries() {
            max = max.max(key & 0xFFFFFFFF);
        }
        for seg in self.segs().iter() {
            if let Some(k) = seg.sst.last_key_hint() {
                max = max.max(k & 0xFFFFFFFF);
            }
        }
        max
    }

    /// Shared merge logic: merge `old_segs` into one new segment, dedup keys
    /// (newest version wins), drop tombstones, update manifest + GC old files.
    /// Merge assuming the caller already holds `flush_merge_lock`.
    /// 🔒 Round-9: every caller now snapshots its merge set UNDER the lock
    /// (see compact_once / compact_small_tail / add_column_type) — an
    /// unlocked snapshot could exclude a concurrently-flushed NEWER segment
    /// while the merged output (older data) took the list tail position,
    /// inverting newest-wins.
    fn merge_segments_locked(&self, old_segs: Vec<Arc<Segment>>) -> Result<()> {
        self.merge_segments_locked_with_default(old_segs, None, false)
    }

    /// Tiered compaction: when a much larger base segment exists and the
    /// newer delta segments are small relative to it (< 50% of the base's
    /// rows), merge ONLY the deltas. O(delta) work inside the triggering
    /// query instead of an O(total data) rewrite — bounds the per-query
    /// compaction stall under sustained small-batch insert streams.
    /// Returns true when a tail merge ran; false = caller should fall back
    /// to a full merge (the tail is then large, so a full merge is amortized).
    fn compact_small_tail(&self) -> Result<bool> {
        // 🔒 Round-9: tail selection under flush_merge_lock — see
        // compact_once. A flush publishing a segment between an unlocked
        // snapshot and the merge left the new (newer) segment outside the
        // merge set while the merged output (older data) took the tail
        // position, inverting newest-wins for its keys.
        let _guard = self.flush_merge_lock.lock();
        let segs = self.segs();
        if segs.len() < COMPACTION_SEGMENT_THRESHOLD {
            return Ok(false);
        }
        let base_rows = segs[0].row_count as u64;
        let tail_rows: u64 = segs[1..].iter().map(|s| s.row_count as u64).sum();
        if tail_rows * 2 >= base_rows {
            return Ok(false);
        }
        let old_segs: Vec<Arc<Segment>> = segs[1..].to_vec();
        drop(segs);
        self.merge_segments_locked_with_default(old_segs, None, true)?;
        Ok(true)
    }

    /// The error of a merge that was stopped because a value could not be
    /// read. The old segments are untouched when it is returned.
    fn merge_stopped_error(&self, reason: &str) -> crate::StorageError {
        crate::StorageError::Corruption(format!("{}{reason}", self.merge_stopped_prefix()))
    }

    fn merge_stopped_prefix(&self) -> String {
        format!(
            "table '{}': the merge was stopped and the old segments were kept — ",
            self.table_name
        )
    }

    /// Whether `e` is the error of a merge that was stopped before it wrote
    /// anything (as opposed to one that failed after the new segment was in
    /// place).
    fn merge_was_stopped(&self, e: &crate::StorageError) -> bool {
        matches!(e, crate::StorageError::Corruption(msg) if msg.starts_with(&self.merge_stopped_prefix()))
    }

    /// Merge segments, backfilling the new (last) column with `new_col_default`
    /// instead of NULL for rows from pre-ALTER segments. Used by
    /// `ALTER TABLE ADD COLUMN ... DEFAULT x`.
    fn merge_segments_locked_with_default(
        &self,
        old_segs: Vec<Arc<Segment>>,
        new_col_default: Option<&crate::types::Value>,
        keep_tombstones: bool,
    ) -> Result<()> {
        // 🔴 0.18.7: a merge that forgets rows has not read the damaged
        // segment's versions. Before anything else — with no loaded segment
        // either, so `ALTER TABLE ADD COLUMN` does not widen the table around
        // a file it will not be able to read back. A merge that keeps its
        // tombstones (the tiered tail) forgets nothing and still runs.
        if !keep_tombstones {
            if let Some(e) = self.merge_refusal() {
                return Err(e);
            }
        }
        if old_segs.is_empty() {
            return Ok(());
        }
        // A segment whose values already stopped a merge is not walked again.
        for seg in &old_segs {
            if let Some(reason) = seg.merge_stop_reason() {
                return Err(self.merge_stopped_error(reason));
            }
        }
        // 🚀 顺序读提示：merge 会顺序扫描所有 old segment 的列数据。
        // MADV_SEQUENTIAL 让内核预读 page，减少 merge 时的 page-fault 停顿。
        for seg in &old_segs {
            seg.advise_sequential();
        }
        let col_types = self.col_types.load();
        let old_ids: Vec<u64> = old_segs.iter().map(|s| s.id).collect();
        let ncols = col_types.len();

        let id = self.next_segment_id.fetch_add(1, Ordering::Relaxed);
        let path = self.dir.join(format!("{:010}.sst", id));
        let mut builder = ColumnarSSTableBuilder::new(&path, (**col_types).clone());
        builder.compact_storage = self
            .compact_storage
            .load(std::sync::atomic::Ordering::Relaxed);

        // 🔑 D2 streaming k-way merge: walk the segments' SORTED keys with a
        // heap (smallest key first; the NEWEST segment wins ties, older
        // duplicates drain without emitting), reading each emitted row's
        // columns through the bounded point readers. Merge memory is
        // O(#segments) + the builder's output buffer. The old shape
        // collected EVERY row first — per-row Vec allocations (~180B × 10M
        // ≈ 1.8GB), a seen HashSet over all keys, and whole-column
        // text/vector pre-decodes — peaking at 3.5GB on a 500MB table and
        // 7.1GB on a 1.5GB one (D1 P0).
        for seg in &old_segs {
            seg.sst.load_full_keys()?;
            let _ = seg.sst.load_all_timestamps();
        }

        struct MergeHead {
            key: u64,
            /// Index into old_segs; higher = newer (append order = age).
            rank: u32,
            idx: usize,
            /// Row timestamp (already lazy-loaded above). The equal-key
            /// winner prefers the HIGHEST timestamp — belt-and-braces with
            /// rank: timestamps come from the monotonic write clock, so a
            /// future merge-set-selection regression cannot resurrect an old
            /// version purely via list position (round-9 hardening).
            ts: u64,
        }
        impl PartialEq for MergeHead {
            fn eq(&self, o: &Self) -> bool {
                self.key == o.key && self.rank == o.rank
            }
        }
        impl Eq for MergeHead {}
        impl PartialOrd for MergeHead {
            fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
                Some(self.cmp(o))
            }
        }
        impl Ord for MergeHead {
            // Max-heap inversion: pops the SMALLEST key; among equal keys
            // the LARGEST (ts, rank) — the newest version wins, exactly the
            // old first-seen-wins over a newest-first iteration.
            fn cmp(&self, o: &Self) -> std::cmp::Ordering {
                o.key
                    .cmp(&self.key)
                    .then(self.ts.cmp(&o.ts))
                    .then(self.rank.cmp(&o.rank))
            }
        }

        let mut heap: std::collections::BinaryHeap<MergeHead> =
            std::collections::BinaryHeap::with_capacity(old_segs.len());
        for (rank, seg) in old_segs.iter().enumerate() {
            if seg.sst.num_rows > 0 {
                heap.push(MergeHead {
                    key: seg.sst.row_map.key(0),
                    rank: rank as u32,
                    idx: 0,
                    ts: seg.sst.row_map.timestamp_loaded(0),
                });
            }
        }

        let mut row_bytes: Vec<Vec<u8>> = Vec::with_capacity(ncols);
        let mut row_nulls: Vec<bool> = Vec::with_capacity(ncols);
        while let Some(head) = heap.pop() {
            let key = head.key;
            let seg = &old_segs[head.rank as usize];
            let ts = seg.sst.row_map.timestamp_loaded(head.idx);
            let deleted = seg.sst.row_map.is_deleted(head.idx);
            // 🔴 A row whose key is not this table's (see
            // row_key_belongs_to_table) is never emitted — the merge is the
            // repair path for a corrupted segment, and its columns may be torn.
            if self.row_key_belongs_to_table(key) && (!deleted || keep_tombstones) {
                row_bytes.clear();
                row_nulls.clear();
                if deleted {
                    // Tiered merge keeps the tombstone: width-correct NULL
                    // placeholders (values are never read, but the builder's
                    // column buffers must stay in sync with num_rows).
                    for ct in col_types.iter().take(ncols) {
                        row_bytes.push(null_placeholder(Some(ct)).to_vec());
                        row_nulls.push(true);
                    }
                } else {
                    for ci in 0..ncols {
                        encode_column_raw(
                            seg,
                            head.idx,
                            ci,
                            &col_types,
                            new_col_default,
                            &mut row_bytes,
                            &mut row_nulls,
                        )
                        .map_err(|e| {
                            let reason = e.to_string();
                            seg.note_merge_stop(reason.clone());
                            self.merge_stopped_error(&reason)
                        })?;
                    }
                }
                let slices: Vec<&[u8]> = row_bytes.iter().map(|b| b.as_slice()).collect();
                builder.add_values_raw_with_nulls(key, ts, deleted, &slices, &row_nulls)?;
            }
            let next = head.idx + 1;
            if next < seg.sst.num_rows {
                heap.push(MergeHead {
                    key: seg.sst.row_map.key(next),
                    rank: head.rank,
                    idx: next,
                    ts: seg.sst.row_map.timestamp_loaded(next),
                });
            }
            // Drain older duplicates of the same key (newest already
            // handled above — emit or drop decided there).
            while heap.peek().is_some_and(|h| h.key == key) {
                let dup = heap.pop().unwrap();
                let dseg = &old_segs[dup.rank as usize];
                let dnext = dup.idx + 1;
                if dnext < dseg.sst.num_rows {
                    heap.push(MergeHead {
                        key: dseg.sst.row_map.key(dnext),
                        rank: dup.rank,
                        idx: dnext,
                        ts: dseg.sst.row_map.timestamp_loaded(dnext),
                    });
                }
            }
        }
        builder.finish()?;

        let new_seg = Arc::new(Segment::open(&path, id)?);

        // A full merge produces one deduped segment — cross-segment overlap
        // is gone. Tail merges (keep_tombstones) keep the flag: base∩tail
        // overlap may persist. 🔒 Round-10: the empty-check and the flag
        // clear share ONE write_buf critical section, and overlapping
        // appends set the flag inside their own write_buf section
        // (append_rows_marked / append_row_ref_marked / append_tombstone) —
        // previously an unlocked note_overlapping_write could land between
        // the check and the clear, and the flag was lost while the
        // overlapping row flushed right after (scans double-counted it).
        if !keep_tombstones {
            let buf = self.write_buf.lock();
            if buf.num_rows == 0 {
                self.overlap_possible
                    .store(false, std::sync::atomic::Ordering::Release);
            }
        }
        // Record compaction in manifest FIRST (crash safety), then swap memory.
        self.manifest
            .lock()
            .record_compaction(self.table_id, id, &old_ids)?;
        {
            let old_set: std::collections::HashSet<u64> = old_ids.iter().copied().collect();
            let mut new_list: Vec<Arc<Segment>> = self
                .segs()
                .iter()
                .filter(|s| !old_set.contains(&s.id))
                .cloned()
                .collect();
            new_list.push(new_seg);
            self.segments.store(Arc::new(new_list));
        }

        // NOTE: do NOT clear col_caches of segments here. This merge replaced
        // only old_segs (already swapped out of the list); untouched segments
        // (e.g. the tiered base) hold immutable data whose decoded caches stay
        // valid. Clearing them forced a full re-decode of the base on every
        // scan under sustained writes (filter 5ms → 50ms). Memory hygiene is
        // handled by trim_col_cache_to_budget at the statement boundary.
        // GC: retire old ids in the manifest now, defer the physical file
        // deletion to the next sync point (sync_manifest). Deleting before the
        // manifest record is durable could leave a power-loss recovery with
        // active ids whose files are gone. Inline sync bounds disk usage when
        // checkpoints are far apart.
        self.manifest.lock().record_gc(self.table_id, &old_ids)?;
        {
            let mut gc = self.pending_gc.lock();
            gc.extend(old_ids.iter().copied());
            if gc.len() >= 32 {
                drop(gc);
                let _ = self.sync_manifest();
            }
        }
        Ok(())
    }

    /// Segment directory (for dataset export to open pinned-but-merged
    /// segment files directly).
    pub fn dir_path(&self) -> std::path::PathBuf {
        self.dir.clone()
    }

    /// Whether a dataset-GC filter has been installed (idempotent install).
    pub fn gc_filter_installed(&self) -> bool {
        self.gc_filter.read().is_some()
    }

    /// 🔖 Install the dataset-GC filter (see the field doc).
    pub fn set_gc_filter(&self, f: std::sync::Arc<dyn Fn(u64) -> bool + Send + Sync>) {
        *self.gc_filter.write() = Some(f);
    }

    /// Durability point: fsync the manifest, then physically delete retired
    /// segment files. Called from CHECKPOINT/flush/close and inline when
    /// pending file deletions pile up.
    /// 🔖 Dataset-protected ids are held back (re-queued) instead of deleted.
    pub fn sync_manifest(&self) -> Result<()> {
        {
            let mut m = self.manifest.lock();
            m.sync()?;
        }
        let to_delete: Vec<u64> = std::mem::take(&mut *self.pending_gc.lock());
        let filter = self.gc_filter.read().clone();
        let (deletable, held): (Vec<u64>, Vec<u64>) = match &filter {
            Some(f) => to_delete.into_iter().partition(|id| !f(*id)),
            None => (to_delete, Vec::new()),
        };
        if !held.is_empty() {
            self.pending_gc.lock().extend(held);
        }
        for oid in &deletable {
            let p = self.dir.join(format!("{:010}.sst", oid));
            let _ = std::fs::remove_file(p);
        }
        Ok(())
    }

    /// 🔴 0.18.8: give up the segments the manifest lists whose files are
    /// gone — `ALTER TABLE … FORGET MISSING SEGMENTS`. From here on their
    /// rows are not the table's: the manifest says so (one `GcCompleted`
    /// record, made durable before anything else follows), no file is
    /// touched, and the table takes new rows again.
    ///
    /// Returns the ids given up, and those whose file is back after all: a
    /// file that reappeared while the database was open is not loaded and not
    /// given up — closing and opening the database loads it.
    pub(crate) fn forget_missing_segments(&self) -> Result<(Vec<u64>, Vec<u64>)> {
        let _guard = self.flush_merge_lock.lock();
        self.refresh_segment_damage();
        let (mut gone, mut back) = (Vec::new(), Vec::new());
        {
            let listed = self.unopenable_segments.lock();
            for s in listed.iter().filter(|s| s.kind == UnopenableKind::Missing) {
                if self.dir.join(format!("{:010}.sst", s.id)).exists() {
                    back.push(s.id);
                } else {
                    gone.push(s.id);
                }
            }
        }
        if gone.is_empty() {
            return Ok((gone, back));
        }
        {
            let mut m = self.manifest.lock();
            m.record_gc(self.table_id, &gone)?;
            m.sync()?;
        }
        let given_up = gone.clone();
        self.retain_unopenable_segments(|s| {
            !(s.kind == UnopenableKind::Missing && given_up.contains(&s.id))
        });
        Ok((gone, back))
    }

    /// 🔴 0.18.8: files that are back for segments this table gave up. They
    /// are not part of the table and are left alone; `doctor()` says they are
    /// there.
    pub(crate) fn given_up_files_back(&self) -> Vec<u64> {
        let state = self.manifest.lock().table_snapshot(self.table_id);
        state
            .forgotten
            .iter()
            .copied()
            .filter(|id| self.dir.join(format!("{:010}.sst", id)).exists())
            .collect()
    }
}

#[cfg(test)]
mod budget_tests {
    use super::*;

    /// col_cache byte budget: decoded columns accumulate up to the budget,
    /// then trim_col_cache_to_budget clears them (RSS no longer tracks data
    /// size on scan-heavy workloads).
    #[test]
    fn col_cache_budget_trims_decoded_columns() {
        let dir = tempfile::tempdir().unwrap();
        let col_types = vec![
            crate::types::ColumnType::Integer,
            crate::types::ColumnType::Timestamp,
        ];
        let store = ColSegmentStore::create(dir.path(), "t", col_types, None).unwrap();
        // Tiny budget so the test triggers without MBs of data (bypasses the
        // 1MB floor in set_col_cache_budget, which only guards config misuse).
        store
            .col_cache_budget_bytes
            .store(64 * 1024, std::sync::atomic::Ordering::Relaxed);

        // 30K rows × 8-byte BIGINT ≈ 240KB decoded — well over the 64KB budget.
        let rows: Vec<(u64, u64, Vec<crate::types::Value>)> = (0..30_000u64)
            .map(|i| {
                (
                    i,
                    i,
                    vec![
                        crate::types::Value::Integer(i as i64),
                        crate::types::Value::Timestamp(crate::types::Timestamp::from_micros(
                            i as i64 * 7,
                        )),
                    ],
                )
            })
            .collect();
        store.append_rows(&rows).unwrap();
        store.flush_buffer().unwrap();

        // Populate col_cache the way a scan-shaped query does.
        let segs = store.segments_snapshot();
        assert!(!segs.is_empty(), "flush must materialize a segment");
        for seg in &segs {
            let _ = seg.read_fixed_cached(1);
        }
        let total: usize = segs.iter().map(|s| s.cached_col_bytes()).sum();
        assert!(
            total > 64 * 1024,
            "decoded cache should exceed the 64KB budget, got {total}B"
        );

        // Under a higher budget no trim happens.
        store
            .col_cache_budget_bytes
            .store(usize::MAX / 2, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(store.trim_col_cache_to_budget(), 0);

        // Over the budget: trim clears every segment's cache.
        store
            .col_cache_budget_bytes
            .store(64 * 1024, std::sync::atomic::Ordering::Relaxed);
        let freed = store.trim_col_cache_to_budget();
        assert_eq!(freed, total, "trim must report the bytes it cleared");
        let after: usize = segs.iter().map(|s| s.cached_col_bytes()).sum();
        assert_eq!(after, 0, "trim must clear all decoded col caches");
        assert_eq!(
            store.trim_col_cache_to_budget(),
            0,
            "second trim is a no-op"
        );
    }
}

#[cfg(test)]
mod tiered_tests {
    use super::*;

    fn store(dir: &tempfile::TempDir) -> Arc<ColSegmentStore> {
        let col_types = vec![
            crate::types::ColumnType::Integer,
            crate::types::ColumnType::Text,
        ];
        ColSegmentStore::create(dir.path(), "t", col_types, None).unwrap()
    }

    fn rows(start: u64, n: u64, ts: u64) -> Vec<(u64, u64, Vec<crate::types::Value>)> {
        (start..start + n)
            .map(|i| {
                (
                    i,
                    ts,
                    vec![
                        crate::types::Value::Integer(i as i64 * 10),
                        crate::types::Value::Text(format!("v{}", i).into()),
                    ],
                )
            })
            .collect()
    }

    /// The resurrection hazard: a tombstone in a delta segment whose live row
    /// lives in the BASE must survive a tiered tail merge.
    #[test]
    fn tail_merge_preserves_delete_of_base_row() {
        let dir = tempfile::tempdir().unwrap();
        let st = store(&dir);
        // base: 1000 rows, then two small deltas → 3 segments.
        st.append_rows(&rows(1, 1000, 1)).unwrap();
        st.flush_buffer().unwrap();
        st.append_rows(&rows(1001, 100, 2)).unwrap();
        st.flush_buffer().unwrap();
        // Delete a BASE row (id 5) with a newer timestamp.
        st.append_tombstone(5, 9).unwrap();
        st.append_rows(&rows(1101, 50, 3)).unwrap();
        st.flush_buffer().unwrap(); // 4th segment: [base1000, d100, d50+tomb]
        assert!(st.segs().len() >= 3);

        st.prepare_for_query().unwrap();

        // Tail (150+1 rows) < 50% of base (1000) → tiered path taken.
        assert!(
            st.segs().len() >= 2,
            "tiered merge must keep the base segment"
        );
        assert!(
            st.get(5).is_none(),
            "deleted base row must stay deleted after tail merge"
        );
        assert_eq!(st.count_live_rows(), 1000 + 100 + 50 - 1);
        // Rows from every segment still readable.
        assert!(st.get(1).is_some() && st.get(1001).is_some() && st.get(1150).is_some());
    }

    /// An UPDATE (newer version of a base key) in a delta keeps shadowing the
    /// base after a tiered merge.
    #[test]
    fn tail_merge_keeps_newest_version_wins() {
        let dir = tempfile::tempdir().unwrap();
        let st = store(&dir);
        st.append_rows(&rows(1, 1000, 1)).unwrap();
        st.flush_buffer().unwrap();
        st.append_rows(&rows(1001, 100, 2)).unwrap();
        st.flush_buffer().unwrap();
        // Overwrite base key 7 with a newer version (ts=8).
        st.append_rows(&[(
            7,
            8,
            vec![
                crate::types::Value::Integer(77777),
                crate::types::Value::Text("updated".into()),
            ],
        )])
        .unwrap();
        st.append_rows(&rows(1101, 50, 3)).unwrap();
        st.flush_buffer().unwrap();

        st.prepare_for_query().unwrap();

        let row = st.get(7).expect("row must exist");
        assert_eq!(row[0], crate::types::Value::Integer(77777));
        assert_eq!(row[1], crate::types::Value::Text("updated".into()));
        assert_eq!(st.count_live_rows(), 1000 + 100 + 50); // no duplicate key 7
    }

    /// A large tail (≥ 50% of base) falls back to the full merge: one segment,
    /// tombstones physically dropped.
    #[test]
    fn large_tail_falls_back_to_full_merge() {
        let dir = tempfile::tempdir().unwrap();
        let st = store(&dir);
        st.append_rows(&rows(1, 100, 1)).unwrap();
        st.flush_buffer().unwrap();
        st.append_rows(&rows(101, 150, 2)).unwrap();
        st.flush_buffer().unwrap();
        st.append_rows(&rows(251, 150, 3)).unwrap();
        st.flush_buffer().unwrap();
        assert_eq!(st.segs().len(), 3);

        st.prepare_for_query().unwrap();

        assert_eq!(st.segs().len(), 1, "tail ≥ 50% of base → full compaction");
        assert_eq!(st.count_live_rows(), 400);
    }

    /// Sustained small batches: segment count stays bounded by tail merges
    /// without any full rewrite (base row count unchanged ⇒ base untouched).
    #[test]
    fn sustained_small_batches_never_rewrite_base() {
        let dir = tempfile::tempdir().unwrap();
        let st = store(&dir);
        st.append_rows(&rows(1, 10_000, 1)).unwrap();
        st.flush_buffer().unwrap();
        let base_id = st.segs()[0].id;

        for b in 0..20 {
            st.append_rows(&rows(10_001 + b * 100, 100, 2 + b)).unwrap();
            st.flush_buffer().unwrap();
            st.prepare_for_query().unwrap(); // tiered compaction kicks in at ≥3
            assert!(
                st.segs().len() < COMPACTION_SEGMENT_THRESHOLD + 2,
                "segment count must stay bounded (got {})",
                st.segs().len()
            );
            assert_eq!(
                st.segs()[0].id,
                base_id,
                "base segment must never be rewritten"
            );
        }
        assert_eq!(st.count_live_rows(), 10_000 + 20 * 100);
        assert!(st.get(1).is_some() && st.get(12_000).is_some());
    }
}

#[cfg(test)]
mod manifest_durability_tests {
    use super::*;

    fn fresh(dir: &tempfile::TempDir) -> Arc<ColSegmentStore> {
        let col_types = vec![
            crate::types::ColumnType::Integer,
            crate::types::ColumnType::Text,
        ];
        ColSegmentStore::create(dir.path(), "t", col_types, None).unwrap()
    }

    fn rows(start: u64, n: u64, ts: u64) -> Vec<(u64, u64, Vec<crate::types::Value>)> {
        (start..start + n)
            .map(|i| {
                (
                    i,
                    ts,
                    vec![
                        crate::types::Value::Integer(i as i64 * 10),
                        crate::types::Value::Text(format!("v{}", i).into()),
                    ],
                )
            })
            .collect()
    }

    fn sst_ids(dir: &std::path::Path) -> Vec<u64> {
        let mut v = Vec::new();
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if name.ends_with(".sst") {
                if let Ok(id) = name.trim_end_matches(".sst").parse::<u64>() {
                    v.push(id);
                }
            }
        }
        v.sort_unstable();
        v
    }

    /// Manifest records are deferred-fsync: a crash after flush_buffer (file
    /// fsync'd, manifest record only in page cache) must recover the segment
    /// via orphan adoption.
    #[test]
    fn reopen_adopts_orphan_segment_after_unsynced_manifest() {
        let dir = tempfile::tempdir().unwrap();
        {
            let st = fresh(&dir);
            st.append_rows(&rows(1, 100, 1)).unwrap();
            st.flush_buffer().unwrap();
            st.append_rows(&rows(101, 50, 2)).unwrap();
            st.flush_buffer().unwrap();
            // NO sync_manifest — simulates crash before the durability point.
        } // drop without close

        let st2 = fresh(&dir);
        st2.recover_from_disk();
        assert_eq!(
            st2.count_live_rows(),
            150,
            "orphan segments must be adopted"
        );
        assert!(st2.get(1).is_some() && st2.get(150).is_some());
    }

    /// Tail merge retires old ids but defers file deletion to sync_manifest.
    /// Before sync: files linger (recovery must ignore them via ever_seen).
    /// After sync: files physically deleted. Either way data is correct.
    #[test]
    fn retired_files_survive_until_sync_then_delete() {
        let dir = tempfile::tempdir().unwrap();
        let st = fresh(&dir);
        st.append_rows(&rows(1, 1000, 1)).unwrap();
        st.flush_buffer().unwrap();
        st.append_rows(&rows(1001, 100, 2)).unwrap();
        st.flush_buffer().unwrap();
        st.append_rows(&rows(1101, 100, 3)).unwrap();
        st.flush_buffer().unwrap();
        let before = sst_ids(&store_dir(&st));

        st.prepare_for_query().unwrap(); // tiered merge retires the two tails
        let after_merge = sst_ids(&store_dir(&st));
        assert!(
            after_merge.len() > 1 || before.len() > 2,
            "retired files must still exist before sync (got {:?} → {:?})",
            before,
            after_merge
        );
        assert_eq!(st.count_live_rows(), 1200);

        st.sync_manifest().unwrap();
        let after_sync = sst_ids(&store_dir(&st));
        assert_eq!(
            after_sync.len(),
            2,
            "sync must delete retired files: {after_sync:?}"
        );
        assert_eq!(st.count_live_rows(), 1200);

        // Reopen: everything consistent.
        let st2 = fresh(&dir);
        st2.recover_from_disk();
        assert_eq!(st2.count_live_rows(), 1200);
        assert_eq!(sst_ids(&store_dir(&st2)).len(), 2);
    }

    fn store_dir(st: &ColSegmentStore) -> std::path::PathBuf {
        st.dir.clone()
    }
}

#[cfg(test)]
mod projected_tests {
    use super::*;
    use crate::types::Value;

    /// C1: projected multi-column point read must agree with the full-row
    /// get() on every column, before AND after flush_buffer.
    #[test]
    fn projected_multi_matches_full_row() {
        let dir = tempfile::TempDir::new().unwrap();
        let col_types = vec![
            crate::types::ColumnType::Integer,
            crate::types::ColumnType::Text,
            crate::types::ColumnType::Float,
        ];
        let store = ColSegmentStore::create(dir.path(), "t", col_types, None).unwrap();
        let rows: Vec<(u64, u64, Vec<Value>)> = (0..20u64)
            .map(|i| {
                (
                    (7u64 << 32) | i,
                    i,
                    vec![
                        Value::Integer(i as i64),
                        Value::Text(crate::types::ArcString::from(format!("row-{i}"))),
                        Value::Float(i as f64),
                    ],
                )
            })
            .collect();
        store.append_rows(&rows).unwrap();

        let check = |stage: &str| {
            for i in [0u64, 1, 7, 19] {
                let key = (7u64 << 32) | i;
                let full = store.get(key).expect(stage);
                let proj = store.get_projected_multi(key, &[0, 1, 2]).expect(stage);
                assert_eq!(full[1], proj[1], "{stage}: name mismatch at {i}");
                match (&full[2], &proj[2]) {
                    (Value::Float(a), Value::Float(b)) => {
                        assert!((a - b).abs() < 1e-9, "{stage}: float mismatch at {i}")
                    }
                    other => panic!("{stage}: {other:?}"),
                }
                let name_only = store.get_projected_multi(key, &[1]).expect(stage);
                assert_eq!(full[1], name_only[0], "{stage}: single-col mismatch at {i}");
            }
        };
        check("buffered");
        store.flush_buffer().unwrap();
        check("on-disk");

        // Absent key → None (not a Null row).
        assert!(store
            .get_projected_multi((7u64 << 32) | 999, &[1])
            .is_none());
    }
}

#[cfg(test)]
mod merge_stream_tests {
    use super::*;
    use crate::types::Value;

    /// 🔒 D2 streaming merge: multi-segment compaction must dedup newest-wins,
    /// drop tombstones, preserve NULLs, and round-trip every column family
    /// (fixed / bool / text / vector), plus the ALTER DEFAULT backfill for
    /// rows from pre-ALTER segments.
    #[test]
    fn streaming_merge_full_semantics() {
        let dir = tempfile::TempDir::new().unwrap();
        let col_types = vec![
            crate::types::ColumnType::Integer,
            crate::types::ColumnType::Boolean,
            crate::types::ColumnType::Text,
            crate::types::ColumnType::Float,
        ];
        let store = ColSegmentStore::create(dir.path(), "t", col_types.clone(), None).unwrap();
        let k = |r: u64| (3u64 << 32) | r;

        // Segment 1: rows 1..=5. Row 3 text NULL, row 4 bool false.
        store
            .append_rows(&[
                (
                    k(1),
                    1,
                    vec![
                        Value::Integer(10),
                        Value::Bool(true),
                        Value::Text("alpha".into()),
                        Value::Float(1.5),
                    ],
                ),
                (
                    k(2),
                    2,
                    vec![
                        Value::Integer(20),
                        Value::Bool(false),
                        Value::Text("beta".into()),
                        Value::Float(2.5),
                    ],
                ),
                (
                    k(3),
                    3,
                    vec![
                        Value::Integer(30),
                        Value::Bool(true),
                        Value::Null,
                        Value::Float(3.5),
                    ],
                ),
                (
                    k(4),
                    4,
                    vec![
                        Value::Integer(40),
                        Value::Bool(false),
                        Value::Text("delta".into()),
                        Value::Null,
                    ],
                ),
                (
                    k(5),
                    5,
                    vec![
                        Value::Null,
                        Value::Bool(true),
                        Value::Text("epsilon".into()),
                        Value::Float(5.5),
                    ],
                ),
            ])
            .unwrap();
        store.flush_buffer().unwrap();

        // Segment 2: overwrite row 2 (newer), add row 6, delete row 5.
        store
            .append_rows(&[
                (
                    k(2),
                    7,
                    vec![
                        Value::Integer(99),
                        Value::Bool(true),
                        Value::Text("beta-v2".into()),
                        Value::Float(9.5),
                    ],
                ),
                (
                    k(6),
                    8,
                    vec![
                        Value::Integer(60),
                        Value::Bool(false),
                        Value::Text("zeta".into()),
                        Value::Float(6.5),
                    ],
                ),
            ])
            .unwrap();
        store.append_tombstone(k(5), 9).unwrap();
        store.flush_buffer().unwrap();

        // Segment 3: one more row (forces a real 3-way merge).
        store
            .append_rows(&[(
                k(7),
                10,
                vec![
                    Value::Integer(70),
                    Value::Null,
                    Value::Null,
                    Value::Float(7.5),
                ],
            )])
            .unwrap();
        store.flush_buffer().unwrap();

        store.force_compact_all().unwrap();

        // Newest-wins dedup, tombstone drop, all values intact.
        let expect: Vec<(u64, Vec<Value>)> = vec![
            (
                k(1),
                vec![
                    Value::Integer(10),
                    Value::Bool(true),
                    Value::Text("alpha".into()),
                    Value::Float(1.5),
                ],
            ),
            (
                k(2),
                vec![
                    Value::Integer(99),
                    Value::Bool(true),
                    Value::Text("beta-v2".into()),
                    Value::Float(9.5),
                ],
            ),
            (
                k(3),
                vec![
                    Value::Integer(30),
                    Value::Bool(true),
                    Value::Null,
                    Value::Float(3.5),
                ],
            ),
            (
                k(4),
                vec![
                    Value::Integer(40),
                    Value::Bool(false),
                    Value::Text("delta".into()),
                    Value::Null,
                ],
            ),
            (
                k(6),
                vec![
                    Value::Integer(60),
                    Value::Bool(false),
                    Value::Text("zeta".into()),
                    Value::Float(6.5),
                ],
            ),
            (
                k(7),
                vec![
                    Value::Integer(70),
                    Value::Null,
                    Value::Null,
                    Value::Float(7.5),
                ],
            ),
        ];
        for (key, want) in &expect {
            let got = store.get(*key).expect("row present after merge");
            assert_eq!(got.len(), want.len(), "col count for {key}");
            for (ci, (g, w)) in got.iter().zip(want.iter()).enumerate() {
                let ok = match (g, w) {
                    (Value::Float(a), Value::Float(b)) => (a - b).abs() < 1e-9,
                    _ => g == w,
                };
                assert!(ok, "key {key} col {ci}: got {g:?} want {w:?}");
            }
        }
        assert!(store.get(k(5)).is_none(), "tombstoned row must be gone");
        // Exactly one segment now, with the deduped row count.
        assert_eq!(store.segment_count(), 1);
        let n = store.scan().count() as u64;
        assert_eq!(n, expect.len() as u64, "scan count after merge");
    }

    /// Vector columns must survive a multi-segment merge (the old fixed-only
    /// fast path silently dropped them; the streaming reader re-encodes).
    #[test]
    fn streaming_merge_vector_columns() {
        let dir = tempfile::TempDir::new().unwrap();
        let col_types = vec![
            crate::types::ColumnType::Integer,
            crate::types::ColumnType::Tensor(3),
        ];
        let store = ColSegmentStore::create(dir.path(), "t", col_types.clone(), None).unwrap();
        let k = |r: u64| (5u64 << 32) | r;
        let v = |a: f32, b: f32, c: f32| Value::Vector(crate::types::ArcVec::new(vec![a, b, c]));

        store
            .append_rows(&[
                (k(1), 1, vec![Value::Integer(1), v(1.0, 2.0, 3.0)]),
                (k(2), 2, vec![Value::Integer(2), Value::Null]),
            ])
            .unwrap();
        store.flush_buffer().unwrap();
        store
            .append_rows(&[(k(3), 3, vec![Value::Integer(3), v(9.0, 8.0, 7.0)])])
            .unwrap();
        store.flush_buffer().unwrap();
        store.force_compact_all().unwrap();

        let got = store.get(k(1)).unwrap();
        match &got[1] {
            Value::Vector(vec) => {
                assert_eq!(&vec.0[..], &[1.0f32, 2.0, 3.0][..]);
            }
            other => panic!("vector lost in merge: {other:?}"),
        }
        assert!(matches!(store.get(k(2)).unwrap()[1], Value::Null));
        match &store.get(k(3)).unwrap()[1] {
            Value::Vector(vec) => {
                assert_eq!(&vec.0[..], &[9.0f32, 8.0, 7.0][..]);
            }
            other => panic!("vector lost in merge: {other:?}"),
        }
    }
}

#[cfg(test)]
mod blob_gap_tests {
    use super::*;

    /// Isolate scan_i64_filtered_limit's blob decode: WHERE int filter with a
    /// blob column in the projection.
    #[test]
    fn scan_i64_filtered_limit_decodes_blob() {
        let dir = tempfile::tempdir().unwrap();
        let col_types = vec![
            crate::types::ColumnType::Integer,
            crate::types::ColumnType::Text,
            crate::types::ColumnType::Blob,
        ];
        let store = ColSegmentStore::create(dir.path(), "t", col_types.clone(), None).unwrap();
        use crate::types::{ArcBytes, Value};
        for id in 1u64..=2 {
            store
                .append_row_ref(
                    id,
                    1700000000 + id,
                    &[
                        Value::Integer(id as i64),
                        Value::Text("hello".into()),
                        Value::Blob(ArcBytes::new(vec![0x0a, 0x0b, 0x0c, 0x0d])),
                    ],
                )
                .unwrap();
        }
        store.flush_buffer().unwrap();

        let rows = store.scan_i64_filtered_limit(0, &[0, 1, 2], &|v| v == Some(1), 10);
        assert_eq!(rows.len(), 1, "one row matches id=1");
        let (_, row) = &rows[0];
        assert!(
            matches!(row[2], Value::Blob(_)),
            "blob decoded, got {:?}",
            row[2]
        );
        if let Value::Blob(b) = &row[2] {
            assert_eq!(b.as_slice(), &[0x0a, 0x0b, 0x0c, 0x0d]);
        }
    }
}

#[cfg(test)]
mod buffer_filter_tests {
    use super::*;
    use crate::sql::ast::BinaryOperator as B;

    fn matches(v: &Value, op: B, t: &Value) -> bool {
        ColSegmentStore::buf_value_matches(Some(v), &op, t)
    }

    /// The buffered-row predicate must agree with the segment side for every
    /// cell kind. Integers beyond 2^53 are the regression: as f64, 2^53 + 1
    /// and 2^53 + 2 are indistinguishable from 2^53.
    #[test]
    fn buffered_rows_compare_integers_exactly_like_segments() {
        let p = 1i64 << 53;
        for (v, t, op, want) in [
            (p, p, B::Eq, true),
            (p + 1, p, B::Eq, false),
            (p, p + 1, B::Eq, false),
            (p + 2, p, B::Eq, false),
            (p + 2, p, B::Gt, true),
            (p + 2, p, B::Ge, true),
            (p + 1, p + 2, B::Lt, true),
            (p + 1, p + 1, B::Ne, false),
            (-(p + 1), -p, B::Eq, false),
            (-(p + 1), -(p + 1), B::Eq, true),
            (i64::MAX, i64::MAX - 1, B::Gt, true),
            (i64::MIN, i64::MIN + 1, B::Lt, true),
        ] {
            assert_eq!(
                matches(&Value::Integer(v), op.clone(), &Value::Integer(t)),
                want,
                "{v} {op:?} {t}"
            );
        }
    }

    /// Every other cell kind: buffered value against the typed literal,
    /// including the engine rule for types that cannot be compared (`<>`
    /// holds, nothing else does) and NULL never matching on either side.
    #[test]
    fn buffered_rows_follow_the_cell_rules_for_every_kind() {
        let ts = |micros: i64| Value::Timestamp(crate::types::Timestamp::from_micros(micros));
        let blob = |b: &[u8]| Value::Blob(crate::types::ArcBytes(std::sync::Arc::from(b.to_vec())));
        let big = 1i64 << 53;
        for (v, t, op, want) in [
            // TIMESTAMP: micros compared exactly, against a timestamp or an
            // integer literal
            (ts(big + 1), ts(big), B::Eq, false),
            (ts(big + 1), ts(big), B::Gt, true),
            (ts(7), Value::Integer(7), B::Eq, true),
            (ts(7), Value::Integer(8), B::Lt, true),
            // FLOAT column
            (Value::Float(1.5), Value::Integer(2), B::Lt, true),
            (Value::Float(2.0), Value::Integer(2), B::Eq, true),
            (Value::Float(f64::NAN), Value::Float(0.0), B::Eq, false),
            // BOOLEAN column against numeric literals (TRUE = 1 / FALSE = 0)
            (Value::Bool(true), Value::Integer(1), B::Eq, true),
            (Value::Bool(false), Value::Integer(1), B::Eq, false),
            (Value::Bool(false), Value::Float(0.0), B::Eq, true),
            (Value::Bool(true), Value::Bool(true), B::Eq, true),
            // TEXT / BLOB
            (Value::text_from("b"), Value::text_from("a"), B::Gt, true),
            (Value::text_from("a"), Value::text_from("a"), B::Eq, true),
            (blob(&[1, 2]), blob(&[1, 3]), B::Lt, true),
            (blob(&[1, 2]), blob(&[1, 2]), B::Eq, true),
            // Types that cannot be compared
            (Value::text_from("a"), Value::Integer(1), B::Ne, true),
            (Value::text_from("a"), Value::Integer(1), B::Eq, false),
            (Value::Integer(1), Value::text_from("1"), B::Ne, true),
            (Value::Integer(1), Value::text_from("1"), B::Lt, false),
            // NULL never matches, on either side
            (Value::Integer(1), Value::Null, B::Ne, false),
            (Value::Null, Value::Integer(1), B::Ne, false),
        ] {
            assert_eq!(matches(&v, op.clone(), &t), want, "{v:?} {op:?} {t:?}");
        }
        // A missing cell (column absent from the row) never matches either.
        assert!(!ColSegmentStore::buf_value_matches(
            None,
            &B::Ne,
            &Value::Integer(1)
        ));
    }
}

/// Two ascending vectors into one ascending vector (equal keys kept twice —
/// only membership matters to the caller). Concatenates when they do not
/// interleave, which is the common shape.
fn merge_sorted_u64(a: Vec<u64>, b: Vec<u64>) -> Vec<u64> {
    if a.is_empty() {
        return b;
    }
    if b.is_empty() {
        return a;
    }
    if *a.last().unwrap() <= b[0] {
        let mut a = a;
        a.extend(b);
        return a;
    }
    if *b.last().unwrap() <= a[0] {
        let mut b = b;
        b.extend(a);
        return b;
    }
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        if a[i] <= b[j] {
            out.push(a[i]);
            i += 1;
        } else {
            out.push(b[j]);
            j += 1;
        }
    }
    out.extend_from_slice(&a[i..]);
    out.extend_from_slice(&b[j..]);
    out
}

/// `0..n` without the ascending, distinct indexes in `gone`: the stretches
/// between them are moved in one piece each, so the cost is that of the
/// filling plus one pass of moves.
fn rows_without(n: usize, gone: &[usize]) -> Vec<u32> {
    let mut rows: Vec<u32> = (0..n as u32).collect();
    if gone.is_empty() {
        return rows;
    }
    let mut write = 0usize;
    let mut start = 0usize;
    for &g in gone {
        if g > start {
            rows.copy_within(start..g, write);
            write += g - start;
        }
        start = g + 1;
    }
    if start < n {
        rows.copy_within(start..n, write);
    }
    rows.truncate(n - gone.len());
    rows
}

/// 按 key 升序走过一份段快照里的活行 —— 每个 key 只取最新版本, 跳过墓碑。
/// [`ColSegmentStore::for_each_key_order_row`] 就是在它上面走的; 需要一行一行往下走、
/// 中途可能停下的调用方（`MoteDB::scan_table_rows_streaming`）直接用它。
///
/// 只记位置, 不持有段: 每一步都把建立时的那份快照传回来（`next_position(&segs)`）。
pub(crate) struct KeyOrderCursor {
    state: KeyOrderState,
}

enum KeyOrderState {
    /// 各段 key 区间不重叠且逐段升高（只追加的表的常态）: 从老到新顺序走就是 key 序。
    Sequential { s: usize, i: usize },
    /// 段之间 key 有重叠: k 路归并。
    Merge {
        heap: std::collections::BinaryHeap<std::cmp::Reverse<(u64, u32, u32)>>,
        current_key: Option<u64>,
    },
}

impl KeyOrderCursor {
    /// 堆项编码: 段序号、行号都是越大越新, 取反后 `Reverse` 堆里新版本排在前面。
    #[inline]
    fn newest_first(seg_idx: usize, row_idx: usize) -> (u32, u32) {
        (u32::MAX - seg_idx as u32, u32::MAX - row_idx as u32)
    }

    pub(crate) fn new(segs: &[Arc<Segment>]) -> Self {
        // row_map.key() needs the segment's key array (cached per segment).
        for seg in segs {
            let _ = seg.sst.load_full_keys();
        }
        // 🚀 Key ranges disjoint and rising: concatenating the segments
        // oldest→newest IS key order.
        let disjoint = segs.windows(2).all(|w| {
            let (a, b) = (&w[0].sst, &w[1].sst);
            a.num_rows == 0 || b.num_rows == 0 || a.row_map.key(a.num_rows - 1) < b.row_map.key(0)
        });
        if disjoint {
            return Self {
                state: KeyOrderState::Sequential { s: 0, i: 0 },
            };
        }
        // 🚀 k-way merge. Heap entries order by (key asc, segment NEWEST
        // first, row DESC): the first entry popped for a key is its live
        // version; every later one is a superseded older version.
        let mut heap = std::collections::BinaryHeap::with_capacity(segs.len());
        for (s, seg) in segs.iter().enumerate() {
            if seg.sst.num_rows > 0 {
                let (ns, nr) = Self::newest_first(s, 0);
                heap.push(std::cmp::Reverse((seg.sst.row_map.key(0), ns, nr)));
            }
        }
        Self {
            state: KeyOrderState::Merge {
                heap,
                current_key: None,
            },
        }
    }

    /// 下一个活行的 (段序号, 段内行号); 走完返回 None。`segs` 必须是建立游标时的那份快照。
    pub(crate) fn next_position(&mut self, segs: &[Arc<Segment>]) -> Option<(usize, usize)> {
        loop {
            match &mut self.state {
                KeyOrderState::Sequential { s, i } => {
                    if *s >= segs.len() {
                        return None;
                    }
                    if *i >= segs[*s].sst.num_rows {
                        *s += 1;
                        *i = 0;
                        continue;
                    }
                    let (s0, i0) = (*s, *i);
                    *i += 1;
                    if !segs[s0].sst.row_map.is_deleted(i0) {
                        return Some((s0, i0));
                    }
                }
                KeyOrderState::Merge { heap, current_key } => {
                    let std::cmp::Reverse((key, ns, nr)) = heap.pop()?;
                    let s = (u32::MAX - ns) as usize;
                    let i = (u32::MAX - nr) as usize;
                    if i + 1 < segs[s].sst.num_rows {
                        let (_, nr_next) = Self::newest_first(s, i + 1);
                        heap.push(std::cmp::Reverse((
                            segs[s].sst.row_map.key(i + 1),
                            ns,
                            nr_next,
                        )));
                    }
                    if *current_key == Some(key) {
                        continue; // superseded older version of the key just handled
                    }
                    *current_key = Some(key);
                    if !segs[s].sst.row_map.is_deleted(i) {
                        return Some((s, i));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod key_order_cursor_tests {
    use super::*;

    /// `tag` 写在第一列里: 同一个 key 在不同段里的版本靠它区分
    fn rows_in(
        start: u64,
        end: u64,
        ts: u64,
        tag: i64,
    ) -> Vec<(u64, u64, Vec<crate::types::Value>)> {
        (start..=end)
            .map(|k| {
                (
                    k,
                    ts,
                    vec![
                        crate::types::Value::Integer(tag),
                        crate::types::Value::Text(format!("v{k}").into()),
                    ],
                )
            })
            .collect()
    }

    /// `KeyOrderCursor` 走出来的活行 = `MergeCursor`（合并 / 压缩用的那个）= 整表合并
    /// 之后再扫: key 升序、每个 key 只取最新版本、跳过墓碑。
    #[test]
    fn the_cursor_agrees_with_the_merge_cursor_and_with_a_merged_table() {
        let dir = tempfile::tempdir().unwrap();
        let st = ColSegmentStore::create(
            dir.path(),
            "t",
            vec![
                crate::types::ColumnType::Integer,
                crate::types::ColumnType::Text,
            ],
            None,
        )
        .unwrap();
        // 四段, key 区间互相重叠; 最后一段是墓碑
        for (start, end, ts, tag) in [(1, 200, 1, 1), (101, 300, 2, 2), (41, 140, 3, 3)] {
            st.append_rows(&rows_in(start, end, ts, tag)).unwrap();
            st.flush_buffer().unwrap();
        }
        for k in (7..=350).step_by(11) {
            st.append_tombstone(k, 9).unwrap();
        }
        st.flush_buffer().unwrap();
        assert_eq!(st.segment_count(), 4);

        let walk = |st: &ColSegmentStore| -> Vec<(u64, Vec<crate::types::Value>)> {
            let segs = st.segments_snapshot();
            let types = st.col_types();
            let mut cursor = KeyOrderCursor::new(&segs);
            let mut out = Vec::new();
            while let Some((s, i)) = cursor.next_position(&segs) {
                out.push((
                    segs[s].sst.row_map.key(i),
                    segs[s].get_row_at_idx(i, &types),
                ));
            }
            out
        };
        let via_cursor = walk(&st);
        let via_merge: Vec<(u64, Vec<crate::types::Value>)> =
            st.scan().map(|(k, _, row)| (k, row)).collect();
        assert_eq!(via_cursor, via_merge);

        st.force_compact_all().unwrap();
        assert_eq!(st.segment_count(), 1);
        assert_eq!(via_cursor, walk(&st));
        let merged: Vec<(u64, Vec<crate::types::Value>)> =
            st.scan().map(|(k, _, row)| (k, row)).collect();
        assert_eq!(via_cursor, merged);

        // 300 个 key, 27 个删掉了; key 升序
        assert_eq!(via_cursor.len(), 273);
        assert!(via_cursor.windows(2).all(|w| w[0].0 < w[1].0));
        let tag_of = |k: u64| {
            via_cursor
                .iter()
                .find(|(key, _)| *key == k)
                .map(|(_, row)| row[0].clone())
        };
        // 重叠区间里的行是最新版本的值
        assert_eq!(tag_of(50), Some(crate::types::Value::Integer(3)));
        assert_eq!(tag_of(120), Some(crate::types::Value::Integer(3)));
        assert_eq!(tag_of(155), Some(crate::types::Value::Integer(2)));
        assert_eq!(tag_of(250), Some(crate::types::Value::Integer(2)));
        assert_eq!(tag_of(300), Some(crate::types::Value::Integer(2)));
        assert_eq!(tag_of(1), Some(crate::types::Value::Integer(1)));
        // 墓碑遮住的行不出现 —— 哪怕它在更新的段里还有版本（117 在第三段里, 238 在第二段里）
        assert_eq!(tag_of(7), None);
        assert_eq!(tag_of(117), None);
        assert_eq!(tag_of(238), None);
    }

    /// `for_each_live_row_of_column`: 每个活行的这一列只给一次、是最新的值 —— 写缓冲里的新
    /// 版本盖住段里的旧版本, 缓冲里的墓碑遮住段里的活行。结果 = 整表合并（连写缓冲一起）
    /// 之后再扫一遍。
    #[test]
    fn a_live_row_is_visited_once_with_its_newest_value() {
        let dir = tempfile::tempdir().unwrap();
        let st = ColSegmentStore::create(
            dir.path(),
            "t",
            vec![
                crate::types::ColumnType::Integer,
                crate::types::ColumnType::Text,
            ],
            None,
        )
        .unwrap();
        // 两段, key 区间重叠（101..=200 的行各有一个旧版本在底里）; 第三段是墓碑
        for (start, end, ts, tag) in [(1, 200, 1, 1), (101, 300, 2, 2)] {
            st.append_rows(&rows_in(start, end, ts, tag)).unwrap();
            st.flush_buffer().unwrap();
        }
        for k in (7..=350).step_by(11) {
            st.append_tombstone(k, 9).unwrap();
        }
        st.flush_buffer().unwrap();
        // 写缓冲（不 flush）: 底里的 key 3 换了值、新插入的 400、遮住第二段里一行的墓碑
        st.append_rows(&rows_in(3, 3, 10, 4)).unwrap();
        st.append_rows(&rows_in(400, 400, 10, 4)).unwrap();
        st.append_tombstone(151, 11).unwrap();

        let visit = |st: &ColSegmentStore| -> (Vec<(u64, i64)>, Vec<(u64, i64)>) {
            let mut from_segments = Vec::new();
            let mut from_buffer = Vec::new();
            {
                let _flush = st.flush_lock();
                let segs = st.segments_snapshot();
                st.for_each_live_row_of_column(
                    &segs,
                    0,
                    &mut |s, i| {
                        let col = segs[s].sst.read_fixed_i64(0).unwrap();
                        from_segments.push((segs[s].sst.row_map.key(i), col.get_i64(i).unwrap()));
                    },
                    &mut |key, v| match v {
                        crate::types::Value::Integer(tag) => from_buffer.push((key, *tag)),
                        other => panic!("column 0 of key {key}: {other:?}"),
                    },
                );
            }
            from_segments.sort_unstable();
            from_buffer.sort_unstable();
            (from_segments, from_buffer)
        };
        let (from_segments, from_buffer) = visit(&st);
        let mut got = from_segments.clone();
        got.extend(from_buffer.iter().copied());
        got.sort_unstable();
        // 每行一次
        let mut distinct = got.clone();
        distinct.dedup_by(|a, b| a.0 == b.0);
        assert_eq!(distinct.len(), got.len());
        // 模型: 1..=300 与 400, 去掉墓碑（7..=350 每 11 个, 另加 151）; 值 —— 缓冲里的两行是 4,
        // 其余 101 起是 2、100 及以下是 1
        let want: Vec<(u64, i64)> = (1..=300)
            .chain(400..=400)
            .filter(|k| k % 11 != 7 || *k > 350)
            .filter(|k| *k != 151)
            .map(|k| {
                (
                    k,
                    if k == 3 || k == 400 {
                        4
                    } else if k >= 101 {
                        2
                    } else {
                        1
                    },
                )
            })
            .collect();
        assert_eq!(got, want);
        // 缓冲盖住、遮住的 key 不从段里出来; 缓冲里的两行从缓冲里出来
        assert!(!from_segments.iter().any(|(k, _)| *k == 3 || *k == 400));
        assert_eq!(from_buffer, vec![(3, 4), (400, 4)]);

        // 与整表合并之后的扫描一致
        st.force_compact_all().unwrap();
        st.flush_buffer().unwrap();
        let mut merged: Vec<(u64, i64)> = Vec::new();
        for (k, _, row) in st.scan() {
            merged.push((
                k,
                match &row[0] {
                    crate::types::Value::Integer(t) => *t,
                    other => panic!("{other:?}"),
                },
            ));
        }
        merged.sort_unstable();
        assert_eq!(merged, want);
    }

    /// 一个段都没访问满 `POINT_READ_BUDGET` 行就停下的调用方不触发整列解码; 这里只看
    /// 游标可以随时停、再从停下的地方接着走（位置只记在游标里）。
    #[test]
    fn the_cursor_can_stop_and_resume() {
        let dir = tempfile::tempdir().unwrap();
        let st = ColSegmentStore::create(
            dir.path(),
            "t",
            vec![crate::types::ColumnType::Integer],
            None,
        )
        .unwrap();
        st.append_rows(&rows_in(1, 500, 1, 1)).unwrap();
        st.flush_buffer().unwrap();
        st.append_rows(&rows_in(250, 750, 2, 2)).unwrap();
        st.flush_buffer().unwrap();
        let segs = st.segments_snapshot();
        let cursor = KeyOrderCursor::new(&segs);
        let mut all = Vec::new();
        // 每走 7 步把游标"放下再拿起来"（游标只记位置, 段快照由调用方持有）
        let mut cursor = Some(cursor);
        loop {
            let mut steps = 0;
            let c = cursor.as_mut().unwrap();
            let next = loop {
                match c.next_position(&segs) {
                    Some(p) => {
                        all.push(p);
                        steps += 1;
                        if steps == 7 {
                            break true;
                        }
                    }
                    None => break false,
                }
            };
            if !next {
                break;
            }
        }
        let keys: Vec<u64> = all
            .iter()
            .map(|&(s, i)| segs[s].sst.row_map.key(i))
            .collect();
        let want: Vec<u64> = (1..=750).collect();
        assert_eq!(keys, want);
    }

    /// `visible_rows_per_segment` 按 key 排序后的 (key, 第一列) = `KeyOrderCursor`
    /// 走出来的; 每段的形状 (`None` = 整段可见, `Some(行数)`) 一并给出。
    fn via_visible_rows(
        st: &ColSegmentStore,
        segs: &[Arc<Segment>],
    ) -> (Vec<(u64, crate::types::Value)>, Vec<Option<usize>>) {
        let types = st.col_types();
        let live = st.visible_rows_per_segment(segs).expect("keys readable");
        let mut out = Vec::new();
        let mut shape = Vec::new();
        for (s, seg) in segs.iter().enumerate() {
            let _ = seg.sst.load_full_keys();
            match &live[s] {
                None => {
                    for i in 0..seg.row_count {
                        out.push((
                            seg.sst.row_map.key(i),
                            seg.get_row_at_idx(i, &types)[0].clone(),
                        ));
                    }
                }
                Some(rows) => {
                    for &i in rows {
                        out.push((
                            seg.sst.row_map.key(i as usize),
                            seg.get_row_at_idx(i as usize, &types)[0].clone(),
                        ));
                    }
                }
            }
            shape.push(live[s].as_ref().map(Vec::len));
        }
        out.sort_by_key(|(k, _)| *k);
        (out, shape)
    }

    fn via_cursor(st: &ColSegmentStore, segs: &[Arc<Segment>]) -> Vec<(u64, crate::types::Value)> {
        let types = st.col_types();
        let mut cursor = KeyOrderCursor::new(segs);
        let mut out = Vec::new();
        while let Some((s, i)) = cursor.next_position(segs) {
            out.push((
                segs[s].sst.row_map.key(i),
                segs[s].get_row_at_idx(i, &types)[0].clone(),
            ));
        }
        out
    }

    /// 三种形状各走一条分支: 删了几行（遮住的 key 少 → 逐个定位）、成批 UPDATE
    /// （遮住的 key 多 → 按键序走）、小区间的老段对大区间的新段（按键序走老段）。
    #[test]
    fn visible_rows_match_the_key_order_cursor_on_each_shape() {
        let dir = tempfile::tempdir().unwrap();
        let st = ColSegmentStore::create(
            dir.path(),
            "t",
            vec![
                crate::types::ColumnType::Integer,
                crate::types::ColumnType::Text,
            ],
            None,
        )
        .unwrap();

        // 删了 3 行: 底段 [1, 3000] 里这 3 行不见, 墓碑段自己没有可见行
        st.append_rows(&rows_in(1, 3000, 1, 1)).unwrap();
        st.flush_buffer().unwrap();
        for k in [5, 1500, 2999] {
            st.append_tombstone(k, 9).unwrap();
        }
        st.flush_buffer().unwrap();
        let segs = st.segments_snapshot();
        let (rows, shape) = via_visible_rows(&st, &segs);
        assert_eq!(shape, [Some(2997), Some(0)]);
        assert_eq!(rows, via_cursor(&st, &segs));
        assert_eq!(rows.len(), 2997);
        assert!(rows
            .iter()
            .all(|(k, _)| *k != 5 && *k != 1500 && *k != 2999));

        // 之后追加 2001..=6000: 追加段是最新的一段, 整段可见; 底段与墓碑段的区间
        // 都落在它的区间里, 遮住的 key 过千 → 两段都走按键序的那条分支
        st.append_rows(&rows_in(2001, 6000, 10, 2)).unwrap();
        st.flush_buffer().unwrap();
        let segs = st.segments_snapshot();
        let (rows, shape) = via_visible_rows(&st, &segs);
        // 底段: 3000 − 2 个墓碑 − 1000 个被追加段盖住的 key（2999 两处都有）
        assert_eq!(shape, [Some(1998), Some(0), None]);
        assert_eq!(rows, via_cursor(&st, &segs));

        // 成批 UPDATE 1001 个 key（第四段, 与前三段都交叠）
        st.append_rows(&rows_in(2500, 3500, 20, 3)).unwrap();
        st.flush_buffer().unwrap();
        let segs = st.segments_snapshot();
        let (rows, shape) = via_visible_rows(&st, &segs);
        assert_eq!(shape, [Some(1998), Some(0), Some(2999), None]);
        assert_eq!(rows, via_cursor(&st, &segs));
        let tag_of = |k: u64| {
            rows.iter()
                .find(|(key, _)| *key == k)
                .map(|(_, v)| v.clone())
        };
        assert_eq!(tag_of(2500), Some(crate::types::Value::Integer(3)));
        assert_eq!(tag_of(3500), Some(crate::types::Value::Integer(3)));
        assert_eq!(tag_of(3501), Some(crate::types::Value::Integer(2)));
        // 只在底段里的 key 还是底段的行; 2001 起的 key 已被第二段的新版本盖住
        assert_eq!(tag_of(1), Some(crate::types::Value::Integer(1)));
        assert_eq!(tag_of(2499), Some(crate::types::Value::Integer(2)));

        // 整表合并: 一段, 全部可见, 行集不变; 再追加 key 区间不重叠的一段 ——
        // 两段都整段可见
        st.force_compact_all().unwrap();
        let segs = st.segments_snapshot();
        assert_eq!(segs.len(), 1);
        let (merged, shape) = via_visible_rows(&st, &segs);
        assert_eq!(shape, [None]);
        assert_eq!(merged, rows);
        assert_eq!(merged, via_cursor(&st, &segs));
        st.append_rows(&rows_in(6001, 7000, 30, 4)).unwrap();
        st.flush_buffer().unwrap();
        let segs = st.segments_snapshot();
        let (rows, shape) = via_visible_rows(&st, &segs);
        assert_eq!(shape, [None, None]);
        assert_eq!(rows.len(), merged.len() + 1000);
        assert_eq!(rows, via_cursor(&st, &segs));
    }

    /// 随机布局: 每段是 key 的一个随机子集（活行与墓碑混在一起）, 段之间任意交叠。
    /// 两种取法的 (key, 第一列) 相同; `None` 的段里没有一行被更新的段盖住。
    #[test]
    fn visible_rows_match_the_key_order_cursor_on_random_layouts() {
        let dir = tempfile::tempdir().unwrap();
        // xorshift, 不引依赖
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for seed in 0..300u64 {
            let st = ColSegmentStore::create(
                &dir.path().join(format!("s{seed}")),
                "t",
                vec![
                    crate::types::ColumnType::Integer,
                    crate::types::ColumnType::Text,
                ],
                None,
            )
            .unwrap();
            let nseg = 1 + (next() % 6) as usize;
            let universe = 1 + next() % 400;
            for s in 0..nseg as u64 {
                let keys: Vec<u64> = (1..=universe).filter(|_| next() % 3 == 0).collect();
                let tombstoned: std::collections::HashSet<u64> =
                    keys.iter().filter(|_| next() % 4 == 0).copied().collect();
                let rows: Vec<(u64, u64, Vec<crate::types::Value>)> = keys
                    .iter()
                    .filter(|k| !tombstoned.contains(k))
                    .map(|k| {
                        (
                            *k,
                            s,
                            vec![
                                crate::types::Value::Integer(s as i64),
                                crate::types::Value::Text(format!("v{k}").into()),
                            ],
                        )
                    })
                    .collect();
                if !rows.is_empty() {
                    st.append_rows(&rows).unwrap();
                }
                for k in &tombstoned {
                    st.append_tombstone(*k, 100 + s).unwrap();
                }
                st.flush_buffer().unwrap();
            }
            let segs = st.segments_snapshot();
            let (rows, shape) = via_visible_rows(&st, &segs);
            assert_eq!(rows, via_cursor(&st, &segs), "seed {seed}");
            assert!(
                rows.windows(2).all(|w| w[0].0 < w[1].0),
                "seed {seed}: a key appears twice"
            );
            let newer_keys = |from: usize| -> std::collections::HashSet<u64> {
                segs[from..]
                    .iter()
                    .flat_map(|seg| (0..seg.row_count).map(move |i| seg.sst.row_map.key(i)))
                    .collect()
            };
            for s in 0..segs.len() {
                if shape[s].is_none() {
                    let newer = newer_keys(s + 1);
                    assert!(
                        (0..segs[s].row_count)
                            .all(|i| !newer.contains(&segs[s].sst.row_map.key(i))),
                        "seed {seed}: segment {s} marked fully visible under newer segments"
                    );
                }
            }
        }
    }

    /// `rows_without`: `0..n` 去掉给定的行号（升序、不重复）, 与逐行筛选相同。
    #[test]
    fn rows_without_cuts_the_given_indexes() {
        assert_eq!(rows_without(0, &[]), Vec::<u32>::new());
        assert_eq!(rows_without(5, &[]), vec![0, 1, 2, 3, 4]);
        assert_eq!(rows_without(5, &[2]), vec![0, 1, 3, 4]);
        assert_eq!(rows_without(5, &[0, 4]), vec![1, 2, 3]);
        assert_eq!(rows_without(5, &[0, 1, 2, 3]), vec![4]);
        assert_eq!(rows_without(5, &[1, 2, 3]), vec![0, 4]);
        assert_eq!(rows_without(5, &[0, 1, 2, 3, 4]), Vec::<u32>::new());
        let mut x = 7u64;
        for _ in 0..500 {
            let n = (x % 40) as usize;
            let gone: Vec<usize> = (0..n)
                .filter(|_| {
                    x = x
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    (x >> 33).is_multiple_of(3)
                })
                .collect();
            let want: Vec<u32> = (0..n as u32)
                .filter(|i| !gone.contains(&(*i as usize)))
                .collect();
            assert_eq!(rows_without(n, &gone), want);
        }
    }
}
