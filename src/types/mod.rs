//! Multi-modal data types for MoteDB

mod date;
mod spatial;
mod table;
mod tensor;
mod text;
mod timestamp;

pub use spatial::{BoundingBox, BoundingBox3D, Geometry, Point, Point3D};
mod comp_sum;
pub use comp_sum::CompSum;
pub use date::Date;
pub use table::{
    ColumnDef, ColumnType, EpisodeConfig, IndexDef, IndexType, TTLDuration, TableSchema, TableType,
};
// Legacy decode mirror for pre-v0.14 catalogs — internal to the open path.
pub(crate) use table::{TableSchemaLegacyV013, TableSchemaV017, TableSchemaV0187};
pub use tensor::Tensor;
pub use text::{Text, TextDoc};
pub use timestamp::Timestamp;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::sync::Arc;

/// Wrapper for Arc<[f32]> with custom serde implementation.
///
/// 使用 `Arc<[f32]>` 而非 `Arc<Vec<f32>>`：单次堆分配（Arc 内联长度），
/// 每个向量省 8 字节 + 一次 malloc。向量在 DB 行级 clone 频繁，原子递增
/// Arc 引用计数即可，无需深拷贝。
#[derive(Debug, Clone, PartialEq)]
pub struct ArcVec(pub Arc<[f32]>);

impl ArcVec {
    pub fn new(vec: Vec<f32>) -> Self {
        ArcVec(Arc::from(vec))
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, f32> {
        self.0.iter()
    }

    pub fn to_vec(&self) -> Vec<f32> {
        self.0.to_vec()
    }

    pub fn as_slice(&self) -> &[f32] {
        &self.0
    }
}

impl Serialize for ArcVec {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ArcVec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let vec = Vec::<f32>::deserialize(deserializer)?;
        Ok(ArcVec(Arc::from(vec)))
    }
}

/// Arc-wrapped immutable bytes for `Value::Blob` — cheap clone like
/// `ArcString`/`ArcVec` (sensor payloads, serialized messages, image frames).
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct ArcBytes(pub Arc<[u8]>);

impl ArcBytes {
    pub fn new(vec: Vec<u8>) -> Self {
        ArcBytes(Arc::from(vec))
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Serialize for ArcBytes {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for ArcBytes {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let vec = Vec::<u8>::deserialize(deserializer)?;
        Ok(ArcBytes(Arc::from(vec)))
    }
}

/// Arc-wrapped str for cheap cloning in Value::Text.
/// Uses `Arc<str>` (1 allocation) instead of `Arc<String>` (2 allocations).
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct ArcString(pub Arc<str>);

impl ArcString {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::ops::Deref for ArcString {
    type Target = str;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Serialize for ArcString {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ArcString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Ok(ArcString(Arc::from(s)))
    }
}

impl std::fmt::Display for ArcString {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl PartialOrd for ArcString {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.0.partial_cmp(&other.0)
    }
}

impl From<String> for ArcString {
    fn from(s: String) -> Self {
        ArcString(Arc::from(s))
    }
}

impl From<&str> for ArcString {
    fn from(s: &str) -> Self {
        ArcString(Arc::from(s))
    }
}

impl PartialEq<String> for ArcString {
    fn eq(&self, other: &String) -> bool {
        &*self.0 == other.as_str()
    }
}

impl PartialEq<&str> for ArcString {
    fn eq(&self, other: &&str) -> bool {
        &*self.0 == *other
    }
}

/// Unified value type supporting all data modalities
///
/// Size optimization: large variants (Text, Tensor, Spatial, TextDoc) are
/// boxed to keep the enum at 16 bytes instead of 40 bytes. This reduces
/// memory amplification for scalar-heavy rows from 8.6x to ~3.5x.
///
/// 🔒 1.0 API freeze: `#[non_exhaustive]` — new variants may arrive in a
/// minor (DECIMAL is planned); match with a `_` arm. Bindings map unknown
/// variants to their null representation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Value {
    /// Integer value
    Integer(i64),

    /// Floating point value
    Float(f64),

    /// Boolean value
    Bool(bool),

    /// Text string (Arc for cheap cloning — just atomic increment)
    Text(ArcString),

    /// Vector data (for embeddings)
    Vector(ArcVec),

    /// Tensor data (boxed to reduce enum size)
    Tensor(Box<Tensor>),

    /// Spatial geometry data (boxed to reduce enum size)
    Spatial(Box<Geometry>),

    /// Text document for full-text search (boxed to reduce enum size)
    TextDoc(Box<Text>),

    /// Binary large object — raw bytes (sensor payloads, serialized
    /// messages, image frames). Equality bytewise; ordering/indexing
    /// intentionally unsupported.
    Blob(ArcBytes),

    /// Timestamp data
    Timestamp(Timestamp),

    /// DATE (days since Unix epoch)
    Date(Date),

    /// Null value
    Null,
}

/// Precise integer-vs-float comparison that avoids precision loss for |i| > 2^53.
///
/// Strategy:
/// - If the float has a fractional part, compare via f64 (safe: integer is exact in f64 range).
/// - If the float is an exact integer, compare via i64 arithmetic (avoids f64 precision loss).
fn int_float_cmp(i: i64, f: f64) -> Option<std::cmp::Ordering> {
    // If f has a fractional part, the integer can be compared as f64
    // because the fractional part differentiates them regardless.
    let f_trunc = f.trunc();
    if f != f_trunc {
        return (i as f64).partial_cmp(&f);
    }
    // f is an exact integer. Convert to i64 and compare precisely.
    // f.trunc() is guaranteed to be in i64 range because it came from a valid f64
    // that equals an integer value (no overflow since f64 can represent up to 2^1023).
    if f_trunc >= i64::MIN as f64 && f_trunc <= i64::MAX as f64 {
        let f_as_i = f_trunc as i64;
        return Some(i.cmp(&f_as_i));
    }
    // f is astronomically large/small — fall back to f64 comparison
    (i as f64).partial_cmp(&f)
}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Value::Null, Value::Null) => Some(std::cmp::Ordering::Equal),
            (Value::Null, _) => Some(std::cmp::Ordering::Less),
            (_, Value::Null) => Some(std::cmp::Ordering::Greater),
            (Value::Integer(a), Value::Integer(b)) => a.partial_cmp(b),
            (Value::Float(a), Value::Float(b)) => a.partial_cmp(b),
            (Value::Text(a), Value::Text(b)) => a.partial_cmp(b),
            (Value::Blob(a), Value::Blob(b)) => Some(a.as_slice().cmp(b.as_slice())),
            (Value::Bool(a), Value::Bool(b)) => a.partial_cmp(b),
            (Value::Timestamp(a), Value::Timestamp(b)) => a.partial_cmp(b),
            (Value::Date(a), Value::Date(b)) => a.partial_cmp(b),
            (Value::Date(a), Value::Text(s)) => {
                Date::parse(s.as_str()).and_then(|d| a.partial_cmp(&d))
            }
            (Value::Text(s), Value::Date(b)) => {
                Date::parse(s.as_str()).and_then(|d| d.partial_cmp(b))
            }
            (Value::Date(a), Value::Timestamp(b)) => {
                (a.days() as i64).partial_cmp(&b.as_micros().div_euclid(86_400_000_000))
            }
            (Value::Timestamp(a), Value::Date(b)) => b
                .days()
                .partial_cmp(&(a.as_micros().div_euclid(86_400_000_000) as i32))
                .map(|o| o.reverse()),
            (Value::Integer(a), Value::Float(b)) => int_float_cmp(*a, *b),
            (Value::Float(a), Value::Integer(b)) => int_float_cmp(*b, *a).map(|o| o.reverse()),
            // Timestamp vs Integer: compare timestamp micros to integer value
            (Value::Timestamp(a), Value::Integer(b)) => a.as_micros().partial_cmp(b),
            (Value::Integer(a), Value::Timestamp(b)) => a.partial_cmp(&b.as_micros()),
            // Timestamp vs Float: compare timestamp micros to float value
            (Value::Timestamp(a), Value::Float(b)) => int_float_cmp(a.as_micros(), *b),
            (Value::Float(a), Value::Timestamp(b)) => {
                int_float_cmp(b.as_micros(), *a).map(|o| o.reverse())
            }
            // 🚨 Timestamp vs Text: parse the text as an ISO date/datetime and
            // compare. Without this, `WHERE ts > '2024-01-01'` always returned
            // empty (Text falls through to None → comparison fails). This makes
            // date-range queries on TIMESTAMP columns work correctly.
            (Value::Timestamp(a), Value::Text(s)) => crate::types::Timestamp::parse_iso(s.as_str())
                .and_then(|t| a.as_micros().partial_cmp(&t.as_micros())),
            (Value::Text(s), Value::Timestamp(b)) => crate::types::Timestamp::parse_iso(s.as_str())
                .and_then(|t| t.as_micros().partial_cmp(&b.as_micros())),
            // 🔴 Vectors compare lexicographically element-wise (NaN in
            // either operand → None, propagating as UNKNOWN like SQL NULL).
            // Absent arm meant Vector <op> ANYTHING returned None → every
            // WHERE comparison on a VECTOR column filtered the row out.
            (Value::Vector(a), Value::Vector(b)) => match a.0.len().cmp(&b.0.len()) {
                std::cmp::Ordering::Equal => {
                    let mut ord = std::cmp::Ordering::Equal;
                    for (x, y) in a.0.iter().zip(b.0.iter()) {
                        match x.partial_cmp(y) {
                            Some(std::cmp::Ordering::Equal) => continue,
                            non_eq => {
                                ord = non_eq.unwrap_or(std::cmp::Ordering::Greater);
                                break;
                            }
                        }
                    }
                    Some(ord)
                }
                len => Some(len),
            },
            _ => None,
        }
    }
}

/// Total equality for f64: NaN == NaN, -0.0 == 0.0, otherwise bit-equality.
fn float_eq(a: f64, b: f64) -> bool {
    if a.is_nan() && b.is_nan() {
        return true;
    }
    if a == 0.0 && b == 0.0 {
        return true;
    }
    a.to_bits() == b.to_bits()
}

/// Canonical f64 bits for hashing: normalizes NaN to a single representation, -0.0 → 0.0.
pub(crate) fn canonical_float_bits(f: f64) -> u64 {
    if f.is_nan() {
        return u64::MAX;
    }
    if f == 0.0 {
        return 0.0f64.to_bits();
    }
    f.to_bits()
}

/// 🔴 0.18.8: the `canonical_float_bits` an integer shares with every float
/// SQL `=` calls equal to it — `Some` when one such float exists (the integer
/// is exactly an `f64`: everything up to 2^53, and multiples of a power of two
/// above), `None` when no float equals the integer. A hash join keys an
/// integer and a float column together by this: `9007199254740994` and
/// `9007199254740994.0` are equal (`int_float_eq`) and have the same key,
/// `9007199254740993` has no float to be found under and keeps its own key.
pub(crate) fn int_as_float_bits(i: i64) -> Option<u64> {
    let f = i as f64;
    (f as i64 == i).then(|| canonical_float_bits(f))
}

/// Precise integer-vs-float equality that avoids precision loss for |i| > 2^53.
fn int_float_eq(i: i64, f: f64) -> bool {
    let f_trunc = f.trunc();
    if f != f_trunc {
        return float_eq(i as f64, f);
    }
    if f_trunc >= i64::MIN as f64 && f_trunc <= i64::MAX as f64 {
        return i == f_trunc as i64;
    }
    float_eq(i as f64, f)
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Integer(a), Value::Integer(b)) => a == b,
            (Value::Float(a), Value::Float(b)) => float_eq(*a, *b),
            (Value::Text(a), Value::Text(b)) => a == b,
            (Value::Blob(a), Value::Blob(b)) => a == b,
            (Value::Bool(a), Value::Bool(b)) => a == b,
            (Value::Null, Value::Null) => true,
            // 🔴 Bit-level equality (not f32 ==): equal values must hash
            // equal, and Hash's catch-all hashes the Debug string —
            // `-0.0 == 0.0` under f32 == but Debugs differently, and NaN
            // != itself under == while Debug-ing identically. Bits match the
            // hash contract exactly. Absent arm ⇒ vectors ALWAYS compared
            // unequal: GROUP BY / DISTINCT / IN on a VECTOR column silently
            // produced N singleton groups.
            (Value::Vector(a), Value::Vector(b)) => {
                a.0.len() == b.0.len()
                    && a.0
                        .iter()
                        .zip(b.0.iter())
                        .all(|(x, y)| x.to_bits() == y.to_bits())
            }
            (Value::Timestamp(a), Value::Timestamp(b)) => a == b,
            (Value::Date(a), Value::Date(b)) => a == b,
            // 🚨 Date vs Text: parse 'YYYY-MM-DD' so `WHERE d = '2026-10-22'`
            // works on DATE columns (mirrors Timestamp-vs-Text).
            (Value::Date(a), Value::Text(s)) => Date::parse(s.as_str()).is_some_and(|d| a == &d),
            (Value::Text(s), Value::Date(b)) => Date::parse(s.as_str()).is_some_and(|d| &d == b),
            (Value::Date(a), Value::Timestamp(b)) => {
                a.days() as i64 == b.as_micros().div_euclid(86_400_000_000)
            }
            (Value::Timestamp(a), Value::Date(b)) => {
                a.as_micros().div_euclid(86_400_000_000) == b.days() as i64
            }
            (Value::Integer(a), Value::Float(b)) => int_float_eq(*a, *b),
            (Value::Float(a), Value::Integer(b)) => int_float_eq(*b, *a),
            (Value::Timestamp(a), Value::Integer(b)) => a.as_micros() == *b,
            (Value::Integer(a), Value::Timestamp(b)) => *a == b.as_micros(),
            (Value::Timestamp(a), Value::Float(b)) => float_eq(a.as_micros() as f64, *b),
            (Value::Float(a), Value::Timestamp(b)) => float_eq(*a, b.as_micros() as f64),
            // 🚨 Timestamp vs Text: parse text as ISO date and compare (so
            // `WHERE ts = '2024-01-15'` works on TIMESTAMP columns).
            (Value::Timestamp(a), Value::Text(s)) => crate::types::Timestamp::parse_iso(s.as_str())
                .is_some_and(|t| a.as_micros() == t.as_micros()),
            (Value::Text(s), Value::Timestamp(b)) => crate::types::Timestamp::parse_iso(s.as_str())
                .is_some_and(|t| t.as_micros() == b.as_micros()),
            _ => false,
        }
    }
}
impl Eq for Value {}

impl std::hash::Hash for Value {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            Value::Integer(i) => {
                let f = *i as f64;
                state.write_u8(0); // numeric discriminant
                canonical_float_bits(f).hash(state);
            }
            Value::Float(f) => {
                state.write_u8(0); // numeric discriminant
                canonical_float_bits(*f).hash(state);
            }
            Value::Text(s) => {
                state.write_u8(1);
                s.hash(state);
            }
            Value::Blob(b) => {
                state.write_u8(6);
                b.hash(state);
            }
            Value::Bool(b) => {
                state.write_u8(2);
                b.hash(state);
            }
            Value::Null => {
                state.write_u8(3);
            }
            Value::Timestamp(t) => {
                let micros = t.as_micros();
                let f = micros as f64;
                state.write_u8(0); // numeric discriminant (same as Integer/Float)
                canonical_float_bits(f).hash(state);
            }
            Value::Date(d) => {
                state.write_u8(0); // numeric discriminant
                canonical_float_bits(d.days() as f64).hash(state);
            }
            other => {
                state.write_u8(5);
                format!("{:?}", other).hash(state);
            }
        }
    }
}

impl Value {
    /// Create a Text value from a String (1 allocation via Arc<str>).
    pub fn text(s: String) -> Self {
        Value::Text(ArcString(Arc::from(s)))
    }

    /// Create a Text value from a &str (1 allocation via Arc<str>).
    pub fn text_from(s: &str) -> Self {
        Value::Text(ArcString(Arc::from(s)))
    }

    /// Create a Tensor value
    pub fn tensor(t: Tensor) -> Self {
        Value::Tensor(Box::new(t))
    }

    /// Create a Spatial value
    pub fn spatial(g: Geometry) -> Self {
        Value::Spatial(Box::new(g))
    }

    /// Create a TextDoc value
    pub fn textdoc(t: Text) -> Self {
        Value::TextDoc(Box::new(t))
    }

    /// Parse the bracketed-vector spelling `'[1.0, 2.0]'` into a Vector.
    /// The SQL lexer has no vector literal token, so a vector reaches every
    /// comparison / coercion / default site as TEXT — this is the one parser
    /// they all share. `None` unless the whole text is a bracketed,
    /// non-empty, all-float list (other text stays text).
    pub fn parse_bracketed_vector(s: &str) -> Option<Value> {
        let inner = s.trim().strip_prefix('[')?.strip_suffix(']')?;
        if inner.trim().is_empty() {
            return None;
        }
        let floats: Option<Vec<f32>> = inner
            .split(',')
            .map(|p| p.trim().parse::<f32>().ok())
            .collect();
        floats.map(|f| Value::Vector(ArcVec::new(f)))
    }

    /// Convert to a hashable string key for use in HashMap/DashMap lookups.
    /// Handles f64 by converting to bits (lossless).
    pub fn to_hash_key(&self) -> String {
        match self {
            Value::Integer(i) => format!("i:{}", i),
            Value::Float(f) => format!("f:{}", f.to_bits()),
            Value::Text(s) => format!("t:{}", s),
            Value::Bool(b) => format!("b:{}", b),
            Value::Timestamp(t) => format!("ts:{}", t.as_micros()),
            Value::Date(d) => format!("d:{}", d.days()),
            _ => format!("{:?}", self),
        }
    }
}

/// A row contains multiple values (for storage engine)
pub type Row = Vec<Value>;

/// A SQL row contains named values (for SQL engine)
pub type SqlRow = std::collections::HashMap<String, Value>;

/// Row identifier (unique across the database)
pub type RowId = u64;

/// Partition identifier for parallel writes
pub type PartitionId = u8;
