/// Table metadata and schema definitions for SQL engine integration
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

/// Table type (Standard or TimeSeries)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum TableType {
    /// Standard table (default)
    #[default]
    Standard,
    /// Time-series optimized table
    /// - Uses ingest() API for high-frequency writes
    /// - Timestamp column is the designated time column
    /// - Supports TTL retention policy
    TimeSeries,
}

/// TTL duration for data retention
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TTLDuration {
    /// Duration in seconds
    pub seconds: u64,
}

impl TTLDuration {
    /// Create from seconds
    pub fn from_secs(secs: u64) -> Self {
        Self { seconds: secs }
    }

    /// Create from minutes
    pub fn from_mins(mins: u64) -> Self {
        Self { seconds: mins * 60 }
    }

    /// Create from hours
    pub fn from_hours(hours: u64) -> Self {
        Self {
            seconds: hours * 3600,
        }
    }

    /// Create from days
    pub fn from_days(days: u64) -> Self {
        Self {
            seconds: days * 86400,
        }
    }

    /// Get duration as seconds
    pub fn as_secs(&self) -> u64 {
        self.seconds
    }
}

impl std::fmt::Display for TTLDuration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.seconds.is_multiple_of(86400) {
            write!(f, "{}d", self.seconds / 86400)
        } else if self.seconds.is_multiple_of(3600) {
            write!(f, "{}h", self.seconds / 3600)
        } else if self.seconds.is_multiple_of(60) {
            write!(f, "{}m", self.seconds / 60)
        } else {
            write!(f, "{}s", self.seconds)
        }
    }
}

/// Episode segmentation config (v0.14): rows sharing `key_col` form episodes
/// split whenever consecutive `ts_col` values gap more than `gap_micros`.
/// Episodes are derived data — recomputable from the base table at any time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EpisodeConfig {
    pub key_col: String,
    pub ts_col: String,
    pub gap_micros: i64,
}

/// Column data type
///
/// 🔒 bincode encodes variants by ORDINAL — the catalog (`meta.bin` /
/// `catalog.bin`) carries these raw. New variants MUST be appended at the
/// END: inserting one mid-list (DATE was born at index 1 in b0b9cbe)
/// silently re-types every older database's columns — v0.15.2 payloads
/// decoded Text as Date and hit UnexpectedEof (caught by the §11 format
/// migration matrix, tests/test_format_migration.rs).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ColumnType {
    /// Timestamp (i64 microseconds)
    Timestamp,
    /// Text/String
    Text,
    /// Tensor/Vector with dimension
    Tensor(usize),
    /// Integer
    Integer,
    /// Float
    Float,
    /// Boolean
    Boolean,
    /// Spatial (Geometry type for 2D/3D points, polygons, etc.)
    Spatial,
    /// Binary large object — raw bytes (sensor payloads, serialized
    /// messages, image frames). Equality-only: no ordering, no indexing.
    Blob,
    /// DATE — days since Unix epoch (i32), calendar semantics.
    /// Appended LAST to keep legacy bincode ordinals stable.
    Date,
}

/// Column definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnDef {
    /// Column name
    pub name: String,
    /// Column data type
    pub col_type: ColumnType,
    /// Position in Row (0-indexed)
    pub position: usize,
    /// Whether this column is nullable
    pub nullable: bool,
    /// 🚀 AUTO_INCREMENT flag (only for primary key)
    ///
    /// When true:
    /// - INSERT ignores user-provided value, uses row_id instead
    /// - SELECT can skip column index (value == row_id)
    /// - Performance: 20ms → < 5ms for point queries
    #[serde(default)]
    pub auto_increment: bool,
    /// 🚀 Phase 4: AUTO_INCREMENT 起始值 (默认为 1)
    #[serde(default)]
    pub auto_increment_start: Option<i64>,
    /// DEFAULT value for the column (used by ALTER TABLE ADD COLUMN ...
    /// DEFAULT x to backfill existing rows on read).
    #[serde(default)]
    pub default_value: Option<crate::types::Value>,
    /// 🔖 B2（0.18）: ALTER TABLE DROP COLUMN 的逻辑删除位。物理布局不变
    /// （段按位置存列、该位置续写 NULL 占位），读路径按 dropped 跳过。
    /// 物理回收留给未来的 vacuum 变体。
    /// ⚠️ 必须保持在本结构体**尾部**——bincode 按位置反序列化，旧目录
    /// 缺此尾部字段时由 serde(default) 兜底（v0.14 episode_config 同款
    /// 先例）; 插在中间会错位所有后续字段。
    #[serde(default)]
    pub dropped: bool,
}

impl ColumnDef {
    pub fn new(name: String, col_type: ColumnType, position: usize) -> Self {
        Self {
            name,
            col_type,
            position,
            nullable: true,
            auto_increment: false,
            auto_increment_start: None,
            default_value: None,
            dropped: false,
        }
    }

    pub fn not_null(mut self) -> Self {
        self.nullable = false;
        self
    }

    /// 🚀 Mark this column as AUTO_INCREMENT
    pub fn auto_increment(mut self) -> Self {
        self.auto_increment = true;
        self
    }

    /// 🚀 Phase 4: Set AUTO_INCREMENT starting value
    pub fn auto_increment_with_start(mut self, start: i64) -> Self {
        self.auto_increment = true;
        self.auto_increment_start = Some(start);
        self
    }
}

/// Index type
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum IndexType {
    /// B-Tree index (general purpose)
    BTree,
    /// Full-text search index
    FullText,
    /// Vector similarity index (DiskANN)
    Vector { dimension: usize },
    /// Spatial index (i-Octree)
    Spatial,
    /// Timestamp index (B+Tree)
    Timestamp,
}

/// Index definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexDef {
    /// Index name (must be unique in database)
    pub name: String,
    /// Table name
    pub table_name: String,
    /// Column name
    pub column_name: String,
    /// Index type
    pub index_type: IndexType,
}

impl IndexDef {
    pub fn new(
        name: String,
        table_name: String,
        column_name: String,
        index_type: IndexType,
    ) -> Self {
        Self {
            name,
            table_name,
            column_name,
            index_type,
        }
    }
}

/// Table schema definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableSchema {
    /// Table name
    pub name: String,
    /// Column definitions (ordered)
    pub columns: Vec<ColumnDef>,
    /// Index definitions
    pub indexes: Vec<IndexDef>,
    /// Primary key column name (optional)
    pub primary_key_column: Option<String>,
    /// 🚀 AUTO_INCREMENT flag for primary key (optimization hint)
    ///
    /// When true:
    /// - Primary key value == row_id (always)
    /// - No need to maintain column index for primary key
    /// - Point queries can directly use PK value as row_id
    #[serde(default)]
    pub primary_key_auto_increment: bool,
    /// 🚀 Phase 4: AUTO_INCREMENT 起始值 (默认为 1)
    #[serde(default)]
    pub auto_increment_start: Option<i64>,
    /// 🔖 Episode segmentation config (`CREATE EPISODE TABLE … EPISODE BY
    /// (key, ts) GAP d`). Episodes are DERIVED data — segmentation is a pure
    /// function of (key, ts, gap), so no physical registry is persisted.
    #[serde(default)]
    pub episode_config: Option<EpisodeConfig>,
    /// Column name -> position mapping
    #[serde(skip)]
    column_map: HashMap<String, usize>,
    /// 🚀 Cached column names (avoids cloning N Strings per SELECT *)
    #[serde(skip)]
    pub column_names_cache: Option<Arc<Vec<String>>>,
    /// 🚀 Cached column types (avoids cloning Vec<ColumnType> per insert/select)
    #[serde(skip)]
    pub cached_col_types: Vec<ColumnType>,
    /// Table type (Standard or TimeSeries)
    #[serde(default)]
    pub table_type: TableType,
    /// Designated timestamp column for TimeSeries tables
    #[serde(default)]
    pub timeseries_column: Option<String>,
    /// TTL retention policy (None = keep forever)
    #[serde(default)]
    pub ttl: Option<TTLDuration>,
    /// 🔴 0.18.8: every row of this table was written through the primary key
    /// check of 0.18.8 or later (`pk_key::check_rows`), so a row sits under
    /// its own key and nowhere else — set when the table is created
    /// (`TableRegistry::create_table`). A table of an earlier release decodes
    /// with `false`: its rows may sit under the low bits of a key beyond the
    /// range, so a lookup by key reads the key column to be sure
    /// (`pk_key::place_is_the_key`).
    #[serde(default)]
    pub(crate) keys_guarded: bool,
}

/// 🔴 0.18.8: the `TableSchema` shape of 0.18.0–0.18.7 — `ColumnDef` with
/// `dropped`, no `keys_guarded`. bincode is positional: the modern shape
/// reads one byte too many from these bytes, so the catalog open path
/// retries through this mirror (see `catalog::registry`). Upgraded with
/// `keys_guarded = false`.
#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct TableSchemaV0187 {
    pub(crate) name: String,
    pub(crate) columns: Vec<ColumnDef>,
    pub(crate) indexes: Vec<IndexDef>,
    pub(crate) primary_key_column: Option<String>,
    #[serde(default)]
    pub(crate) primary_key_auto_increment: bool,
    #[serde(default)]
    pub(crate) auto_increment_start: Option<i64>,
    #[serde(default)]
    pub(crate) episode_config: Option<EpisodeConfig>,
    #[serde(default)]
    pub(crate) table_type: TableType,
    #[serde(default)]
    pub(crate) timeseries_column: Option<String>,
    #[serde(default)]
    pub(crate) ttl: Option<TTLDuration>,
}

impl From<TableSchemaV0187> for TableSchema {
    fn from(l: TableSchemaV0187) -> Self {
        let mut s = TableSchema {
            name: l.name,
            columns: l.columns,
            indexes: l.indexes,
            primary_key_column: l.primary_key_column,
            primary_key_auto_increment: l.primary_key_auto_increment,
            auto_increment_start: l.auto_increment_start,
            episode_config: l.episode_config,
            column_map: HashMap::new(),
            column_names_cache: None,
            cached_col_types: Vec::new(),
            table_type: l.table_type,
            timeseries_column: l.timeseries_column,
            ttl: l.ttl,
            keys_guarded: false,
        };
        s.rebuild_column_map();
        s
    }
}

/// 🔖 B2（0.18）: 0.17 及更早的 `ColumnDef` 序列化形状（无 `dropped`）。
/// bincode 按位置解码——现代形状读旧字节会在尾部 EOF/错位。所有旧目录
/// 镜像（V013/V017）的 columns 用本形状。
#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct ColumnDefLegacy {
    name: String,
    col_type: ColumnType,
    position: usize,
    nullable: bool,
    auto_increment: bool,
    #[serde(default)]
    auto_increment_start: Option<i64>,
    #[serde(default)]
    default_value: Option<crate::types::Value>,
}

impl From<ColumnDefLegacy> for ColumnDef {
    fn from(l: ColumnDefLegacy) -> Self {
        ColumnDef {
            name: l.name,
            col_type: l.col_type,
            position: l.position,
            nullable: l.nullable,
            auto_increment: l.auto_increment,
            auto_increment_start: l.auto_increment_start,
            default_value: l.default_value,
            dropped: false,
        }
    }
}

/// 🔖 B2（0.18）: 0.14–0.17 的 `TableSchema` 形状（有 episode_config、
/// ColumnDef 无 dropped）——现目录升级到 0.18 的解码镜像。
#[derive(Debug, Deserialize)]
pub struct TableSchemaV017 {
    name: String,
    columns: Vec<ColumnDefLegacy>,
    indexes: Vec<IndexDef>,
    primary_key_column: Option<String>,
    #[serde(default)]
    primary_key_auto_increment: bool,
    #[serde(default)]
    auto_increment_start: Option<i64>,
    #[serde(default)]
    episode_config: Option<EpisodeConfig>,
    #[serde(default)]
    table_type: TableType,
    #[serde(default)]
    timeseries_column: Option<String>,
    #[serde(default)]
    ttl: Option<TTLDuration>,
}

impl From<TableSchemaV017> for TableSchema {
    fn from(l: TableSchemaV017) -> Self {
        let mut s = TableSchema {
            name: l.name,
            columns: l.columns.into_iter().map(ColumnDef::from).collect(),
            indexes: l.indexes,
            primary_key_column: l.primary_key_column,
            primary_key_auto_increment: l.primary_key_auto_increment,
            auto_increment_start: l.auto_increment_start,
            episode_config: l.episode_config,
            column_map: HashMap::new(),
            column_names_cache: None,
            cached_col_types: Vec::new(),
            table_type: l.table_type,
            timeseries_column: l.timeseries_column,
            ttl: l.ttl,
            keys_guarded: false,
        };
        s.rebuild_column_map();
        s
    }
}

/// Legacy (v0.12/v0.13) serialized `TableSchema` shape — predates
/// `episode_config` (added in v0.14). bincode payloads are POSITIONAL, so
/// the modern shape cannot decode those bytes (a missing middle field
/// misaligns everything after it). Kept as a one-shot decode mirror for the
/// catalog open path (see `catalog::registry`).
#[derive(Debug, Deserialize)]
pub(crate) struct TableSchemaLegacyV013 {
    name: String,
    columns: Vec<ColumnDefLegacy>,
    indexes: Vec<IndexDef>,
    primary_key_column: Option<String>,
    #[serde(default)]
    primary_key_auto_increment: bool,
    #[serde(default)]
    auto_increment_start: Option<i64>,
    #[serde(default)]
    table_type: TableType,
    #[serde(default)]
    timeseries_column: Option<String>,
    #[serde(default)]
    ttl: Option<TTLDuration>,
}

impl From<TableSchemaLegacyV013> for TableSchema {
    fn from(l: TableSchemaLegacyV013) -> Self {
        let mut s = TableSchema {
            name: l.name,
            columns: l.columns.into_iter().map(ColumnDef::from).collect(),
            indexes: l.indexes,
            primary_key_column: l.primary_key_column,
            primary_key_auto_increment: l.primary_key_auto_increment,
            auto_increment_start: l.auto_increment_start,
            episode_config: None,
            column_map: HashMap::new(),
            column_names_cache: None,
            cached_col_types: Vec::new(),
            table_type: l.table_type,
            timeseries_column: l.timeseries_column,
            ttl: l.ttl,
            keys_guarded: false,
        };
        s.rebuild_column_map();
        s
    }
}

#[cfg(test)]
mod v017_shape_tests {
    use super::*;

    /// 🔖 B2: 0.17 形状（ColumnDef 无 dropped）的字节必须能被 V017 镜像
    /// 解码、且升级路径 dropped=false——迁移链（registry.rs）的形状分裂
    /// 验证（fixtures 只有 v0.15.2 及更早，0.16/0.17 无 fixture）。
    #[test]
    fn v017_shape_decodes_and_upgrades() {
        let legacy = ColumnDefLegacy {
            name: "a".into(),
            col_type: ColumnType::Integer,
            position: 1,
            nullable: true,
            auto_increment: false,
            auto_increment_start: None,
            default_value: None,
        };
        let bytes = bincode::serialize(&vec![legacy]).unwrap();
        // 现代形状（含 dropped 尾字段）解码旧字节 → 失败。
        assert!(bincode::deserialize::<Vec<ColumnDef>>(&bytes).is_err());
        // V017 镜像解码成功，升级后 dropped=false。
        let decoded: Vec<ColumnDefLegacy> = bincode::deserialize(&bytes).unwrap();
        let upgraded: Vec<ColumnDef> = decoded.into_iter().map(ColumnDef::from).collect();
        assert_eq!(upgraded[0].name, "a");
        assert!(!upgraded[0].dropped);
    }

    /// 🔴 0.18.8: the 0.18.0–0.18.7 shape (no `keys_guarded`) fails the
    /// modern decode, decodes through the V0187 mirror, and upgrades with
    /// `keys_guarded = false` — a lookup by key on such a table goes on
    /// reading the key column. The modern shape round-trips `true`.
    #[test]
    fn v0187_shape_decodes_and_upgrades() {
        let old = TableSchemaV0187 {
            name: "t".into(),
            columns: vec![ColumnDef::new("id".into(), ColumnType::Integer, 0)],
            indexes: Vec::new(),
            primary_key_column: Some("id".into()),
            primary_key_auto_increment: true,
            auto_increment_start: None,
            episode_config: None,
            table_type: TableType::Standard,
            timeseries_column: None,
            ttl: None,
        };
        let bytes = bincode::serialize(&old).unwrap();
        assert!(bincode::deserialize::<TableSchema>(&bytes).is_err());
        let decoded: TableSchemaV0187 = bincode::deserialize(&bytes).unwrap();
        let upgraded = TableSchema::from(decoded);
        assert!(!upgraded.keys_guarded);
        assert_eq!(upgraded.primary_key_column.as_deref(), Some("id"));
        assert!(upgraded.primary_key_auto_increment);
        assert_eq!(upgraded.column_count(), 1);

        let mut fresh = upgraded.clone();
        fresh.keys_guarded = true;
        let bytes = bincode::serialize(&fresh).unwrap();
        let reloaded: TableSchema = bincode::deserialize(&bytes).unwrap();
        assert!(reloaded.keys_guarded);
    }
}

impl TableSchema {
    /// Create a new table schema
    pub fn new(name: String, columns: Vec<ColumnDef>) -> Self {
        let mut column_map = HashMap::new();
        for col in &columns {
            if column_map.contains_key(&col.name) {
                eprintln!(
                    "[WARN] Duplicate column name '{}' in table '{}', using last definition",
                    col.name, name
                );
            }
            column_map.insert(col.name.clone(), col.position);
        }

        let cached_col_types: Vec<ColumnType> =
            columns.iter().map(|c| c.col_type.clone()).collect();
        let column_names_cache = Arc::new(
            columns
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<String>>(),
        );

        Self {
            name,
            columns,
            indexes: Vec::new(),
            primary_key_column: None,
            primary_key_auto_increment: false,
            auto_increment_start: None,
            column_map,
            column_names_cache: Some(column_names_cache),
            cached_col_types,
            table_type: TableType::Standard,
            timeseries_column: None,
            ttl: None,
            episode_config: None,
            keys_guarded: false,
        }
    }

    /// Get cached column names as Arc (cheap Arc clone).
    /// 🔖 B2: 可见（未 dropped）列。物理宽度与 position 不变。
    pub fn visible_columns(&self) -> impl Iterator<Item = &ColumnDef> {
        self.columns.iter().filter(|c| !c.dropped)
    }

    pub fn column_names_arc(&self) -> Arc<Vec<String>> {
        match self.column_names_cache {
            Some(ref cache) => Arc::clone(cache),
            None => Arc::new(self.columns.iter().map(|c| c.name.clone()).collect()),
        }
    }

    /// Get cached column names as Vec<String> (clone).
    pub fn column_names(&self) -> Vec<String> {
        if let Some(ref cache) = self.column_names_cache {
            return (**cache).clone();
        }
        self.columns.iter().map(|c| c.name.clone()).collect()
    }

    /// Create a new table schema with primary key
    pub fn with_primary_key(mut self, pk_column: String) -> Self {
        self.primary_key_column = Some(pk_column);
        self
    }

    /// 🚀 Mark primary key as AUTO_INCREMENT
    pub fn with_auto_increment(mut self) -> Self {
        self.primary_key_auto_increment = true;

        // Also mark the column itself
        if let Some(pk_col_name) = &self.primary_key_column {
            if let Some(col) = self.columns.iter_mut().find(|c| &c.name == pk_col_name) {
                col.auto_increment = true;
            }
        }

        self
    }

    /// Mark as TimeSeries table with designated timestamp column
    pub fn with_timeseries(mut self, ts_column: String) -> Self {
        self.table_type = TableType::TimeSeries;
        self.timeseries_column = Some(ts_column);
        self
    }

    /// Set TTL retention policy
    pub fn with_ttl(mut self, ttl: TTLDuration) -> Self {
        self.ttl = Some(ttl);
        self
    }

    /// 🚀 Phase 4: Mark primary key as AUTO_INCREMENT with custom start value
    pub fn with_auto_increment_start(mut self, start: i64) -> Self {
        self.primary_key_auto_increment = true;
        self.auto_increment_start = Some(start);

        // Also mark the column itself
        if let Some(pk_col_name) = &self.primary_key_column {
            if let Some(col) = self.columns.iter_mut().find(|c| &c.name == pk_col_name) {
                col.auto_increment = true;
                col.auto_increment_start = Some(start);
            }
        }

        self
    }

    /// 🚀 Phase 4: Get AUTO_INCREMENT starting value
    pub fn get_auto_increment_start(&self) -> i64 {
        self.auto_increment_start.unwrap_or(1)
    }

    /// Get primary key column name
    pub fn primary_key(&self) -> Option<&str> {
        self.primary_key_column.as_deref()
    }

    /// 🚀 Check if primary key is AUTO_INCREMENT
    pub fn is_primary_key_auto_increment(&self) -> bool {
        self.primary_key_auto_increment
    }

    /// Add an index to the table
    pub fn add_index(&mut self, index: IndexDef) {
        self.indexes.push(index);
    }

    /// Get column by name (case-insensitive fallback for identifiers).
    /// Standard SQL column identifiers are case-insensitive, so after an
    /// exact match fails we fall back to a case-insensitive comparison.
    pub fn get_column(&self, name: &str) -> Option<&ColumnDef> {
        // 🔖 B2: dropped 列不可引用（含大小写不敏感回退臂）。
        if let Some(c) = self.columns.iter().find(|c| c.name == name && !c.dropped) {
            return Some(c);
        }
        let nl = name.to_lowercase();
        let mut found: Option<&ColumnDef> = None;
        for c in self.columns.iter().filter(|c| !c.dropped) {
            if c.name.to_lowercase() == nl {
                if found.is_some() {
                    return None; // ambiguous → treat as not found
                }
                found = Some(c);
            }
        }
        found
    }

    /// Get column position by name (case-insensitive fallback).
    /// Standard SQL column identifiers are case-insensitive.
    pub fn get_column_position(&self, name: &str) -> Option<usize> {
        if let Some(pos) = self.column_map.get(name).copied() {
            return Some(pos);
        }
        self.get_column(name).map(|c| c.position)
    }

    /// Get number of columns
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// Get cached column types slice (zero-alloc)
    pub fn col_types(&self) -> &[ColumnType] {
        &self.cached_col_types
    }

    /// Rebuild column map (call after deserialization)
    pub fn rebuild_column_map(&mut self) {
        self.column_map.clear();
        for col in &self.columns {
            // 🔖 B2: dropped 列不出现在名字映射/名字缓存——引用即
            // ColumnNotFound（SELECT * 也借 names 缓存跳过）。
            if col.dropped {
                continue;
            }
            self.column_map.insert(col.name.clone(), col.position);
        }
        // 🚀 Rebuild column names cache（仅可见列; 物理宽度不变）
        let names: Vec<String> = self
            .columns
            .iter()
            .filter(|c| !c.dropped)
            .map(|c| c.name.clone())
            .collect();
        self.column_names_cache = Some(Arc::new(names));
        // Rebuild cached column types
        self.cached_col_types = self.columns.iter().map(|c| c.col_type.clone()).collect();
    }

    /// Validate a row against this schema
    pub fn validate_row(&self, row: &[crate::types::Value]) -> Result<(), String> {
        if row.len() != self.columns.len() {
            return Err(format!(
                "Column count mismatch: expected {}, got {}",
                self.columns.len(),
                row.len()
            ));
        }

        for (i, col) in self.columns.iter().enumerate() {
            let value = &row[i];

            // 🔖 B2: dropped 列是 NULL 占位槽——不参与校验（类型/约束都
            // 不再适用; DROP 守卫已确保可删）。
            if col.dropped {
                continue;
            }

            // Check null constraint (skip AUTO_INCREMENT — system fills value)
            if !col.nullable && !col.auto_increment && matches!(value, crate::types::Value::Null) {
                return Err(format!("Column '{}' cannot be null", col.name));
            }

            // Type checking
            let type_match = match (&col.col_type, value) {
                // NULL is valid for nullable columns or AUTO_INCREMENT (system fills value)
                (_, crate::types::Value::Null) if col.nullable || col.auto_increment => true,

                // New SQL types
                (ColumnType::Integer, crate::types::Value::Integer(_)) => true,
                // Float → Integer: allow only for whole-number floats that fit in
                // i64 (e.g. overflow promotion from i64::MAX + 100 → Float, then
                // stored back as Integer). Non-whole floats (3.9) are rejected.
                // This was previously rejected entirely, which broke UPDATE SET
                // val = val + 100 when val was near i64::MAX (overflow promotion).
                (ColumnType::Integer, crate::types::Value::Float(f)) => {
                    // Allow whole-number floats (overflow promotion from arithmetic).
                    // Reject fractional floats (3.9) — those are genuine type errors.
                    // 🔑 Also reject floats outside i64 range — `as i64` saturates,
                    // silently truncating the value. Use strict bounds because
                    // i64::MAX as f64 rounds up to 2^63.
                    f.is_finite()
                        && f.fract() == 0.0
                        && *f < 9223372036854775808.0
                        && *f > -9223372036854775809.0
                }
                (ColumnType::Float, crate::types::Value::Float(_)) => true,
                (ColumnType::Float, crate::types::Value::Integer(_)) => true, // Allow integer to float conversion
                // 🔖 Quoted numeric spellings coerce at insert time
                // (coerce_row_to_schema) — includes the IEEE specials
                // 'NaN'/'inf'/'Infinity', which have no SQL literal form.
                (ColumnType::Float, crate::types::Value::Text(t)) => {
                    t.as_str().trim().parse::<f64>().is_ok()
                }
                (ColumnType::Boolean, crate::types::Value::Bool(_)) => true,
                (ColumnType::Text, crate::types::Value::Text(t)) => {
                    // 🔑 The columnar TEXT layout (u32 offsets on disk, u32
                    // length prefix in the builder) supports values up to
                    // u32::MAX; the old 65,534 cap was the u16-prefix legacy.
                    // Keep a sane upper bound to reject accidental garbage
                    // (e.g. wrong variable) before allocating row bytes.
                    if t.as_str().len() > u32::MAX as usize {
                        return Err(format!(
                            "Column '{}': TEXT value of {} bytes exceeds the u32 offset limit",
                            col.name,
                            t.as_str().len()
                        ));
                    }
                    true
                }
                (ColumnType::Spatial, crate::types::Value::Spatial(_)) => true,

                // BLOB: bytes verbatim. 16 MiB default cap — protects the
                // row buffer from accidental whole-file inserts.
                (ColumnType::Blob, crate::types::Value::Blob(b)) => {
                    const MAX_BLOB_BYTES: usize = 16 * 1024 * 1024;
                    if b.len() > MAX_BLOB_BYTES {
                        return Err(format!(
                            "Column '{}': BLOB value of {} bytes exceeds the 16 MiB limit",
                            col.name,
                            b.len()
                        ));
                    }
                    true
                }

                // 🔖 DATE: Date value, a PARSEABLE ISO string (the flat
                // Text arm used to wave through `2024-02-30`, which coerce
                // couldn't parse and storage then stored as raw text), or
                // Timestamp (truncated to the UTC day).
                (ColumnType::Date, crate::types::Value::Date(_)) => true,
                (ColumnType::Date, crate::types::Value::Text(t)) => {
                    crate::types::Date::parse(t.as_str()).is_some()
                }
                (ColumnType::Date, crate::types::Value::Timestamp(_)) => true,
                // Legacy types
                (ColumnType::Timestamp, crate::types::Value::Timestamp(_)) => true,
                // 🔖 Same rule as DATE: the text has to be a timestamp. The
                // flat Text arm accepted anything, and the encoders — which
                // have no way to store a string — wrote `'…Z'`, `'…+08:00'`
                // and `'not a timestamp'` alike as micros 0.
                (ColumnType::Timestamp, crate::types::Value::Text(t)) => {
                    crate::types::Timestamp::parse_iso(t.as_str()).is_some()
                }
                (ColumnType::Timestamp, crate::types::Value::Integer(_)) => true, // micros since epoch
                (ColumnType::Timestamp, crate::types::Value::Date(_)) => true, // midnight UTC of that day
                (ColumnType::Tensor(dim), crate::types::Value::Tensor(t)) => t.dimension() == *dim,
                (ColumnType::Tensor(dim), crate::types::Value::Vector(v)) => v.len() == *dim,

                // Backward compatibility
                (ColumnType::Integer, crate::types::Value::Timestamp(_)) => true,
                (ColumnType::Float, crate::types::Value::Tensor(t)) if t.dimension() == 1 => true, // Single float can be stored as 1D tensor

                _ => false,
            };

            if !type_match {
                return Err(format!(
                    "Type mismatch for column '{}': expected {:?}",
                    col.name, col.col_type
                ));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ArcString, Timestamp, Value};
    use std::sync::Arc;

    #[test]
    fn test_column_def() {
        let col = ColumnDef::new("id".into(), ColumnType::Integer, 0).not_null();
        assert_eq!(col.name, "id");
        assert_eq!(col.position, 0);
        assert!(!col.nullable);
    }

    #[test]
    fn test_table_schema() {
        let mut schema = TableSchema::new(
            "users".into(),
            vec![
                ColumnDef::new("id".into(), ColumnType::Integer, 0).not_null(),
                ColumnDef::new("name".into(), ColumnType::Text, 1),
                ColumnDef::new("created_at".into(), ColumnType::Timestamp, 2),
            ],
        );

        assert_eq!(schema.column_count(), 3);
        assert_eq!(schema.get_column_position("name"), Some(1));

        // Add index
        schema.add_index(IndexDef::new(
            "users_name_idx".into(),
            "users".into(),
            "name".into(),
            IndexType::FullText,
        ));

        assert_eq!(schema.indexes.len(), 1);
    }

    #[test]
    fn test_validate_row() {
        let schema = TableSchema::new(
            "test".into(),
            vec![
                ColumnDef::new("id".into(), ColumnType::Timestamp, 0),
                ColumnDef::new("name".into(), ColumnType::Text, 1),
            ],
        );

        // Valid row
        let row = vec![
            Value::Timestamp(Timestamp::from_micros(123)),
            Value::Text(ArcString(Arc::from("test"))),
        ];
        assert!(schema.validate_row(&row).is_ok());

        // Invalid: wrong column count
        let row = vec![Value::Timestamp(Timestamp::from_micros(123))];
        assert!(schema.validate_row(&row).is_err());
    }

    #[test]
    fn test_ttl_duration_display() {
        assert_eq!(format!("{}", TTLDuration::from_days(7)), "7d");
        assert_eq!(format!("{}", TTLDuration::from_hours(12)), "12h");
        assert_eq!(format!("{}", TTLDuration::from_mins(30)), "30m");
        assert_eq!(format!("{}", TTLDuration::from_secs(3600)), "1h");
    }
}
