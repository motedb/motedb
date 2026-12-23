/// Table registry for managing table metadata
use crate::error::{Result, StorageError};
use crate::types::{IndexDef, TableSchema};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

/// Table registry metadata (persisted to disk)
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RegistryMetadata {
    /// Table name -> TableSchema
    tables: HashMap<String, TableSchema>,
    /// Index name -> (table_name, column_name)
    index_map: HashMap<String, (String, String)>,
    /// Next table ID for sequential assignment (replaces hash-based keys)
    next_table_id: u32,
    /// Table name -> assigned table_id (stable, collision-free)
    table_ids: HashMap<String, u32>,
    /// Reverse lookup: table_id -> table_name (avoids linear scan)
    #[serde(default)]
    id_to_name: HashMap<u32, String>,
    /// Persisted AUTO_INCREMENT counters: table_name -> last assigned value
    /// Avoids full table scan on startup for crash recovery.
    #[serde(default)]
    auto_increment_counters: HashMap<String, i64>,
}

/// v0.12/v0.13 catalog shape: identical to `RegistryMetadata` except
/// `TableSchema` lacks `episode_config` (field added in v0.14). bincode is
/// positional, so the modern struct cannot decode legacy bytes directly —
/// the open path retries once through this mirror (see §11 format
/// migration matrix, tests/test_format_migration.rs).
#[derive(Debug, Deserialize)]
struct RegistryMetadataV013 {
    tables: HashMap<String, crate::types::TableSchemaLegacyV013>,
    #[serde(default)]
    index_map: HashMap<String, (String, String)>,
    #[serde(default)]
    next_table_id: u32,
    #[serde(default)]
    table_ids: HashMap<String, u32>,
    #[serde(default)]
    id_to_name: HashMap<u32, String>,
    #[serde(default)]
    auto_increment_counters: HashMap<String, i64>,
}

/// 🔖 B2（0.18）: 0.14–0.17 registry 形状（TableSchemaV017 列形状）。
#[derive(Debug, Deserialize)]
struct RegistryMetadataV017 {
    tables: HashMap<String, crate::types::TableSchemaV017>,
    #[serde(default)]
    index_map: HashMap<String, (String, String)>,
    #[serde(default)]
    next_table_id: u32,
    #[serde(default)]
    table_ids: HashMap<String, u32>,
    #[serde(default)]
    id_to_name: HashMap<u32, String>,
    #[serde(default)]
    auto_increment_counters: HashMap<String, i64>,
}

/// 🔴 0.18.8: the registry shape of 0.18.0–0.18.7 (`TableSchemaV0187`: no
/// `keys_guarded`). No release from 0.18.8 on writes it; the mirror is how
/// 0.18.8 reads every database that an earlier release wrote.
#[derive(Debug, Deserialize, Serialize)]
struct RegistryMetadataV0187 {
    tables: HashMap<String, crate::types::TableSchemaV0187>,
    #[serde(default)]
    index_map: HashMap<String, (String, String)>,
    #[serde(default)]
    next_table_id: u32,
    #[serde(default)]
    table_ids: HashMap<String, u32>,
    #[serde(default)]
    id_to_name: HashMap<u32, String>,
    #[serde(default)]
    auto_increment_counters: HashMap<String, i64>,
}

impl From<RegistryMetadataV0187> for RegistryMetadata {
    fn from(v: RegistryMetadataV0187) -> Self {
        RegistryMetadata {
            tables: v
                .tables
                .into_iter()
                .map(|(k, s)| (k, TableSchema::from(s)))
                .collect(),
            index_map: v.index_map,
            next_table_id: v.next_table_id,
            table_ids: v.table_ids,
            id_to_name: v.id_to_name,
            auto_increment_counters: v.auto_increment_counters,
        }
    }
}

impl From<RegistryMetadataV017> for RegistryMetadata {
    fn from(v: RegistryMetadataV017) -> Self {
        RegistryMetadata {
            tables: v
                .tables
                .into_iter()
                .map(|(k, s)| (k, TableSchema::from(s)))
                .collect(),
            index_map: v.index_map,
            next_table_id: v.next_table_id,
            table_ids: v.table_ids,
            id_to_name: v.id_to_name,
            auto_increment_counters: v.auto_increment_counters,
        }
    }
}

impl From<RegistryMetadataV013> for RegistryMetadata {
    fn from(v: RegistryMetadataV013) -> Self {
        RegistryMetadata {
            // Episodes are derived data — None is the faithful value for a
            // pre-v0.14 schema.
            tables: v
                .tables
                .into_iter()
                .map(|(k, s)| (k, TableSchema::from(s)))
                .collect(),
            index_map: v.index_map,
            next_table_id: v.next_table_id,
            table_ids: v.table_ids,
            id_to_name: v.id_to_name,
            auto_increment_counters: v.auto_increment_counters,
        }
    }
}

/// Decode the bytes of the catalog: in the current shape, or — bincode being
/// positional, so that a shape cannot read the bytes of another — through
/// the mirror of the shape that wrote them, newest first. A catalog no
/// mirror reads is reported with the error of the current shape.
fn decode_catalog(data: &[u8]) -> Result<RegistryMetadata> {
    let modern_err = match bincode::deserialize::<RegistryMetadata>(data) {
        Ok(m) => return Ok(m),
        Err(e) => e.to_string(),
    };
    bincode::deserialize::<RegistryMetadataV0187>(data)
        .ok()
        .map(RegistryMetadata::from)
        .or_else(|| {
            bincode::deserialize::<RegistryMetadataV017>(data)
                .ok()
                .map(RegistryMetadata::from)
        })
        .or_else(|| {
            bincode::deserialize::<RegistryMetadataV013>(data)
                .ok()
                .map(RegistryMetadata::from)
        })
        .ok_or_else(|| {
            StorageError::Serialization(format!(
                "the catalog is in the shape of no release this version knows ({modern_err})"
            ))
        })
}

/// Table registry for managing table schemas
pub struct TableRegistry {
    /// Metadata (protected by RwLock)
    metadata: Arc<RwLock<RegistryMetadata>>,
    /// Schema cache: avoids cloning entire TableSchema on every query.
    /// Invalidated on any DDL change. Uses parking_lot for concurrent reads.
    /// 🚀 ArcSwap schema 缓存：每次 execute 的 get_table 都拿读锁 ——
    /// 单 RwLock 读计数多核弹跳（并发 execute 负扩展的第三个来源）。
    /// 读多写极少（首次访问填充、DDL 失效），ArcSwap 读侧完全无锁。
    schema_cache: arc_swap::ArcSwap<HashMap<String, Arc<TableSchema>>>,
    /// Table ID cache: avoids acquiring metadata lock for every composite key construction.
    /// Invalidated on CREATE TABLE / DROP TABLE. Uses parking_lot for lock-free reads.
    table_id_cache: parking_lot::RwLock<HashMap<String, u32>>,
    /// Persistence file path (legacy standalone mode — used when no
    /// MetaStore is provided, e.g. low-level unit tests)
    persist_path: PathBuf,
    /// 🔑 F2: set when auto-increment counters (or anything else persisted
    /// ONLY at checkpoint cadence) changed since the last durable persist.
    /// Checkpoints skip the catalog rewrite when clean — a full meta.bin
    /// rewrite per checkpoint for UNCHANGED counters was ~5ms of pure fsync.
    counters_dirty: std::sync::atomic::AtomicBool,
    /// 🔑 P3 unified metadata: when set, persist()/load go through the shared
    /// `meta.bin` container instead of the standalone `catalog.bin`.
    meta: Option<std::sync::Arc<crate::database::meta_store::MetaStore>>,
    /// 🔴 0.18.8: counts the changes to any table's layout — a table made,
    /// dropped, given a column, a column dropped or renamed. Whatever was
    /// worked out from a schema (the prepared statements' fast path keeps
    /// column positions, see `api::FastPkMeta`) compares the number it was
    /// worked out at with [`Self::generation`] before it is used again.
    generation: std::sync::atomic::AtomicU64,
}

impl TableRegistry {
    /// Create a new table registry (legacy standalone-file mode; prefer
    /// [`Self::new_with_meta`] inside the database).
    pub fn new<P: AsRef<Path>>(data_dir: P) -> Result<Self> {
        Self::build(data_dir, None)
    }

    /// Create a table registry backed by the unified `meta.bin` container.
    /// The catalog section payload format is IDENTICAL to the legacy
    /// `catalog.bin` bytes, so migration is byte-transparent.
    pub fn new_with_meta<P: AsRef<Path>>(
        data_dir: P,
        meta: std::sync::Arc<crate::database::meta_store::MetaStore>,
    ) -> Result<Self> {
        Self::build(data_dir, Some(meta))
    }

    fn build<P: AsRef<Path>>(
        data_dir: P,
        meta_store: Option<std::sync::Arc<crate::database::meta_store::MetaStore>>,
    ) -> Result<Self> {
        let persist_path = data_dir.as_ref().join("catalog.bin");

        // Create directory if it doesn't exist
        if let Some(parent) = persist_path.parent() {
            fs::create_dir_all(parent).map_err(StorageError::Io)?;
        }

        // Try to load existing metadata (unified container first)
        let existing: Option<Vec<u8>> = match &meta_store {
            Some(m) => m.load_section(crate::database::meta_store::MetaSection::Catalog),
            None => persist_path
                .exists()
                .then(|| fs::read(&persist_path).ok())
                .flatten(),
        };
        let metadata = if let Some(data) = existing {
            // 🔒 0.18.0–0.18.7: no `keys_guarded`; 🔖 B2（0.18）: 0.14–0.17 have
            // no `dropped`; 🔒 v0.12/v0.13: no `episode_config`. Each has its
            // mirror in `decode_catalog`, newest first.
            let mut meta: RegistryMetadata = decode_catalog(&data)?;

            // Rebuild column maps after deserialization
            for schema in meta.tables.values_mut() {
                schema.rebuild_column_map();
            }

            // Rebuild reverse id_to_name map if missing (backward compat)
            if meta.id_to_name.is_empty() && !meta.table_ids.is_empty() {
                for (name, &id) in &meta.table_ids {
                    meta.id_to_name.insert(id, name.clone());
                }
            }

            meta
        } else {
            RegistryMetadata {
                tables: HashMap::new(),
                index_map: HashMap::new(),
                next_table_id: 1, // 0 reserved for "_default"
                table_ids: HashMap::new(),
                id_to_name: HashMap::new(),
                auto_increment_counters: HashMap::new(),
            }
        };

        Ok(Self {
            metadata: Arc::new(RwLock::new(metadata)),
            schema_cache: arc_swap::ArcSwap::from_pointee(HashMap::new()),
            table_id_cache: parking_lot::RwLock::new(HashMap::new()),
            persist_path,
            counters_dirty: std::sync::atomic::AtomicBool::new(false),
            meta: meta_store,
            generation: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// 🔴 0.18.8: how many times a table's layout changed since this process
    /// opened the catalog (see the field of the same name).
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::Acquire)
    }

    fn bump_generation(&self) {
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    /// Create a new table
    pub fn create_table(&self, mut schema: TableSchema) -> Result<()> {
        let mut meta = self
            .metadata
            .write()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        // Check if table already exists
        if meta.tables.contains_key(&schema.name) {
            return Err(StorageError::InvalidData(format!(
                "Table '{}' already exists",
                schema.name
            )));
        }

        // Validate and register indexes
        for index in &schema.indexes {
            if meta.index_map.contains_key(&index.name) {
                return Err(StorageError::InvalidData(format!(
                    "Index '{}' already exists",
                    index.name
                )));
            }
        }

        // Rebuild column map
        schema.rebuild_column_map();

        // 🔴 0.18.8: from here on every row of the table goes through
        // `pk_key::check_rows` — the table's rows sit under their own keys.
        // A schema built by hand (`TableSchema::new`) says `false` until here.
        schema.keys_guarded = true;

        // Register indexes
        for index in &schema.indexes {
            meta.index_map.insert(
                index.name.clone(),
                (index.table_name.clone(), index.column_name.clone()),
            );
        }

        // Assign a stable table_id (collision-free, sequential)
        let table_id = meta.next_table_id;
        meta.next_table_id += 1;
        meta.table_ids.insert(schema.name.clone(), table_id);
        meta.id_to_name.insert(table_id, schema.name.clone());

        // Insert table
        meta.tables.insert(schema.name.clone(), schema);

        // Persist to disk
        drop(meta);

        // Invalidate schema cache (new table may affect lookups)
        self.schema_cache.rcu(|_| Arc::new(HashMap::new()));
        self.table_id_cache.write().clear();

        self.bump_generation();
        self.persist()?;

        Ok(())
    }

    /// Drop a table
    pub fn drop_table(&self, table_name: &str) -> Result<()> {
        let mut meta = self
            .metadata
            .write()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        // Check if table exists
        let schema = meta.tables.remove(table_name).ok_or_else(|| {
            StorageError::InvalidData(format!("Table '{}' not found", table_name))
        })?;

        // Remove indexes
        for index in &schema.indexes {
            meta.index_map.remove(&index.name);
        }

        // Remove from id maps
        if let Some(id) = meta.table_ids.remove(table_name) {
            meta.id_to_name.remove(&id);
        }

        // Persist to disk
        drop(meta);

        // Invalidate schema cache (dropped table)
        self.schema_cache.rcu(|cur| {
            let mut next: HashMap<String, Arc<TableSchema>> = HashMap::new();
            for (k, v) in cur.iter() {
                if k != table_name {
                    next.insert(k.clone(), Arc::clone(v));
                }
            }
            Arc::new(next)
        });
        self.table_id_cache.write().remove(table_name);

        self.bump_generation();
        self.persist()?;

        Ok(())
    }

    /// Add a column to an existing table's schema (ALTER TABLE ADD COLUMN).
    /// The column is appended at the end. Existing rows get the default value
    /// (or NULL) when read — no rewrite of stored data is needed because the
    /// row decoder checks schema.columns.len() and fills missing positions.
    pub fn add_column(
        &self,
        table_name: &str,
        col_name: &str,
        col_type: crate::types::ColumnType,
        default_value: Option<&crate::types::Value>,
        nullable: bool,
    ) -> Result<()> {
        let _ = default_value; // Reserved for future DEFAULT clause support.
        let mut meta = self
            .metadata
            .write()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        let schema = meta.tables.get_mut(table_name).ok_or_else(|| {
            StorageError::InvalidData(format!("Table '{}' not found", table_name))
        })?;

        // Don't allow duplicate column names.
        if schema.columns.iter().any(|c| c.name == col_name) {
            return Err(StorageError::InvalidData(format!(
                "Column '{}' already exists in table '{}'",
                col_name, table_name
            )));
        }

        let pos = schema.columns.len();
        let mut col_def = crate::types::ColumnDef::new(col_name.to_string(), col_type, pos);
        col_def.nullable = nullable;
        // Store the DEFAULT so existing rows read back the default value
        // (rather than NULL) for the new column.
        col_def.default_value = default_value.cloned();
        schema.columns.push(col_def);
        schema.rebuild_column_map();

        drop(meta);

        // Invalidate schema cache so the new column is visible.
        self.schema_cache.rcu(|cur| {
            let mut next: HashMap<String, Arc<TableSchema>> = HashMap::new();
            for (k, v) in cur.iter() {
                if k != table_name {
                    next.insert(k.clone(), Arc::clone(v));
                }
            }
            Arc::new(next)
        });

        self.bump_generation();
        self.persist()?;

        Ok(())
    }

    /// 🔖 B2（0.18）: ALTER TABLE DROP COLUMN——逻辑删除。position/物理宽度
    /// 不变; 名字映射与名字缓存跳过该列（引用即 ColumnNotFound）。
    pub fn drop_column(&self, table_name: &str, col_name: &str) -> Result<()> {
        let mut meta = self
            .metadata
            .write()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;
        let schema = meta.tables.get_mut(table_name).ok_or_else(|| {
            StorageError::InvalidData(format!("Table '{}' not found", table_name))
        })?;
        let col = schema
            .columns
            .iter_mut()
            .find(|c| c.name == col_name)
            .ok_or_else(|| {
                StorageError::InvalidData(format!(
                    "Column '{}' not found in table '{}'",
                    col_name, table_name
                ))
            })?;
        col.dropped = true;
        schema.rebuild_column_map();
        drop(meta);
        self.rcu_drop_schema(table_name);
        self.bump_generation();
        self.persist()?;
        Ok(())
    }

    /// 🔖 B2（0.18）: ALTER TABLE RENAME COLUMN——纯 schema 层（列按位置
    /// 存储）。position 不变，仅改名字映射。
    pub fn rename_column(&self, table_name: &str, old_name: &str, new_name: &str) -> Result<()> {
        let mut meta = self
            .metadata
            .write()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;
        let schema = meta.tables.get_mut(table_name).ok_or_else(|| {
            StorageError::InvalidData(format!("Table '{}' not found", table_name))
        })?;
        let col = schema
            .columns
            .iter_mut()
            .find(|c| c.name == old_name && !c.dropped)
            .ok_or_else(|| {
                StorageError::InvalidData(format!(
                    "Column '{}' not found in table '{}'",
                    old_name, table_name
                ))
            })?;
        col.name = new_name.to_string();
        schema.rebuild_column_map();
        drop(meta);
        self.rcu_drop_schema(table_name);
        self.bump_generation();
        self.persist()?;
        Ok(())
    }

    /// 使某表的 schema 缓存失效（下一次 get_table 重新克隆入 Arc）。
    fn rcu_drop_schema(&self, table_name: &str) {
        self.schema_cache.rcu(|cur| {
            let mut next: HashMap<String, Arc<TableSchema>> = HashMap::new();
            for (k, v) in cur.iter() {
                if k != table_name {
                    next.insert(k.clone(), Arc::clone(v));
                }
            }
            Arc::new(next)
        });
    }

    /// Get table schema (returns Arc clone — O(1) refcount bump via schema cache)
    ///
    /// On first access, the schema is cloned into an Arc and cached.
    /// Subsequent calls return a cheap Arc::clone (atomic refcount bump).
    /// Cache is invalidated on any DDL change.
    pub fn get_table(&self, table_name: &str) -> Result<Arc<TableSchema>> {
        // Fast path: check schema cache (cheap read lock, no struct cloning)
        {
            let cache = self.schema_cache.load();
            if let Some(cached) = cache.get(table_name) {
                return Ok(Arc::clone(cached));
            }
        }

        // Slow path: read from metadata, populate cache
        let meta = self
            .metadata
            .read()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        let schema = meta.tables.get(table_name).ok_or_else(|| {
            StorageError::InvalidData(format!("Table '{}' not found", table_name))
        })?;

        let arc_schema = Arc::new(schema.clone());

        // Populate cache（rcu：读侧无锁，插入仅在慢路径发生）
        self.schema_cache.rcu(|cur| {
            if cur.contains_key(table_name) {
                return Arc::clone(cur);
            }
            let mut next: HashMap<String, Arc<TableSchema>> = HashMap::with_capacity(cur.len() + 1);
            for (k, v) in cur.iter() {
                next.insert(k.clone(), Arc::clone(v));
            }
            next.insert(table_name.to_string(), Arc::clone(&arc_schema));
            Arc::new(next)
        });

        Ok(arc_schema)
    }

    /// List all tables
    pub fn list_tables(&self) -> Result<Vec<String>> {
        let meta = self
            .metadata
            .read()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        Ok(meta.tables.keys().cloned().collect())
    }

    /// Check if table exists
    pub fn table_exists(&self, table_name: &str) -> bool {
        self.metadata
            .read()
            .map(|meta| meta.tables.contains_key(table_name))
            .unwrap_or(false)
    }

    /// Add index to existing table
    pub fn add_index(&self, index: IndexDef) -> Result<()> {
        let table_name = index.table_name.clone();
        let mut meta = self
            .metadata
            .write()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        // Check if index already exists
        if meta.index_map.contains_key(&index.name) {
            return Err(StorageError::InvalidData(format!(
                "Index '{}' already exists",
                index.name
            )));
        }

        // Check if table exists and column exists
        if !meta.tables.contains_key(&index.table_name) {
            return Err(StorageError::InvalidData(format!(
                "Table '{}' not found",
                index.table_name
            )));
        }

        if let Some(table) = meta.tables.get(&index.table_name) {
            if table.get_column(&index.column_name).is_none() {
                return Err(StorageError::InvalidData(format!(
                    "Column '{}' not found in table '{}'",
                    index.column_name, index.table_name
                )));
            }
        }

        // Register index
        meta.index_map.insert(
            index.name.clone(),
            (index.table_name.clone(), index.column_name.clone()),
        );

        // Add index to table
        if let Some(table) = meta.tables.get_mut(&index.table_name) {
            table.add_index(index);
        }

        // Persist to disk
        drop(meta);

        // Invalidate schema cache (index added — schema changed)
        self.schema_cache.rcu(|cur| {
            let mut next: HashMap<String, Arc<TableSchema>> = HashMap::new();
            for (k, v) in cur.iter() {
                if k != &table_name {
                    next.insert(k.clone(), Arc::clone(v));
                }
            }
            Arc::new(next)
        });

        self.persist()?;

        Ok(())
    }

    /// Get index definition
    pub fn get_index(&self, index_name: &str) -> Result<IndexDef> {
        let meta = self
            .metadata
            .read()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        let (table_name, _column_name) = meta.index_map.get(index_name).ok_or_else(|| {
            StorageError::InvalidData(format!("Index '{}' not found", index_name))
        })?;

        let table = meta.tables.get(table_name).ok_or_else(|| {
            StorageError::InvalidData(format!("Table '{}' not found", table_name))
        })?;

        table
            .indexes
            .iter()
            .find(|idx| idx.name == index_name)
            .cloned()
            .ok_or_else(|| StorageError::InvalidData(format!("Index '{}' not found", index_name)))
    }

    /// 🔧 FIX: Find vector index by table and column name
    /// Returns the actual index name (user-specified, not auto-generated)
    pub fn find_vector_index(&self, table_name: &str, column_name: &str) -> Result<String> {
        let meta = self
            .metadata
            .read()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        // Search through index_map for a matching (table, column) pair
        for (index_name, (idx_table, idx_col)) in meta.index_map.iter() {
            if idx_table == table_name && idx_col == column_name {
                // Verify it's a vector index
                if let Some(table) = meta.tables.get(table_name) {
                    if let Some(index) = table.indexes.iter().find(|idx| &idx.name == index_name) {
                        if matches!(index.index_type, crate::types::IndexType::Vector { .. }) {
                            return Ok(index_name.clone());
                        }
                    }
                }
            }
        }

        Err(StorageError::InvalidData(format!(
            "No vector index found for {}.{}",
            table_name, column_name
        )))
    }

    /// Get the stable table_id for a table name.
    ///
    /// Returns the collision-free sequential ID assigned to this table.
    /// Used for composite key generation instead of hash.
    ///
    /// Uses a parking_lot cache for lock-free reads after warm-up.
    pub fn get_table_id(&self, table_name: &str) -> Result<u32> {
        // Fast path: check cache (parking_lot read lock, near-zero overhead)
        {
            let cache = self.table_id_cache.read();
            if let Some(&id) = cache.get(table_name) {
                return Ok(id);
            }
        }

        // Slow path: acquire metadata lock, populate cache
        let meta = self
            .metadata
            .read()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        let id = meta
            .table_ids
            .get(table_name)
            .copied()
            .ok_or_else(|| StorageError::TableNotFound(table_name.to_string()))?;

        // Populate cache
        {
            let mut cache = self.table_id_cache.write();
            cache.entry(table_name.to_string()).or_insert(id);
        }

        Ok(id)
    }

    /// Get table name by table_id (reverse lookup for flush callback).
    ///
    /// Uses reverse index for O(1) lookup instead of linear scan.
    pub fn get_table_name_by_id(&self, table_id: u32) -> Result<String> {
        let meta = self
            .metadata
            .read()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        meta.id_to_name
            .get(&table_id)
            .cloned()
            .ok_or_else(|| StorageError::InvalidData(format!("No table found for id {}", table_id)))
    }

    /// Get or assign a table_id for the "_default" internal table.
    ///
    /// Called during database creation/opening to ensure the implicit
    /// "_default" table always has a stable id (= 0).
    pub fn ensure_default_table_id(&self) -> Result<()> {
        let mut meta = self
            .metadata
            .write()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        if !meta.table_ids.contains_key("_default") {
            meta.table_ids.insert("_default".to_string(), 0);
        }

        drop(meta);
        Ok(())
    }

    /// Get persisted AUTO_INCREMENT counter for a table.
    ///
    /// Returns the last assigned value, or None if not persisted.
    /// Used during startup to avoid full table scan for counter recovery.
    pub fn get_auto_increment_counter(&self, table_name: &str) -> Option<i64> {
        let meta = self.metadata.read().ok()?;
        meta.auto_increment_counters.get(table_name).copied()
    }

    /// Update persisted AUTO_INCREMENT counter for a table.
    ///
    /// Called after each insert that uses AUTO_INCREMENT.
    /// The counter is batch-persisted during checkpoint for efficiency.
    pub fn update_auto_increment_counter(&self, table_name: &str, value: i64) -> Result<()> {
        let mut meta = self
            .metadata
            .write()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;
        // In place once the table has an entry: this runs for every INSERT of
        // an auto-increment table, and used to allocate a String each time.
        match meta.auto_increment_counters.get_mut(table_name) {
            Some(stored) => *stored = value,
            None => {
                meta.auto_increment_counters
                    .insert(table_name.to_string(), value);
            }
        }
        // 🔑 hold the write lock while marking — snapshot takes the same
        // lock, so a bump can never interleave between payload-read and
        // flag-clear on the checkpoint side.
        self.counters_dirty
            .store(true, std::sync::atomic::Ordering::Release);
        drop(meta);
        // Note: don't persist on every update — too expensive.
        // Caller (checkpoint) will persist periodically.
        Ok(())
    }

    /// Persist AUTO_INCREMENT counters to disk (called during checkpoint).
    pub fn persist_auto_increment_counters(&self) -> Result<()> {
        self.persist()
    }

    /// Persist metadata to disk (atomic: write to temp, fsync, rename).
    /// 🔑 P3: through the unified `meta.bin` container when wired; standalone
    /// `catalog.bin` otherwise (low-level tests only).
    fn persist(&self) -> Result<()> {
        let meta = self
            .metadata
            .read()
            .map_err(|e| StorageError::InvalidData(e.to_string()))?;

        let data =
            bincode::serialize(&*meta).map_err(|e| StorageError::Serialization(e.to_string()))?;
        drop(meta);

        let r = match &self.meta {
            Some(m) => m.update_section(crate::database::meta_store::MetaSection::Catalog, data),
            None => {
                let tmp_path = self.persist_path.with_extension("bin.tmp");
                {
                    let mut f = std::fs::File::create(&tmp_path).map_err(StorageError::Io)?;
                    std::io::Write::write_all(&mut f, &data).map_err(StorageError::Io)?;
                    f.sync_data().map_err(StorageError::Io)?;
                }
                std::fs::rename(&tmp_path, &self.persist_path).map_err(StorageError::Io)?;
                Ok(())
            }
        };
        if r.is_ok() {
            self.clear_counters_dirty();
        }
        r
    }

    /// 🔑 F2: snapshot of the catalog payload WHEN (and only when) counters
    /// changed since the last durable persist. The flag clears atomically
    /// with the snapshot under the metadata read — a concurrent bump after
    /// the snapshot re-marks dirty and the next checkpoint persists it.
    pub fn catalog_payload_if_dirty(&self) -> Option<Result<Vec<u8>>> {
        if !self
            .counters_dirty
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return None;
        }
        // Write lock: pairs with the writer's mark-under-lock so the
        // snapshot+clear can't lose a concurrent bump.
        let meta = match self.metadata.write() {
            Ok(m) => m,
            Err(e) => return Some(Err(StorageError::InvalidData(e.to_string()))),
        };
        let data =
            bincode::serialize(&*meta).map_err(|e| StorageError::Serialization(e.to_string()));
        drop(meta);
        // 🔑 NOT cleared here — the flag clears via clear_counters_dirty()
        // ONLY after the caller durably persists the payload. Clearing
        // before a possibly-failing write could drop the dirty mark on an
        // IO error → AUTO_INCREMENT counters silently unpersisted → id
        // reuse after crash.
        Some(data)
    }

    /// Clear the dirty flag after a successful durable persist.
    pub fn clear_counters_dirty(&self) {
        self.counters_dirty
            .store(false, std::sync::atomic::Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ColumnDef, ColumnType, IndexType};

    #[test]
    fn test_create_and_get_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let registry = TableRegistry::new(temp_dir.path()).unwrap();

        let schema = TableSchema::new(
            "users".into(),
            vec![
                ColumnDef::new("id".into(), ColumnType::Integer, 0),
                ColumnDef::new("name".into(), ColumnType::Text, 1),
            ],
        );

        registry.create_table(schema.clone()).unwrap();

        let retrieved = registry.get_table("users").unwrap();
        assert_eq!(retrieved.name, "users");
        assert_eq!(retrieved.column_count(), 2);
    }

    #[test]
    fn test_drop_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let registry = TableRegistry::new(temp_dir.path()).unwrap();

        let schema = TableSchema::new("test".into(), vec![]);
        registry.create_table(schema).unwrap();

        assert!(registry.table_exists("test"));

        registry.drop_table("test").unwrap();
        assert!(!registry.table_exists("test"));
    }

    #[test]
    fn test_list_tables() {
        let temp_dir = tempfile::tempdir().unwrap();
        let registry = TableRegistry::new(temp_dir.path()).unwrap();

        registry
            .create_table(TableSchema::new("t1".into(), vec![]))
            .unwrap();
        registry
            .create_table(TableSchema::new("t2".into(), vec![]))
            .unwrap();

        let tables = registry.list_tables().unwrap();
        assert_eq!(tables.len(), 2);
        assert!(tables.contains(&"t1".to_string()));
        assert!(tables.contains(&"t2".to_string()));
    }

    #[test]
    fn test_add_index() {
        let temp_dir = tempfile::tempdir().unwrap();
        let registry = TableRegistry::new(temp_dir.path()).unwrap();

        let schema = TableSchema::new(
            "articles".into(),
            vec![
                ColumnDef::new("id".into(), ColumnType::Integer, 0),
                ColumnDef::new("title".into(), ColumnType::Text, 1),
            ],
        );

        registry.create_table(schema.clone()).unwrap();

        // Add index
        let index = IndexDef::new(
            "articles_title_idx".into(),
            "articles".into(),
            "title".into(),
            IndexType::FullText,
        );

        registry.add_index(index).unwrap();

        // Verify index exists
        let retrieved_index = registry.get_index("articles_title_idx").unwrap();
        assert_eq!(retrieved_index.column_name, "title");
    }

    #[test]
    fn test_persistence() {
        let temp_dir = tempfile::tempdir().unwrap();

        // Create registry and add table
        {
            let registry = TableRegistry::new(temp_dir.path()).unwrap();
            let schema = TableSchema::new(
                "persistent".into(),
                vec![ColumnDef::new("id".into(), ColumnType::Integer, 0)],
            );
            registry.create_table(schema).unwrap();
        }

        // Reload registry
        {
            let registry = TableRegistry::new(temp_dir.path()).unwrap();
            assert!(registry.table_exists("persistent"));
            let schema = registry.get_table("persistent").unwrap();
            assert_eq!(schema.column_count(), 1);
        }
    }

    fn id_column() -> ColumnDef {
        ColumnDef::new("id".into(), ColumnType::Integer, 0)
    }

    /// 🔴 0.18.8: a table is guarded from its creation — the flag is in the
    /// catalog, so it survives a reopen — while a schema built by hand is
    /// not. The paths that change a table in place keep it.
    #[test]
    fn a_table_is_guarded_from_its_creation_and_stays_so() {
        let temp_dir = tempfile::tempdir().unwrap();
        let schema = TableSchema::new("t".into(), vec![id_column()]).with_primary_key("id".into());
        assert!(!schema.keys_guarded);
        {
            let registry = TableRegistry::new(temp_dir.path()).unwrap();
            registry.create_table(schema).unwrap();
            assert!(registry.get_table("t").unwrap().keys_guarded);
            registry
                .add_column("t", "v", ColumnType::Integer, None, true)
                .unwrap();
            registry.rename_column("t", "v", "w").unwrap();
            assert!(registry.get_table("t").unwrap().keys_guarded);
        }
        let registry = TableRegistry::new(temp_dir.path()).unwrap();
        assert!(registry.get_table("t").unwrap().keys_guarded);
    }

    /// 🔴 0.18.8: the catalog of 0.18.0–0.18.7 — the current shape cannot
    /// read it, the V0187 mirror can. Its tables are not guarded: a table
    /// created after the upgrade is, and the reopen reads both in the new
    /// shape.
    #[test]
    fn a_catalog_of_0_18_7_opens_and_its_tables_are_not_guarded() {
        use crate::types::{TableSchemaV0187, TableType};
        let temp_dir = tempfile::tempdir().unwrap();
        let old_meta = RegistryMetadataV0187 {
            tables: HashMap::from([(
                "old".to_string(),
                TableSchemaV0187 {
                    name: "old".into(),
                    columns: vec![id_column()],
                    indexes: Vec::new(),
                    primary_key_column: Some("id".into()),
                    primary_key_auto_increment: true,
                    auto_increment_start: None,
                    episode_config: None,
                    table_type: TableType::Standard,
                    timeseries_column: None,
                    ttl: None,
                },
            )]),
            index_map: HashMap::new(),
            next_table_id: 2,
            table_ids: HashMap::from([("old".to_string(), 1)]),
            id_to_name: HashMap::from([(1, "old".to_string())]),
            auto_increment_counters: HashMap::from([("old".to_string(), 50)]),
        };
        let bytes = bincode::serialize(&old_meta).unwrap();
        assert!(bincode::deserialize::<RegistryMetadata>(&bytes).is_err());
        fs::write(temp_dir.path().join("catalog.bin"), &bytes).unwrap();

        let registry = TableRegistry::new(temp_dir.path()).unwrap();
        let old = registry.get_table("old").unwrap();
        assert!(!old.keys_guarded);
        assert!(old.primary_key_auto_increment);
        assert_eq!(old.column_count(), 1);
        assert_eq!(registry.get_auto_increment_counter("old"), Some(50));
        assert_eq!(registry.get_table_id("old").unwrap(), 1);
        assert_eq!(registry.get_table_name_by_id(1).unwrap(), "old");

        registry
            .create_table(TableSchema::new("new".into(), vec![id_column()]))
            .unwrap();
        assert_eq!(registry.get_table_id("new").unwrap(), 2);
        assert!(registry.get_table("new").unwrap().keys_guarded);

        let registry = TableRegistry::new(temp_dir.path()).unwrap();
        assert!(!registry.get_table("old").unwrap().keys_guarded);
        assert!(registry.get_table("new").unwrap().keys_guarded);
        assert_eq!(registry.get_table_id("new").unwrap(), 2);
    }
}
