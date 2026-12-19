//! Index Metadata Management
//!
//! Tracks all indexes created on tables, supporting:
//! - Custom index names
//! - Index type tracking (Column/Vector/Text/Octree)
//! - Table/column relationships
//! - Persistent metadata storage
//! - Stale marking for indexes that failed to update

use crate::{Result, StorageError};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Arc;

/// Index type
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum IndexType {
    Column,
    Vector,
    Text,
    Octree,
}

/// Index metadata entry
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexMetadata {
    /// Index name (user-specified or auto-generated)
    pub name: String,

    /// Table name
    pub table_name: String,

    /// Column name
    pub column_name: String,

    /// Index type
    pub index_type: IndexType,

    /// Creation timestamp
    pub created_at: u64,

    /// Whether this index is stale (out-of-sync with data).
    /// Set when an index update fails; cleared on successful rebuild.
    #[serde(default)]
    pub stale: bool,

    /// Distance metric for vector indexes ("l2" or "cosine")
    #[serde(default)]
    pub metric: Option<String>,
}

impl IndexMetadata {
    pub fn new(
        name: String,
        table_name: String,
        column_name: String,
        index_type: IndexType,
    ) -> Self {
        let created_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);

        Self {
            name,
            table_name,
            column_name,
            index_type,
            created_at,
            stale: false,
            metric: None,
        }
    }

    /// 这个索引在磁盘上的文件 / 目录（`indexes/` 之下）—— 建索引、重开时加载、
    /// 删索引三处必须是同一批路径。全文索引有两份: 倒排（`.fts.d`）和词典
    /// （`.dict.d`）; [`super::indexes::text`] 把不带后缀的 `text_{name}` 交给
    /// `TextFTSIndex`, 由它用 `with_extension` 换后缀, 这里按同样的规矩算。
    pub(crate) fn paths_on_disk(&self, indexes_dir: &Path) -> Vec<std::path::PathBuf> {
        let name = &self.name;
        match self.index_type {
            // `.idx.tmp` 是重写索引文件时的临时文件（写到一半被 kill 会留下来）
            IndexType::Column => vec![
                indexes_dir.join(format!("column_{name}.idx")),
                indexes_dir.join(format!("column_{name}.idx.tmp")),
            ],
            IndexType::Vector => vec![indexes_dir.join(format!("vector_{name}"))],
            // 🔴 0.18.8: 还有一份 —— 分词器（`{name}.tokenizer`, 见
            // [`crate::index::text_fts::TextFTSIndex::tokenizer_file`]）。
            IndexType::Text => {
                let base = indexes_dir.join(format!("text_{name}"));
                vec![
                    base.with_extension("fts.d"),
                    base.with_extension("dict.d"),
                    crate::index::text_fts::TextFTSIndex::tokenizer_file(&base),
                ]
            }
            IndexType::Octree => vec![indexes_dir.join(format!("ioctree_{name}"))],
        }
    }
}

/// Index metadata registry
pub struct IndexRegistry {
    /// Map: index_name -> IndexMetadata
    indexes: Arc<DashMap<String, IndexMetadata>>,

    /// 🔑 PERF: lookup cache for find_by_column. Key: (table, column, type_tag).
    /// Built lazily on first miss, invalidated on register/remove. Without this
    /// cache, find_by_column does an O(N) linear scan of all indexes on EVERY
    /// INSERT/UPDATE/DELETE row — a major write-path bottleneck.
    lookup_cache:
        parking_lot::RwLock<Option<std::collections::HashMap<(String, String, u8), String>>>,

    /// Persistence path (legacy standalone mode)
    metadata_path: std::path::PathBuf,

    /// 🔑 P3 unified metadata: when set, load/save go through the shared
    /// `meta.bin` container instead of the standalone `index_metadata.bin`.
    meta: Option<std::sync::Arc<crate::database::meta_store::MetaStore>>,
}

impl IndexRegistry {
    /// Create a new index registry (legacy standalone-file mode; prefer
    /// [`Self::new_with_meta`] inside the database).
    pub fn new(db_path: &Path) -> Self {
        Self::build(db_path, None)
    }

    /// Create an index registry backed by the unified `meta.bin` container.
    /// The section payload format is IDENTICAL to the legacy
    /// `index_metadata.bin` bytes, so migration is byte-transparent.
    pub fn new_with_meta(
        db_path: &Path,
        meta: std::sync::Arc<crate::database::meta_store::MetaStore>,
    ) -> Self {
        Self::build(db_path, Some(meta))
    }

    fn build(
        db_path: &Path,
        meta: Option<std::sync::Arc<crate::database::meta_store::MetaStore>>,
    ) -> Self {
        let metadata_path = db_path.join("index_metadata.bin");

        Self {
            indexes: Arc::new(DashMap::new()),
            lookup_cache: parking_lot::RwLock::new(None),
            metadata_path,
            meta,
        }
    }

    /// Load metadata from disk
    pub fn load(&self) -> Result<()> {
        let data = match &self.meta {
            Some(m) => match m.load_section(crate::database::meta_store::MetaSection::IndexMeta) {
                Some(d) => d,
                None => return Ok(()),
            },
            None => {
                if !self.metadata_path.exists() {
                    return Ok(());
                }
                std::fs::read(&self.metadata_path).map_err(StorageError::Io)?
            }
        };

        let metadata_list: Vec<IndexMetadata> =
            bincode::deserialize(&data).map_err(|e| StorageError::Serialization(e.to_string()))?;

        for metadata in metadata_list {
            self.indexes.insert(metadata.name.clone(), metadata);
        }
        *self.lookup_cache.write() = None; // invalidate after load

        Ok(())
    }

    /// Save metadata to disk (atomic via temp-file rename)
    pub fn save(&self) -> Result<()> {
        let metadata_list: Vec<IndexMetadata> = self
            .indexes
            .iter()
            .map(|entry| entry.value().clone())
            .collect();

        let data = bincode::serialize(&metadata_list)
            .map_err(|e| StorageError::Serialization(e.to_string()))?;

        match &self.meta {
            Some(m) => m.update_section(crate::database::meta_store::MetaSection::IndexMeta, data),
            None => {
                // Write to temp file first, then rename for atomicity
                let tmp_path = self.metadata_path.with_extension("bin.tmp");
                {
                    let mut f = std::fs::File::create(&tmp_path).map_err(StorageError::Io)?;
                    std::io::Write::write_all(&mut f, &data).map_err(StorageError::Io)?;
                    f.sync_all().map_err(StorageError::Io)?;
                }
                std::fs::rename(&tmp_path, &self.metadata_path).map_err(StorageError::Io)?;
                Ok(())
            }
        }
    }

    /// Register a new index.
    ///
    /// Atomically checks for duplicates via DashMap::entry, inserts into memory,
    /// then persists. If save() fails, rolls back the in-memory insertion.
    pub fn register(&self, metadata: IndexMetadata) -> Result<()> {
        use dashmap::mapref::entry::Entry;
        let name = metadata.name.clone();

        match self.indexes.entry(name.clone()) {
            Entry::Occupied(_) => Err(StorageError::Index(format!(
                "Index '{}' already exists",
                name
            ))),
            Entry::Vacant(entry) => {
                entry.insert(metadata);
                *self.lookup_cache.write() = None; // invalidate
                if let Err(e) = self.save() {
                    self.indexes.remove(&name);
                    Err(e)
                } else {
                    Ok(())
                }
            }
        }
    }

    /// Remove an index.
    ///
    /// Removes from memory, then persists. If save() fails, rolls back.
    pub fn remove(&self, index_name: &str) -> Result<()> {
        let removed = self.indexes.remove(index_name).map(|(_, v)| v);
        *self.lookup_cache.write() = None; // invalidate
        if let Err(e) = self.save() {
            // Roll back on failure
            if let Some(metadata) = removed {
                self.indexes.insert(index_name.to_string(), metadata);
            }
            Err(e)
        } else {
            Ok(())
        }
    }

    /// `paths` 是否同时是另一个登记着的索引的路径 —— 只在全文索引的名字里带点时
    /// 发生: `"a.b"` 和 `a` 经 [`IndexMetadata::paths_on_disk`] 落在同一个目录上。
    /// 删索引的文件之前问一句: 另一个索引还在, 文件就不能删。`excluding` 是正要
    /// 删掉、或者已经不在登记表里的那些名字。
    pub(crate) fn paths_shared_with_other_indexes(
        &self,
        indexes_dir: &Path,
        paths: &[std::path::PathBuf],
        excluding: &[String],
    ) -> bool {
        self.indexes.iter().any(|entry| {
            !excluding.contains(entry.key()) && entry.value().paths_on_disk(indexes_dir) == paths
        })
    }

    /// Remove all indexes for a given table (used by DROP TABLE)
    pub fn remove_by_table(&self, table_name: &str) {
        *self.lookup_cache.write() = None; // invalidate
        let keys_to_remove: Vec<String> = self
            .indexes
            .iter()
            .filter(|entry| entry.value().table_name == table_name)
            .map(|entry| entry.key().clone())
            .collect();
        for key in keys_to_remove {
            self.indexes.remove(&key);
        }
        let _ = self.save();
    }

    /// Get index metadata
    pub fn get(&self, index_name: &str) -> Option<IndexMetadata> {
        self.indexes
            .get(index_name)
            .map(|entry| entry.value().clone())
    }

    /// List all indexes for a table
    /// All registered indexes of a given type (used by recovery to re-create
    /// ones whose on-disk file failed to load).
    pub fn list_by_type(&self, t: IndexType) -> Vec<String> {
        self.indexes
            .iter()
            .filter(|e| e.value().index_type == t)
            .map(|e| e.key().clone())
            .collect()
    }

    pub fn list_table_indexes(&self, table_name: &str) -> Vec<IndexMetadata> {
        self.indexes
            .iter()
            .filter(|entry| entry.value().table_name == table_name)
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Find index by table and column. Uses a lookup cache to avoid O(N)
    /// linear scan on every INSERT/UPDATE/DELETE. The cache is built lazily
    /// on first call and invalidated on register/remove/load.
    pub fn find_by_column(
        &self,
        table_name: &str,
        column_name: &str,
        index_type: IndexType,
    ) -> Option<String> {
        let type_tag: u8 = match index_type {
            IndexType::Column => 0,
            IndexType::Vector => 1,
            IndexType::Text => 2,
            IndexType::Octree => 3,
        };
        // Fast path: check the lookup cache (read lock).
        {
            let cache = self.lookup_cache.read();
            if let Some(ref map) = *cache {
                if let Some(name) =
                    map.get(&(table_name.to_string(), column_name.to_string(), type_tag))
                {
                    return Some(name.clone());
                }
                return None; // cache is authoritative: miss = no index
            }
        }
        // Cache miss (not built yet): build it, then check.
        {
            let mut guard = self.lookup_cache.write();
            if guard.is_none() {
                let mut map = std::collections::HashMap::new();
                for entry in self.indexes.iter() {
                    let m = entry.value();
                    let tag: u8 = match m.index_type {
                        IndexType::Column => 0,
                        IndexType::Vector => 1,
                        IndexType::Text => 2,
                        IndexType::Octree => 3,
                    };
                    map.insert(
                        (m.table_name.clone(), m.column_name.clone(), tag),
                        entry.key().clone(),
                    );
                }
                *guard = Some(map);
            }
            if let Some(ref map) = *guard {
                return map
                    .get(&(table_name.to_string(), column_name.to_string(), type_tag))
                    .cloned();
            }
        }
        None
    }

    /// Get table_name and column_name from index name
    pub fn resolve_index_name(&self, index_name: &str) -> Option<(String, String)> {
        self.indexes.get(index_name).map(|entry| {
            (
                entry.value().table_name.clone(),
                entry.value().column_name.clone(),
            )
        })
    }

    /// Mark an index as stale (out-of-sync with data).
    /// Called when an index update fails during insert/update/delete.
    /// Stale indexes will be skipped during queries until rebuilt.
    pub fn mark_stale(&self, index_name: &str) {
        if let Some(mut entry) = self.indexes.get_mut(index_name) {
            entry.stale = true;
        }
        // Best-effort persist (ignore error — will be retried on next save)
        let _ = self.save();
    }

    /// An index is no longer stale: it was rebuilt from the table. Persisted
    /// like `mark_stale`, so a reopen does not rebuild it a second time.
    pub fn clear_stale(&self, index_name: &str) -> bool {
        // The entry guard is released before save() walks every shard.
        let cleared = match self.indexes.get_mut(index_name) {
            Some(mut entry) => {
                entry.stale = false;
                true
            }
            None => false,
        };
        if cleared {
            let _ = self.save();
        }
        cleared
    }

    /// Whether the index is marked stale.
    pub fn is_stale(&self, index_name: &str) -> bool {
        self.indexes
            .get(index_name)
            .is_some_and(|e| e.value().stale)
    }
}

/// 索引名按写法对现有的表和列认一遍, 返回 (表, 列)。两种写法: `"{表}.{列}"`（Rust 的
/// [`crate::MoteDB::create_column_index`]）和 `"{表}_{列}"`（其余几种索引）。带下划线的
/// 那一种表名最长者算数 —— 表名里可以有下划线: 有表 `a_b` 时 `a_b_c` 是它的列 `c`,
/// 没有这样一张表时才是表 `a` 的列 `b_c`。`want` 限定列的类型。
pub(crate) fn resolve_index_name_convention(
    index_name: &str,
    table_registry: &crate::catalog::TableRegistry,
    want: Option<fn(&crate::types::ColumnType) -> bool>,
) -> Option<(String, String)> {
    if let Some((table, column)) = index_name.split_once('.') {
        if let Ok(schema) = table_registry.get_table(table) {
            if schema
                .columns
                .iter()
                .any(|c| c.name == column && want.is_none_or(|w| w(&c.col_type)))
            {
                return Some((table.to_string(), column.to_string()));
            }
        }
    }
    let tables = table_registry.list_tables().ok()?;
    let mut best: Option<(usize, String, String)> = None;
    for table in tables {
        let Some(column) = index_name.strip_prefix(&format!("{table}_")) else {
            continue;
        };
        let Ok(schema) = table_registry.get_table(&table) else {
            continue;
        };
        if schema
            .columns
            .iter()
            .any(|c| c.name == column && want.is_none_or(|w| w(&c.col_type)))
        {
            let score = table.len();
            if best.as_ref().is_none_or(|(s, _, _)| score > *s) {
                best = Some((score, table.clone(), column.to_string()));
            }
        }
    }
    best.map(|(_, table, column)| (table, column))
}

/// `indexes/` 里有文件、登记表里却没有条目的索引: 名字认得出表和列的, 补上登记项。
///
/// 0.18.6 及更早的 Rust API（`create_column_index` / `create_vector_index` /
/// `create_text_index`）建索引不登记 —— 这样的索引 `SHOW INDEXES` 看不到, `DROP INDEX`
/// 报 "not found", `DROP TABLE` 不清理, 重开时 WAL 重放触发的重建也只认登记项, 索引
/// 停在落盘时的样子。打开数据库时调一次; 之后登记项随元数据落盘, 不再需要。
///
/// 名字对不上任何表和列的不动: 手工 `insert_text` 维护的全文索引, 或者旧版本
/// `DROP TABLE` 留下的文件。只读模式下不调（登记要写元数据）。返回补上的条目。
pub(crate) fn adopt_unregistered_indexes(
    indexes_dir: &Path,
    index_registry: &IndexRegistry,
    table_registry: &crate::catalog::TableRegistry,
) -> Vec<(String, IndexType)> {
    use crate::types::ColumnType;
    let mut found: Vec<(String, IndexType)> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(indexes_dir) {
        for entry in entries.flatten() {
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if let Some(n) = name
                .strip_prefix("column_")
                .and_then(|n| n.strip_suffix(".idx"))
            {
                found.push((n.to_string(), IndexType::Column));
            } else if let Some(n) = name.strip_prefix("vector_") {
                found.push((n.to_string(), IndexType::Vector));
            } else if let Some(n) = name
                .strip_prefix("text_")
                .and_then(|n| n.strip_suffix(".fts.d"))
            {
                found.push((n.to_string(), IndexType::Text));
            } else if let Some(n) = name.strip_prefix("ioctree_") {
                found.push((n.to_string(), IndexType::Octree));
            }
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));

    let mut adopted = Vec::new();
    for (name, index_type) in found {
        if index_registry.get(&name).is_some() {
            continue;
        }
        let want: Option<fn(&ColumnType) -> bool> = match index_type {
            IndexType::Column => None,
            IndexType::Vector => Some(|c| matches!(c, ColumnType::Tensor(_))),
            IndexType::Text => Some(|c| matches!(c, ColumnType::Text)),
            IndexType::Octree => Some(|c| matches!(c, ColumnType::Spatial)),
        };
        let Some((table_name, column_name)) =
            resolve_index_name_convention(&name, table_registry, want)
        else {
            continue;
        };
        let metadata =
            IndexMetadata::new(name.clone(), table_name, column_name, index_type.clone());
        if index_registry.register(metadata).is_ok() {
            adopted.push((name, index_type));
        }
    }
    adopted
}

impl crate::database::core::MoteDB {
    /// 🔴 0.18.7: Take back an index whose build was refused before it read the table —
    /// a segment file of the table cannot be opened. Out of memory, out of the registry,
    /// off disk: nothing empty is left for a later build under the same name to trip
    /// over ("already exists"), or for the next `open()` to adopt as if it were complete.
    pub(crate) fn discard_index(&self, meta: &IndexMetadata) {
        match meta.index_type {
            IndexType::Vector => {
                self.vector_indexes.remove(&meta.name);
            }
            IndexType::Text => {
                self.text_indexes.remove(&meta.name);
            }
            IndexType::Column => {
                self.column_indexes.remove(&meta.name);
                let alias = format!("{}.{}", meta.table_name, meta.column_name);
                if alias != meta.name {
                    self.column_indexes.remove(&alias);
                }
            }
            IndexType::Octree => {
                self.ioctree_indexes.remove(&meta.name);
            }
        }
        if self.index_registry.get(&meta.name).is_some() {
            let _ = self.index_registry.remove(&meta.name);
        }
        let indexes_dir = self.path.join("indexes");
        let paths = meta.paths_on_disk(&indexes_dir);
        if !self.index_registry.paths_shared_with_other_indexes(
            &indexes_dir,
            &paths,
            std::slice::from_ref(&meta.name),
        ) {
            for path in &paths {
                crate::database::table::remove_index_files(path);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_index_metadata_registry() {
        let dir = tempdir().unwrap();
        let registry = IndexRegistry::new(dir.path());

        // Register index
        let metadata = IndexMetadata::new(
            "idx_users_age".to_string(),
            "users".to_string(),
            "age".to_string(),
            IndexType::Column,
        );

        registry.register(metadata.clone()).unwrap();

        // Get index
        let retrieved = registry.get("idx_users_age").unwrap();
        assert_eq!(retrieved.name, "idx_users_age");
        assert_eq!(retrieved.table_name, "users");
        assert_eq!(retrieved.column_name, "age");

        // List table indexes
        let indexes = registry.list_table_indexes("users");
        assert_eq!(indexes.len(), 1);

        // Find by column
        let found = registry.find_by_column("users", "age", IndexType::Column);
        assert_eq!(found, Some("idx_users_age".to_string()));

        // Remove index
        registry.remove("idx_users_age").unwrap();
        assert!(registry.get("idx_users_age").is_none());
    }

    fn table(
        registry: &crate::catalog::TableRegistry,
        name: &str,
        column: &str,
        kind: crate::types::ColumnType,
    ) {
        registry
            .create_table(crate::types::TableSchema::new(
                name.to_string(),
                vec![crate::types::ColumnDef::new(column.to_string(), kind, 0)],
            ))
            .unwrap();
    }

    #[test]
    fn index_names_are_resolved_against_existing_tables_longest_table_name_first() {
        use crate::types::ColumnType;
        let dir = tempdir().unwrap();
        let tables = crate::catalog::TableRegistry::new(dir.path()).unwrap();
        table(&tables, "a", "b_c", ColumnType::Integer);
        table(&tables, "a_b", "c", ColumnType::Integer);
        // `a_b_c` is column `c` of table `a_b`, not column `b_c` of table `a`
        assert_eq!(
            resolve_index_name_convention("a_b_c", &tables, None),
            Some(("a_b".to_string(), "c".to_string()))
        );
        assert_eq!(resolve_index_name_convention("t.c", &tables, None), None);

        // "{表}.{列}" is the spelling of create_column_index
        table(&tables, "t", "c", ColumnType::Text);
        assert_eq!(
            resolve_index_name_convention("t.c", &tables, None),
            Some(("t".to_string(), "c".to_string()))
        );
        // … and only for a column of the wanted type
        let integers: Option<fn(&ColumnType) -> bool> = Some(|k| matches!(k, ColumnType::Integer));
        assert_eq!(
            resolve_index_name_convention("t.c", &tables, integers),
            None
        );

        assert_eq!(
            resolve_index_name_convention("no_such_table_c", &tables, None),
            None
        );
    }

    #[test]
    fn index_files_without_a_registry_entry_are_adopted_when_table_and_column_exist() {
        use crate::types::ColumnType;
        let dir = tempdir().unwrap();
        let db = dir.path();
        let tables = crate::catalog::TableRegistry::new(db).unwrap();
        table(&tables, "docs", "embedding", ColumnType::Tensor(4));
        table(&tables, "articles", "content", ColumnType::Text);
        table(&tables, "t", "c", ColumnType::Integer);
        table(&tables, "p", "pt", ColumnType::Spatial);
        let indexes = db.join("indexes");
        for name in [
            "vector_docs_embedding",
            "text_articles_content.fts.d",
            "text_articles_content.dict.d",
            "ioctree_p_pt",
            // of a table that no longer exists
            "vector_gone_embedding",
            // … and a vector index over a TEXT column
            "vector_articles_content",
        ] {
            std::fs::create_dir_all(indexes.join(name)).unwrap();
        }
        std::fs::write(indexes.join("column_t.c.idx"), b"x").unwrap();
        // 🔴 0.18.8: a text index's tokenizer, kept beside its directories —
        // not an index of its own.
        std::fs::write(indexes.join("articles_content.tokenizer"), b"auto").unwrap();

        let registry = IndexRegistry::new(db);
        let mut adopted = adopt_unregistered_indexes(&indexes, &registry, &tables);
        adopted.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            adopted,
            vec![
                ("articles_content".to_string(), IndexType::Text),
                ("docs_embedding".to_string(), IndexType::Vector),
                ("p_pt".to_string(), IndexType::Octree),
                ("t.c".to_string(), IndexType::Column),
            ]
        );
        assert_eq!(
            registry.resolve_index_name("t.c"),
            Some(("t".to_string(), "c".to_string()))
        );
        assert!(registry.get("gone_embedding").is_none());

        // Every one of them is registered now: a second pass finds nothing
        assert!(adopt_unregistered_indexes(&indexes, &registry, &tables).is_empty());
    }
}
