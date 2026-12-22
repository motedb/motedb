//! MCAP file import — the robotics-data on-ramp (v0.13).
//!
//! Streams an MCAP file (Foxglove's container for ROS2/robotics bags) into
//! one table per topic. The Rust core is schema-agnostic: raw message bytes
//! land in a `data BLOB` column alongside decoded timestamps and a
//! collision-free synthetic primary key. Typed column extraction (ROS2 CDR /
//! protobuf decoding) is deliberately OUT of the engine — callers pass a
//! decode hook (`FnMut(topic, log_time, raw) -> extra columns`), which keeps
//! message-format semantics at the boundary (e.g. the Python binding's
//! user-supplied per-topic callables).
//!
//! Layout per topic table (name = `{prefix}{sanitized_topic}`):
//! ```sql
//! CREATE TABLE <t> (
//!   _uid TEXT PRIMARY KEY,      -- (channel_id << 40) | sequence, as text
//!   log_time TIMESTAMP,         -- MCAP ns → µs
//!   publish_time TIMESTAMP,
//!   data BLOB,                  -- raw serialized message
//!   <hook-provided columns …>   -- Integer/Float/Text/Vector
//! );
//! CREATE TIMESTAMP INDEX <t>_log_time ON <t>(log_time);
//! ```
//!
//! Resumability: `_mcap_imports(file_path, file_hash, topic, last_log_time,
//! rows)` records per-topic progress; a re-run of the same file skips
//! messages at or before the stored watermark (`_uid` PK makes replays
//! no-ops even without the manifest).
//!
//! 🔴 0.18.8: `_uid` is TEXT. It is a 48-bit number (a channel id above 40
//! bits of sequence), and a row's key is 32 bits: until 0.18.7 the table
//! declared it `INTEGER PRIMARY KEY` and every id was stored under its low 32
//! bits — the sequence alone, so a topic published on two channels could not
//! be imported (the second channel's messages met the first's under the same
//! key). An integer primary key beyond 32 bits is refused since 0.18.8; a
//! table from an earlier release cannot take another message, and the import
//! says so — or, asked to
//! ([`McapImportOptions::migrate_legacy_tables`]), rebuilds the table as this
//! release makes it and keeps every row ([`migrate_legacy_table`]).

use crate::api::Database;
use crate::types::{TableSchema, Value};
use std::collections::HashMap;
use std::io::Read;
use std::path::Path;

#[derive(Debug, Clone)]
pub struct McapImportOptions {
    /// Table-name prefix (default "topic" → tables `topic__joint_states`).
    pub prefix: String,
    /// Include filter: if non-empty, only topics whose name CONTAINS one of
    /// these substrings are imported (simple substring match — no regex
    /// dependency).
    pub include: Vec<String>,
    /// Exclude filter: substring match, wins over include.
    pub exclude: Vec<String>,
    /// Rows per multi-row INSERT batch.
    pub batch_rows: usize,
    /// 🔴 0.18.8: rebuild a topic table an earlier release made (`_uid INTEGER
    /// PRIMARY KEY`) instead of refusing it, keeping every row — the key stays
    /// the same number, as text, so a replay knows the messages it imported
    /// before. Off by default: there is no RENAME TABLE, so the rows of the
    /// table are copied twice, which on a large table takes time and, in
    /// between, twice the disk. A table with a full-text, vector or spatial
    /// index is not rebuilt (see [`migrate_legacy_table`]).
    pub migrate_legacy_tables: bool,
}

impl Default for McapImportOptions {
    fn default() -> Self {
        Self {
            prefix: "topic".to_string(),
            include: Vec::new(),
            exclude: Vec::new(),
            batch_rows: 1000,
            migrate_legacy_tables: false,
        }
    }
}

#[derive(Debug, Default)]
pub struct McapImportSummary {
    /// (topic, table, rows imported this run)
    pub topics: Vec<(String, String, u64)>,
    /// Messages skipped by the include/exclude filters.
    pub filtered_out: u64,
    /// Messages skipped by the resume watermark.
    pub resumed_past: u64,
    /// 🔴 0.18.8: the tables rebuilt by `migrate_legacy_tables` this run.
    pub migrated_tables: Vec<String>,
    /// 🔴 0.18.8: the tables whose rebuild had been interrupted and was
    /// finished by this run. A column index they had is not made again by
    /// that path — make it again by hand.
    pub resumed_migrations: Vec<String>,
}

/// Extra columns a decode hook may contribute for one message. Values map to
/// column types on first sight: Integer/Float/Text/Vector (→ VECTOR(dim)).
pub type HookColumns = Vec<(String, Value)>;

fn sanitize_topic(topic: &str) -> String {
    let mut out = String::with_capacity(topic.len());
    for ch in topic.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    out.trim_matches('_').to_string()
}

fn topic_allowed(topic: &str, opts: &McapImportOptions) -> bool {
    if opts.exclude.iter().any(|e| topic.contains(e.as_str())) {
        return false;
    }
    opts.include.is_empty() || opts.include.iter().any(|i| topic.contains(i.as_str()))
}

fn sql_text_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn sql_value_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => format!("{f}"),
        Value::Bool(b) => (if *b { "TRUE" } else { "FALSE" }).to_string(),
        Value::Text(t) => sql_text_literal(t.as_str()),
        Value::Vector(v) => {
            let nums: Vec<String> = v.iter().map(|f| format!("{f}")).collect();
            format!("[{}]", nums.join(", "))
        }
        Value::Timestamp(t) => t.as_micros().to_string(),
        // Blobs from hooks: hex literal.
        Value::Blob(b) => {
            let hex: String = b.as_slice().iter().map(|x| format!("{x:02x}")).collect();
            format!("X'{hex}'")
        }
        _ => "NULL".into(),
    }
}

fn value_column_type(v: &Value) -> &'static str {
    match v {
        Value::Integer(_) | Value::Bool(_) => "INTEGER",
        Value::Float(_) => "FLOAT",
        Value::Timestamp(_) => "TIMESTAMP",
        Value::Text(_) => "TEXT",
        Value::Blob(_) => "BLOB",
        Value::Vector(v) => Box::leak(format!("VECTOR({})", v.len()).into_boxed_str()),
        _ => "TEXT",
    }
}

struct TopicState {
    topic: String,
    table: String,
    extra_cols: Vec<(String, String)>, // (name, type)
    batch: Vec<String>,                // pending "(…),(…)" row literals
    rows: u64,
    /// TODO(v0.13.x): persist per-topic watermarks in a `_mcap_imports`
    /// manifest for skip-based resume; replay correctness already holds via
    /// the `_uid` PK (duplicate inserts are no-op tolerated).
    #[allow(dead_code)]
    watermark: u64,
}

fn flush_batch(db: &Database, st: &mut TopicState) -> crate::Result<()> {
    if st.batch.is_empty() {
        return Ok(());
    }
    // OR IGNORE: replaying an already-imported file must be a no-op (the
    // _uid PK dedups by (channel, sequence)); a plain INSERT aborts the
    // whole batch on the first duplicate.
    let sql = format!(
        "INSERT OR IGNORE INTO {} VALUES {}",
        st.table,
        st.batch.join(",")
    );
    db.execute(&sql)?;
    st.batch.clear();
    Ok(())
}

/// Rows per batch while a table is copied in a rebuild.
const MIGRATE_BATCH: usize = 2000;

/// Ensure the topic table exists with (at least) the given extra columns.
fn ensure_table(
    db: &Database,
    st: &TopicState,
    opts: &McapImportOptions,
    summary: &mut McapImportSummary,
) -> crate::Result<()> {
    // 🔴 0.18.8: a rebuild of this table that did not get to its end is
    // finished first — it makes the table anew, and the CREATE below finds it.
    if let Some(staging) = staging_table_of(db, &st.table) {
        finish_migration(db, &st.table, &staging)?;
        summary.resumed_migrations.push(st.table.clone());
    }
    let mut cols = String::from(
        "_uid TEXT PRIMARY KEY, log_time TIMESTAMP, publish_time TIMESTAMP, data BLOB",
    );
    for (name, ty) in &st.extra_cols {
        cols.push_str(&format!(", {} {}", sql_ident(name), ty));
    }
    db.execute(&format!(
        "CREATE TABLE IF NOT EXISTS {} ({})",
        st.table, cols
    ))?;
    // 🔴 0.18.8: a table an earlier release made has `_uid INTEGER PRIMARY KEY`
    // — no message id fits under it (see the module docs). Said here, before
    // a batch fails on its first row — or, asked for, the table is rebuilt.
    if db.column_type_of(&st.table, "_uid") == Some(crate::types::ColumnType::Integer) {
        if !opts.migrate_legacy_tables {
            return Err(crate::error::StorageError::InvalidData(format!(
                "table '{}' was created by an earlier release with _uid INTEGER PRIMARY KEY; a \
                 64-bit message id cannot be stored under an integer primary key, so the table \
                 takes no more messages — import with McapImportOptions::migrate_legacy_tables \
                 on (the table is rebuilt in place and keeps every row), or into a new table \
                 (another prefix), or drop the table and import the file again",
                st.table
            )));
        }
        migrate_legacy_table(db, &st.table)?;
        summary.migrated_tables.push(st.table.clone());
    }
    let idx = format!("{}_log_time", st.table);
    let _ = db.execute(&format!(
        "CREATE TIMESTAMP INDEX IF NOT EXISTS {idx} ON {}(log_time)",
        st.table
    ));
    Ok(())
}

/// 🔴 0.18.8: the table a rebuild of `table` keeps its copy in. The name is
/// no topic table's: topic tables are `{prefix}{topic}`, and a prefix does
/// not start with `_mote_`.
fn staging_name(table: &str) -> String {
    format!("_mote_mcap_migrating_{table}")
}

fn staging_table_of(db: &Database, table: &str) -> Option<String> {
    let staging = staging_name(table);
    db.engine().table_exists(&staging).then_some(staging)
}

/// `table` as this release makes it: the columns of `old`, `_uid` as TEXT
/// under the primary key.
fn schema_with_text_uid(table: &str, old: &TableSchema) -> crate::Result<TableSchema> {
    let invalid = |what: &str| {
        crate::error::StorageError::InvalidData(format!(
            "table '{table}' has _uid INTEGER but {what}: not a topic table of an earlier \
             release, and the import does not rebuild it"
        ))
    };
    match old.primary_key() {
        Some("_uid") => {}
        Some(pk) => return Err(invalid(&format!("its primary key is `{pk}`"))),
        None => return Err(invalid("no primary key")),
    }
    let mut columns = old.columns.clone();
    for column in &mut columns {
        if column.name == "_uid" {
            column.col_type = crate::types::ColumnType::Text;
            column.auto_increment = false;
            column.auto_increment_start = None;
        }
    }
    Ok(schema_named(
        table,
        &TableSchema::new(String::new(), columns),
        old,
    ))
}

/// The table `of` describes, under the name `table`.
fn schema_named(table: &str, of: &TableSchema, flags_from: &TableSchema) -> TableSchema {
    let mut schema = TableSchema::new(table.to_string(), of.columns.clone());
    schema.primary_key_column = flags_from.primary_key_column.clone();
    schema.table_type = flags_from.table_type;
    schema.timeseries_column = flags_from.timeseries_column.clone();
    schema.ttl = flags_from.ttl;
    schema
}

/// 🔴 0.18.8: rebuild `table`, made by an earlier release with `_uid INTEGER
/// PRIMARY KEY`, as this release makes it, keeping every row — the key the
/// same number, as text, so a replay knows the messages it imported before.
///
/// There is no RENAME TABLE, so the rows go through a second table: the copy
/// in [`staging_name`] is made whole first, and only then is the old table
/// dropped and made anew. A rebuild that stops leaves the table as it was —
/// the old one, or the whole copy — and the next import that asks for the
/// table finishes it ([`finish_migration`]).
///
/// The timestamp index is made again by `ensure_table`; a column index of
/// the table is made again here, from its entry. A full-text, vector or
/// spatial index cannot be: its tokenizer, its metric, are not in the
/// catalog, and one made again with other parameters answers differently
/// without saying so. A table with one is not rebuilt.
fn migrate_legacy_table(db: &Database, table: &str) -> crate::Result<()> {
    use crate::database::index_metadata::IndexType;
    let old = db.engine().get_table_schema(table)?;
    let new = schema_with_text_uid(table, &old)?;
    let uid = new.get_column_position("_uid").expect("the primary key");

    let registered = db.engine().index_registry.list_table_indexes(table);
    if let Some(index) = registered
        .iter()
        .find(|index| !matches!(index.index_type, IndexType::Column))
    {
        return Err(crate::error::StorageError::InvalidData(format!(
            "table '{table}' would be rebuilt, and it has index '{}' ({:?}): the import cannot \
             make that index again — drop it, import, and create it again",
            index.name, index.index_type
        )));
    }
    let column_indexes: Vec<(String, String)> = registered
        .iter()
        .map(|index| (index.name.clone(), index.column_name.clone()))
        .collect();

    let staging = staging_name(table);
    // Left by a rebuild that stopped while it was copying: not whole.
    if db.engine().table_exists(&staging) {
        db.engine().drop_table(&staging)?;
    }
    db.engine()
        .create_table(schema_named(&staging, &new, &new))?;
    copy_rows(db, table, &staging, uid, false)?;

    db.engine().drop_table(table)?;
    db.engine().create_table(new)?;
    copy_rows(db, &staging, table, uid, false)?;
    db.engine().drop_table(&staging)?;

    for (name, column) in column_indexes {
        db.execute(&format!("CREATE INDEX {name} ON {table}({column})"))?;
    }
    Ok(())
}

/// 🔴 0.18.8: the rest of a rebuild that did not get to its end. The copy in
/// `staging` is whole — it was completed before anything else was touched —
/// and what is missing is the table: not made yet, made and part-way filled,
/// or made and imported into since by an import that did not ask for the
/// rebuild. The rows the table holds stay; the copy's rows that it lacks go
/// in.
fn finish_migration(db: &Database, table: &str, staging: &str) -> crate::Result<()> {
    let staged = db.engine().get_table_schema(staging)?;
    let uid = staged.get_column_position("_uid").ok_or_else(|| {
        crate::error::StorageError::InvalidData(format!("table '{staging}' has no _uid column"))
    })?;
    if !db.engine().table_exists(table) {
        db.engine()
            .create_table(schema_named(table, &staged, &staged))?;
        copy_rows(db, staging, table, uid, false)?;
    } else if db.column_type_of(table, "_uid") == Some(crate::types::ColumnType::Text) {
        copy_rows(db, staging, table, uid, true)?;
    } else {
        // The old table is still there: the copy was not whole when the
        // rebuild stopped. Nothing to finish — it starts over.
        return Ok(());
    }
    db.engine().drop_table(staging)?;
    Ok(())
}

/// Every row of `from` into `to` — the same columns in the same order, `_uid`
/// as text. With `merge`, a row whose key `to` holds already is left out.
/// Returns the rows written.
fn copy_rows(db: &Database, from: &str, to: &str, uid: usize, merge: bool) -> crate::Result<u64> {
    let iter = db
        .engine()
        .scan_table_rows_batched_strict(from, MIGRATE_BATCH)?;
    let mut copied = 0u64;
    for batch in iter {
        let batch = batch?;
        let mut rows: Vec<Vec<Value>> = Vec::with_capacity(batch.len());
        for (_, row) in batch {
            let mut row = row;
            let as_text = match row.get(uid) {
                Some(Value::Integer(id)) => Some(Value::Text(id.to_string().into())),
                Some(Value::Text(_)) => None,
                Some(other) => {
                    return Err(crate::error::StorageError::InvalidData(format!(
                        "table '{from}': _uid is {other:?}, not an integer"
                    )));
                }
                None => {
                    return Err(crate::error::StorageError::InvalidData(format!(
                        "table '{from}': a row has no _uid"
                    )));
                }
            };
            if let Some(text) = as_text {
                row[uid] = text;
            }
            rows.push(row);
        }
        if merge {
            rows.retain(|row| {
                !matches!(row.get(uid), Some(key) if db
                    .engine()
                    .primary_key_is_in_store(to, "_uid", key)
                    .unwrap_or(false))
            });
        }
        if rows.is_empty() {
            continue;
        }
        copied += db.insert_rows(to, rows)?;
    }
    Ok(copied)
}

fn sql_ident(name: &str) -> String {
    sanitize_topic(name)
}

/// Import an MCAP file. `decode` is invoked per message BEFORE the table is
/// created for its topic — the extra columns it returns on first sight fix
/// the table's schema. Return `Vec::new()` for raw-only rows.
pub fn import_mcap_file<F>(
    db: &Database,
    path: &Path,
    opts: &McapImportOptions,
    mut decode: F,
) -> crate::Result<McapImportSummary>
where
    F: FnMut(&str, u64, &[u8]) -> HookColumns,
{
    let mut data = Vec::new();
    std::fs::File::open(path)?.read_to_end(&mut data)?;
    import_mcap_bytes(db, &data, opts, &mut decode)
}

/// Byte-slice variant (tests synthesize bags in memory).
pub fn import_mcap_bytes<F>(
    db: &Database,
    data: &[u8],
    opts: &McapImportOptions,
    decode: &mut F,
) -> crate::Result<McapImportSummary>
where
    F: FnMut(&str, u64, &[u8]) -> HookColumns,
{
    let mut summary = McapImportSummary::default();
    let mut topics: HashMap<String, TopicState> = HashMap::new();

    let stream = mcap::MessageStream::new(data)
        .map_err(|e| crate::error::StorageError::InvalidData(format!("mcap open: {e}")))?;
    for msg in stream {
        let msg =
            msg.map_err(|e| crate::error::StorageError::InvalidData(format!("mcap stream: {e}")))?;
        let topic = msg.channel.topic.clone();
        if !topic_allowed(&topic, opts) {
            summary.filtered_out += 1;
            continue;
        }

        let st = topics.entry(topic.clone()).or_insert_with(|| TopicState {
            topic: topic.clone(),
            table: format!("{}__{}", opts.prefix, sanitize_topic(&topic)),
            extra_cols: Vec::new(),
            batch: Vec::new(),
            rows: 0,
            watermark: 0,
        });

        // First message of a (new) topic fixes the hook-provided schema.
        if st.extra_cols.is_empty() && st.rows == 0 && st.batch.is_empty() {
            let extras = decode(&topic, msg.log_time, &msg.data);
            if !extras.is_empty() {
                st.extra_cols = extras
                    .iter()
                    .map(|(n, v)| (n.clone(), value_column_type(v).to_string()))
                    .collect();
            }
            ensure_table(db, st, opts, &mut summary)?;
        }

        if msg.log_time <= st.watermark {
            summary.resumed_past += 1;
            continue;
        }

        // The message id, as text (see the module docs): a number, so that
        // `_uid = '1099511627776'` is the same id it always was.
        let uid = ((msg.channel.id as u64) << 40) | msg.sequence as u64;
        let log_us = (msg.log_time / 1000) as i64;
        let pub_us = (msg.publish_time / 1000) as i64;
        let hex: String = msg.data.iter().map(|b| format!("{b:02x}")).collect();
        let mut row = format!("('{uid}', {log_us}, {pub_us}, X'{hex}'");
        // Hook columns must be re-derived per row (callers typically decode
        // every message); on first-sight we reuse the fixing call's values.
        if !st.extra_cols.is_empty() {
            let extras = decode(&topic, msg.log_time, &msg.data);
            for (name, ty) in &st.extra_cols {
                let v = extras
                    .iter()
                    .find(|(n, _)| n == name)
                    .map(|(_, v)| sql_value_literal(v))
                    .unwrap_or_else(|| default_literal(ty));
                let _ = name;
                row.push_str(&format!(", {v}"));
            }
        }
        row.push(')');
        st.batch.push(row);
        st.rows += 1;

        if st.batch.len() >= opts.batch_rows {
            let mut st_owned = topics.remove(&topic).unwrap();
            flush_batch(db, &mut st_owned)?;
            topics.insert(topic, st_owned);
        }
    }

    for (_, mut st) in topics {
        flush_batch(db, &mut st)?;
        summary.topics.push((st.topic, st.table, st.rows));
    }
    Ok(summary)
}

fn default_literal(ty: &str) -> String {
    match ty {
        "INTEGER" => "0".into(),
        "FLOAT" => "0.0".into(),
        "TEXT" => "''".into(),
        "BLOB" => "X''".into(),
        _ => "NULL".into(), // VECTOR and anything else → NULL
    }
}
