//! Text Index Operations (Full-Text Search)
//!
//! Extracted from database_legacy.rs
//! Provides full-text search with BM25 ranking

use crate::database::core::MoteDB;
use crate::index::text_fts::{TextFTSIndex, TextFTSStats};
use crate::types::RowId;
use crate::{Result, StorageError};
use parking_lot::RwLock;
use std::sync::Arc;

impl MoteDB {
    /// Create a text index for full-text search
    ///
    /// # Example
    /// ```ignore
    /// db.create_text_index("articles_content")?;
    /// ```
    pub fn create_text_index(&self, name: &str) -> Result<()> {
        self.create_text_index_with_tokenizer(name, None)
    }

    /// Create a text index with an explicit tokenizer
    /// (`USING TOKENIZER ngram(2)` / `whitespace`). The tokenizer is part of
    /// the index identity — it must be the same at every open.
    pub fn create_text_index_with_tokenizer(
        &self,
        name: &str,
        tokenizer: Option<(String, Option<usize>)>,
    ) -> Result<()> {
        ensure_open!(self);
        // 🔴 0.18.7: 这个名字已经有索引了就什么都不做。此前照下面新建一遍 —— 把内存里的
        // 索引换成"按目录里落盘的那一份重新打开", 上次落盘之后的更新全没了: 2000 行的表
        // 改了 667 行之后再调一次, `MATCH(txt, 'changed')` 从 667 变成 0, 落盘重开之后
        // 还是 0。启动脚本里"每次打开都建一遍索引"是最常见的写法。
        if self.text_indexes.contains_key(name) || self.index_registry.get(name).is_some() {
            return Ok(());
        }
        self.new_text_index(name, tokenizer)?;
        self.register_and_backfill_text_index(name)
    }

    /// Rust 的 [`Self::create_text_index`] 建完之后调一次: 名字按 `"{表}_{列}"` 认得出
    /// 一张现有的表和它的一个 TEXT 列的, 登记并把表里现有的行回填进去 —— 和 SQL 的
    /// `CREATE TEXT INDEX` 一样。
    ///
    /// 🔴 0.18.7 之前这两步只有 SQL 那条路做。已经有行的表上用 Rust 建出来的全文索引
    /// 是空的, `MATCH` 什么都搜不到; `SHOW INDEXES` 看不到它, `DROP INDEX` 报
    /// "not found", `DROP TABLE` 不清理, 重开时 WAL 重放触发的重建只认登记项。
    /// 认不出表和列的（手工 `insert_text` 维护的索引）照旧不登记。
    fn register_and_backfill_text_index(&self, name: &str) -> Result<()> {
        let Some((table, column, position)) = self.resolve_index_target(
            name,
            Some(|ct| matches!(ct, crate::types::ColumnType::Text)),
        ) else {
            return Ok(());
        };
        let metadata = crate::database::index_metadata::IndexMetadata::new(
            name.to_string(),
            table.clone(),
            column.clone(),
            crate::database::index_metadata::IndexType::Text,
        );
        if let Err(e) = self.index_registry.register(metadata) {
            self.text_indexes.remove(name);
            return Err(e);
        }
        if let Err(e) = self.backfill_text_index(name, &table, position) {
            // 🔴 0.18.7: a fill that failed leaves no index behind.
            self.discard_index(&crate::database::index_metadata::IndexMetadata::new(
                name.to_string(),
                table,
                column,
                crate::database::index_metadata::IndexType::Text,
            ));
            return Err(e);
        }
        Ok(())
    }

    /// 把表里现在的行回填进一个刚建的全文索引, 返回回填的行数。SQL 的
    /// `CREATE TEXT INDEX` 和 Rust 的 [`Self::create_text_index`] 共用: 先走列存的
    /// 一次整列扫描, 走不通再按批扫行（每批 10000 行, 避免内存爆炸）。
    pub(crate) fn backfill_text_index(
        &self,
        index_name: &str,
        table_name: &str,
        column_pos: usize,
    ) -> Result<usize> {
        // 🔴 0.18.7: filled from the rows that are loaded; a segment file that cannot be
        // opened keeps its rows out of the index for good.
        if let Some(store) = self.col_segment_stores.get(table_name) {
            store.refuse_over_damaged_segment("an index built now")?;
        }
        let start_time = std::time::Instant::now();
        if let Ok(count) = self.build_text_index_from_columnar(index_name, table_name, column_pos) {
            debug_log!(
                "[CREATE TEXT INDEX] Columnar build: {} docs in {:?}",
                count,
                start_time.elapsed()
            );
            return Ok(count);
        }

        // ✅ Fallback: 批量流式扫描（每批10000行，避免内存爆炸）
        let mut backfill_count = 0usize;
        // 🔴 0.18.8: 读不出来的值是错误 —— 宽松的扫描把它当 NULL, 不进索引。
        let batch_iter = self.scan_table_rows_batched_strict(table_name, 10000)?;
        for batch_result in batch_iter {
            let batch = batch_result?;

            // 收集本批次的文本数据
            let texts_in_batch: Vec<_> = batch
                .iter()
                .filter_map(|(row_id, row)| {
                    row.get(column_pos).and_then(|v| {
                        if let crate::types::Value::Text(text) = v {
                            Some((*row_id, text.as_str()))
                        } else {
                            None
                        }
                    })
                })
                .collect();

            // ✅ 一次写锁，批量插入整个batch
            if !texts_in_batch.is_empty() {
                if let Some(index_arc) = self.text_indexes.get(index_name) {
                    let mut index = index_arc.write();
                    for (row_id, text) in texts_in_batch {
                        if let Err(e) = index.insert(row_id, text) {
                            debug_log!(
                                "⚠️ Failed to backfill text index for row {}: {}",
                                row_id,
                                e
                            );
                        } else {
                            backfill_count += 1;
                        }
                    }
                    // 锁在此处释放（每10000条释放一次，允许并发查询）
                }
            }
        }

        if backfill_count > 0 {
            debug_log!(
                "Built text index in {:?}, indexed {} rows",
                start_time.elapsed(),
                backfill_count
            );
        }
        Ok(backfill_count)
    }

    /// 新建一个空的全文索引（不回填）。调用方确认过这个名字现在没有索引 —— SQL 的
    /// `CREATE TEXT INDEX` 走这里。
    ///
    /// 目录里残留的旧文件先清掉: `TextFTSIndex` 打开的是"有就接着用"的倒排和词典。
    /// 0.18.6 及更早的 DROP INDEX 不删文件, 升级之后用原来的名字再建索引时, 新索引
    /// 会把上一次落盘的条目都带进来 —— 改过、删过的行照样搜得到。
    ///
    /// 🔴 0.18.8: 分词器随索引落盘（见 [`crate::index::text_fts::TextFTSIndex::with_spec`]）。
    /// 此前它只在这一刻存在: 重开时索引按默认分词器加载, 查询和之后写进来的行按默认
    /// 分词器切, `USING TOKENIZER ngram(2)` 的索引从第二次打开起漏行。
    pub(crate) fn new_text_index(
        &self,
        name: &str,
        tokenizer: Option<(String, Option<usize>)>,
    ) -> Result<()> {
        let spec = match tokenizer {
            None => crate::index::text_types::TokenizerSpec::Auto,
            Some((kind, arg)) => crate::index::text_types::TokenizerSpec::parse(&kind, arg)?,
        };
        // Leftovers of an earlier index under this name go first — whatever
        // tokenizer they were built with.
        self.start_text_index(name, |path| TextFTSIndex::replace(path, spec))
    }

    /// 🔴 0.18.8: start the text index `name` over from empty with the tokenizer
    /// it was built with, in place of the index in memory and on disk. The
    /// caller refills it from the table: every rebuild of a text index goes
    /// through here, and none of them can change its tokenizer.
    pub(crate) fn reset_text_index(&self, name: &str) -> Result<()> {
        self.start_text_index(name, TextFTSIndex::reset)
    }

    /// `{db}.mote/indexes/text_{name}`, empty, made by `start` — and nothing
    /// else under that name: not in memory, not on disk.
    fn start_text_index(
        &self,
        name: &str,
        start: impl FnOnce(std::path::PathBuf) -> Result<TextFTSIndex>,
    ) -> Result<()> {
        // The map entry goes first: a loaded index holds open handles into
        // its directories, and on Windows those cannot be removed meanwhile.
        self.text_indexes.remove(name);
        let indexes_dir = self.path.join("indexes");
        std::fs::create_dir_all(&indexes_dir)?;
        let index = start(indexes_dir.join(format!("text_{name}")))?;
        self.text_indexes
            .insert(name.to_string(), Arc::new(RwLock::new(index)));

        // ✅ P0 FIX: 只创建空索引，不在这里回填数据
        // 原因：
        // 1. 避免双重扫描（create_text_index + executor各扫一次）
        // 2. 避免内存爆炸（全量加载到Vec）
        // 3. 避免锁风暴（100万次写锁）
        // 回填工作由 executor.rs 负责（使用批量流式处理）

        Ok(())
    }

    /// Insert text for a row into text index
    ///
    /// # Example
    /// ```ignore
    /// db.insert_text(row_id, "articles_content", "The quick brown fox...")?;
    /// ```
    pub fn insert_text(&self, row_id: RowId, index_name: &str, text: &str) -> Result<()> {
        let index_ref = self
            .text_indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Index(format!("Text index '{}' not found", index_name)))?;

        index_ref.value().write().insert(row_id, text)?;
        Ok(())
    }

    /// Delete text for a row from text index
    ///
    /// # Example
    /// ```ignore
    /// db.delete_text(row_id, "articles_content", "The quick brown fox...")?;
    /// ```
    pub fn delete_text(&self, row_id: RowId, index_name: &str, text: &str) -> Result<()> {
        let index_ref = self
            .text_indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Index(format!("Text index '{}' not found", index_name)))?;

        index_ref.value().write().delete(row_id, text)?;
        Ok(())
    }

    /// Update text for a row in text index
    ///
    /// # Example
    /// ```ignore
    /// db.update_text(row_id, "articles_content", "old text", "new text")?;
    /// ```
    pub fn update_text(
        &self,
        row_id: RowId,
        index_name: &str,
        old_text: &str,
        new_text: &str,
    ) -> Result<()> {
        let index_ref = self
            .text_indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Index(format!("Text index '{}' not found", index_name)))?;

        index_ref
            .value()
            .write()
            .update(row_id, old_text, new_text)?;
        Ok(())
    }

    /// 🚀 Build text index from columnar SSTable data — O(N) scan of TextSegment.
    /// Restores FTS capability after zero-encode INSERT (which skips per-row indexing).
    pub fn build_text_index_from_columnar(
        &self,
        index_name: &str,
        table_name: &str,
        col_position: usize,
    ) -> Result<usize> {
        // 🚀 ColSegmentStore path (the active storage engine).
        if self.has_col_segment_store(table_name) {
            return self.build_text_index_from_col_segment(index_name, table_name, col_position);
        }
        // Legacy columnar_sstables path.
        let col_sst = match self.columnar_sstables.get(table_name) {
            Some(sst) => sst.clone(),
            None => return Ok(0),
        };
        // 0.18.8: 有读不出来的行也是错误 —— 索引不能建在一个不完整的文本列上。
        let text_seg = match col_sst.read_text_strict(col_position) {
            Ok(seg) => seg,
            Err(_) => return Ok(0),
        };

        let mut batch: Vec<(RowId, String)> = Vec::with_capacity(10000);
        let mut total = 0usize;
        col_sst.load_full_keys()?;
        for i in 0..col_sst.num_rows {
            if col_sst.row_map.is_deleted(i) {
                continue;
            }
            if let Some(s) = text_seg.get_str(i) {
                let row_id = (col_sst.row_map.key(i) & 0xFFFFFFFF) as RowId;
                batch.push((row_id, s.to_string()));
                if batch.len() >= 10000 {
                    let refs: Vec<(RowId, &str)> =
                        batch.iter().map(|(id, s)| (*id, s.as_str())).collect();
                    total += self.batch_insert_texts(index_name, &refs)?;
                    batch.clear();
                }
            }
        }
        if !batch.is_empty() {
            let refs: Vec<(RowId, &str)> = batch.iter().map(|(id, s)| (*id, s.as_str())).collect();
            total += self.batch_insert_texts(index_name, &refs)?;
        }
        Ok(total)
    }

    /// 🚀 Build text index from ColSegmentStore (the active storage engine).
    /// Reads each segment's TextSegment once and batch-inserts into the FTS index.
    ///
    /// 🔴 0.18.7: 只索引每个 key 的最新版本。此前逐段扫、段里每个没打删除标记的行都
    /// 拿去索引 —— UPDATE 不改老的段（新版本写在后面的段里, 老版本原地不动）, 于是
    /// 改过的行新旧两个文本都在索引里: `UPDATE d SET body = 'beta' …` 之后建索引,
    /// `MATCH(body, 'alpha')` 照样命中这些行。现在按 [`KeyOrderCursor`] 给的活行走
    /// （key 升序、每个 key 取最新版本、跳过墓碑）, 与合并成一段之后建出来的索引一样。
    pub fn build_text_index_from_col_segment(
        &self,
        index_name: &str,
        table_name: &str,
        col_position: usize,
    ) -> Result<usize> {
        let store = match self.col_segment_stores.get(table_name) {
            Some(s) => s.clone(),
            None => return Ok(0),
        };
        let _ = store.flush_buffer();

        let segs = store.segments_snapshot();
        let mut cursor = crate::storage::col_segment::KeyOrderCursor::new(&segs);
        // 每个段的文本列在第一次读到它的行时解码一次
        enum TextCol {
            NotLoaded,
            Failed,
            Loaded(crate::storage::lsm::columnar::TextSegment),
        }
        let mut texts: Vec<TextCol> = (0..segs.len()).map(|_| TextCol::NotLoaded).collect();
        let mut batch: Vec<(RowId, String)> = Vec::with_capacity(10000);
        let mut total = 0usize;
        // 🔴 0.18.8: 读不出来的段不再整段跳过。此前这样的段只是不进索引, 索引照样建成、
        // 登记 —— 建在一个不完整的文本列上, `MATCH` 少给行, 什么都不说。
        let mut unreadable: Option<(usize, StorageError)> = None;

        while unreadable.is_none() {
            let Some((s, i)) = cursor.next_position(&segs) else {
                break;
            };
            if matches!(texts[s], TextCol::NotLoaded) {
                texts[s] = match segs[s].sst.read_text_strict(col_position) {
                    Ok(t) => TextCol::Loaded(t),
                    Err(e) => {
                        unreadable = Some((s, e));
                        TextCol::Failed
                    }
                };
            }
            let TextCol::Loaded(tseg) = &texts[s] else {
                continue;
            };
            let Some(text) = tseg.get_str(i) else {
                continue;
            };
            let row_id = (segs[s].sst.row_map.key(i) & 0xFFFFFFFF) as RowId;
            batch.push((row_id, text.to_string()));
            if batch.len() >= 10000 {
                let refs: Vec<(RowId, &str)> =
                    batch.iter().map(|(id, s)| (*id, s.as_str())).collect();
                total += self.batch_insert_texts(index_name, &refs)?;
                batch.clear();
            }
        }
        if let Some((s, e)) = unreadable {
            return Err(StorageError::Corruption(format!(
                "the text column {col_position} of table '{table_name}' cannot be read from \
                 segment {:010}.sst, so text index '{index_name}' is not built: {e}",
                segs[s].id
            )));
        }
        if !batch.is_empty() {
            let refs: Vec<(RowId, &str)> = batch.iter().map(|(id, s)| (*id, s.as_str())).collect();
            total += self.batch_insert_texts(index_name, &refs)?;
        }
        Ok(total)
    }

    /// Batch insert texts for multiple rows (10-100x faster than individual inserts)
    pub fn batch_insert_texts(&self, index_name: &str, texts: &[(RowId, &str)]) -> Result<usize> {
        if texts.is_empty() {
            return Ok(0);
        }

        let index_ref = self
            .text_indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Index(format!("Text index '{}' not found", index_name)))?;

        let count = texts.len();
        index_ref.value().write().batch_insert(texts)?;

        Ok(count)
    }

    /// Search for documents containing query terms (boolean AND)
    ///
    /// # Example
    /// ```ignore
    /// let doc_ids = db.text_search("articles_content", "rust database")?;
    /// ```
    pub fn text_search(&self, index_name: &str, query: &str) -> Result<Vec<RowId>> {
        self.text_search_limited(index_name, query, None)
    }

    /// Unranked search with early exit after `max_docs` matches — the
    /// `MATCH .. LIMIT n` engine for the executor's FTS5-compatible
    /// unranked LIMIT semantics.
    pub fn text_search_limited(
        &self,
        index_name: &str,
        query: &str,
        max_docs: Option<usize>,
    ) -> Result<Vec<RowId>> {
        ensure_open!(self);
        let index_ref = self
            .text_indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Index(format!("Text index '{}' not found", index_name)))?;

        let results = index_ref.value().read().search_limited(query, max_docs)?;
        Ok(results)
    }

    /// 🔒 RYW matcher (W4b): evaluate `query` against raw text under the
    /// index's own tokenizer + OR-of-AND-group semantics — the transactional
    /// FTS overlay uses this for rows that are not indexed yet (write_set
    /// inserts / pending-update new values).
    pub fn text_matches(&self, index_name: &str, query: &str, text: &str) -> Result<bool> {
        ensure_open!(self);
        let index_ref = self
            .text_indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Index(format!("Text index '{}' not found", index_name)))?;

        let hit = index_ref.value().read().text_matches(query, text);
        Ok(hit)
    }

    /// Search with BM25 ranking (returns top-k results sorted by relevance)
    ///
    /// # Example
    /// ```ignore
    /// // Get top 10 most relevant documents
    /// let results = db.text_search_ranked("articles_content", "rust database", 10)?;
    /// for (row_id, score) in results {
    ///     println!("Document {}: score {:.3}", row_id, score);
    /// }
    /// ```
    pub fn text_search_ranked(
        &self,
        index_name: &str,
        query: &str,
        top_k: usize,
    ) -> Result<Vec<(RowId, f32)>> {
        let index_ref = self
            .text_indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Index(format!("Text index '{}' not found", index_name)))?;

        let results = index_ref.value().read().search_ranked(query, top_k)?;
        Ok(results)
    }

    /// Search for documents containing an exact phrase
    pub fn text_search_phrase(&self, index_name: &str, phrase: &str) -> Result<Vec<RowId>> {
        let index_ref = self
            .text_indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Index(format!("Text index '{}' not found", index_name)))?;
        let guard = index_ref.value().read();
        guard.search_phrase(phrase)
    }

    /// Get text index statistics
    ///
    /// # Example
    /// ```ignore
    /// let stats = db.text_index_stats("articles_content")?;
    /// println!("Total documents: {}", stats.total_documents);
    /// println!("Unique terms: {}", stats.unique_terms);
    /// ```
    pub fn text_index_stats(&self, name: &str) -> Result<TextFTSStats> {
        let index_ref = self
            .text_indexes
            .get(name)
            .ok_or_else(|| StorageError::Index(format!("Text index '{}' not found", name)))?;

        let index_guard = index_ref.value().read();
        Ok(index_guard.stats())
    }

    /// Flush text indexes to disk
    ///
    /// Persists all in-memory inverted lists to disk.
    /// Note: Index metadata is managed by IndexRegistry (index_metadata.bin),
    /// no need to save text_indexes_metadata.bin separately.
    pub fn flush_text_indexes(&self) -> Result<()> {
        // 🚀 DashMap: 直接遍历并 flush
        for entry in self.text_indexes.iter() {
            entry.value().write().flush()?;
        }

        Ok(())
    }

    /// 🔒 Drop-path bounded flush (v0.12.9): the index-builder thread was
    /// asked to stop before this runs, but a wedged sub-thread could still
    /// hold an index write lock (join timeout edge). A blocking `write()`
    /// here could hang Drop forever; try-bounded instead and report whether
    /// EVERY index flushed — the caller only stamps the clean-close marker
    /// on `true` (no marker ⇒ next open runs the crash-verify path, which
    /// is correct, merely slower).
    pub fn try_flush_text_indexes_bounded(&self, timeout: std::time::Duration) -> bool {
        let mut all_flushed = true;
        for entry in self.text_indexes.iter() {
            match entry.value().try_write_for(timeout) {
                Some(mut index) => {
                    if index.flush().is_err() {
                        all_flushed = false;
                    }
                }
                None => all_flushed = false,
            }
        }
        all_flushed
    }
}
