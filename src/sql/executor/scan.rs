//! 全表扫描簇：streaming 全扫 / col-segment 扫描 / 事务合并 / 投影扫描。
use super::*;

/// A column that cannot be read, as the zero-materialization results carry
/// their columns: `rows` NULLs, in the column's place. 🔴 0.18.8: such a
/// column used to be left out of `segments` altogether, and every column
/// after it came out under the name before it — `SELECT id, s, n` over a
/// table whose `s` could not be decoded gave rows `[id, n]`.
fn unreadable_column(rows: usize) -> ColumnarSeg {
    ColumnarSeg::Text(crate::storage::lsm::columnar::TextSegment::all_null(rows))
}

impl QueryExecutor {
    /// 🔥 全表扫描流式（现有实现）
    pub(super) fn execute_full_scan_streaming(
        &self,
        stmt: &SelectStmt,
        table: &str,
    ) -> Result<StreamingQueryResult> {
        let schema = self.db.get_table_schema(table)?;

        // LATEST BY is applied by the materialized path; both the TimeSeries
        // branch below and the ColSegmentStore fast path would silently
        // ignore the clause and return every row.
        if stmt.latest_by.is_some() {
            return self.materialize_as_streaming(stmt);
        }

        // 🔒 M1/M2 read-your-writes: with buffered pending writes for this
        // table, the raw-storage scan below misses them — route through the
        // txn merge (storage + pending fold + write_set) like the
        // execute_select site does.
        if self.is_in_transaction() {
            let has_col_seg = self.db.has_col_segment_store(table);
            let pend = self.txn_pending_rows(table);
            let dels = self.txn_pending_delete_ids(table);
            if !pend.is_empty() || !dels.is_empty() {
                if has_col_seg {
                    if let Ok(store) = self
                        .db
                        .get_or_create_col_segment_store(table, schema.col_types())
                    {
                        let ws = self.txn_write_set_rows(table);
                        return self.execute_full_scan_txn_merge(
                            stmt, table, &schema, &store, ws, dels, pend,
                        );
                    }
                }
                // No ColSegmentStore: fall to materialize (write_set fold +
                // pending handled by the materialized path's txn hooks).
                return self.materialize_as_streaming(stmt);
            }
        }

        // S7: when the table uses the multi-segment ColSegmentStore, data is
        // queryable via multi-way merge — no finalize/merge needed. Just flush
        // pending buffer (cheap delta). Eliminates read-triggered full-table merge.
        // 🔑 方案 E: TimeSeries tables take this path too (unified engine).
        if self.db.has_col_segment_store(table) {
            let col_types = schema.col_types().to_vec();
            if let Ok(store) = self.db.get_or_create_col_segment_store(table, &col_types) {
                crate::trace_plan!("scan", "col_segment full scan (multi-segment merge)");
                let _ = store.prepare_for_query();
                // 🔑 Read-your-writes: the zero-copy SelectColumnar path below
                // bypasses execute_full_scan_via_col_segment and would miss
                // uncommitted transactional writes. When in a transaction with
                // writes for this table, force the merge path.
                if self.is_in_transaction() {
                    let ws = self.txn_write_set_rows(table);
                    let del = self.txn_deleted_row_ids(table);
                    let pend = self.txn_pending_rows(table);
                    if !ws.is_empty() || !del.is_empty() || !pend.is_empty() {
                        return self.execute_full_scan_txn_merge(
                            stmt, table, &schema, &store, ws, del, pend,
                        );
                    }
                }
                return self.execute_full_scan_via_col_segment(stmt, table, &schema, &store);
            }
        }

        // Legacy path: finalize write buffer (with merge) so SSTable has all data.
        self.db.finalize_columnar_buffer(table);

        // 🚀 Columnar SSTable fast path: when a columnar SSTable exists for this
        // table, read directly from typed column arrays. Much faster than
        // row-based decode — no per-row binary parsing, no VarEntry scanning.
        let is_simple_star = stmt.columns.len() == 1
            && matches!(stmt.columns[0], SelectColumn::Star)
            && stmt.where_clause.is_none()
            && stmt.order_by.is_none()
            && !stmt.distinct
            && stmt.limit.is_none()
            && stmt.offset.is_none();
        if is_simple_star
            && self.db.columnar_sstables.contains_key(table)
            // 🔖 B2: 有 dropped 列时走通用路径（本快路径按物理宽度输出）。
            && schema.columns.iter().all(|c| !c.dropped)
        {
            // 🚀 Zero-materialization: return column segments directly, no Vec<Value> per row.
            let col_types = schema.col_types();
            let column_names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
            if let Some(col_sst) = self.db.columnar_sstables.get(table) {
                let mut segments: Vec<ColumnarSeg> = Vec::with_capacity(col_types.len());
                let mut ok = true;
                for ci in 0..col_types.len() {
                    if col_sst.column_tags[ci].is_fixed() {
                        match col_sst.read_fixed_i64_lenient(ci) {
                            Ok(seg) => segments.push(ColumnarSeg::Fixed(
                                seg,
                                col_types.get(ci).cloned().unwrap_or(ColumnType::Integer),
                            )),
                            Err(_) => {
                                ok = false;
                                break;
                            }
                        }
                    } else {
                        match col_sst.read_text(ci) {
                            Ok(seg) => segments.push(ColumnarSeg::Text(seg)),
                            Err(_) => {
                                ok = false;
                                break;
                            }
                        }
                    }
                }
                if ok {
                    return Ok(StreamingQueryResult::SelectColumnar {
                        columns: column_names,
                        segments,
                        row_indices: None,
                        num_rows: col_sst.num_rows,
                        row_map: col_sst.row_map.clone(),
                        order_by: None,
                    });
                }
            }
        }

        // 🚀 Fast path for SELECT * with no WHERE/ORDER BY/DISTINCT/LIMIT/OFFSET:
        // Skip project_row_direct entirely — decoded row IS the final result.
        if is_simple_star {
            // 🚀 Optimized batch path for SELECT * with no filters:
            // Decode rows using zero-copy ValueBytes (Arc-shared block data).
            // Rows are allocated on-demand (via push in the decode loop) rather
            // than pre-allocated — avoids 300K empty Vecs and ~36 MB of wasted
            // pre-allocation overhead.
            let col_types = schema.col_types();
            let column_names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
            let size_hint = self
                .db
                .fast_row_count(table)
                .map(|c| c as usize)
                .unwrap_or(1024);
            let col_count = col_types.len();

            // Pre-allocate the outer Vec only (avoids log₂(N) reallocations during push).
            // Individual row Vecs are created on first use in the decode loop below.
            let mut rows: Vec<Vec<Value>> = Vec::with_capacity(size_hint);

            let mut decode_iter = self.db.scan_table_decode_streaming(table, col_types)?;
            loop {
                let mut row = Vec::with_capacity(col_count);
                match decode_iter.decode_next_into(&mut row) {
                    Some(Ok(_row_id)) => rows.push(row),
                    Some(Err(e)) => return Err(e),
                    None => break,
                }
            }

            return Ok(StreamingQueryResult::SelectReady {
                columns: column_names,
                rows,
            });
        }

        // 🚀 Columnar projection: SELECT specific columns, no WHERE/ORDER BY
        if !is_simple_star
            && self.db.columnar_sstables.contains_key(table)
            && stmt.where_clause.is_none()
            && stmt.order_by.is_none()
            && !stmt.distinct
            && stmt.limit.is_none()
            && stmt.offset.is_none()
        {
            let col_types = schema.col_types();
            let column_names: Vec<String> = self.build_select_columns(&stmt.columns, &schema)?;
            let col_positions: Vec<usize> = stmt
                .columns
                .iter()
                .filter_map(|c| match c {
                    SelectColumn::Column(name) => schema.get_column_position(name),
                    _ => None,
                })
                .collect();
            if col_positions.len() == stmt.columns.len() {
                match self
                    .db
                    .scan_columnar_sstable_projection(table, col_types, &col_positions)
                {
                    Ok(iter) => {
                        let mut rows = Vec::with_capacity(iter.size_hint().0);
                        for row in iter {
                            rows.push(row);
                        }
                        return Ok(StreamingQueryResult::SelectReady {
                            columns: column_names,
                            rows,
                        });
                    }
                    Err(e) => {
                        let _ = e;
                    } // columnar projection not available, fall through
                }
            }
        }

        // 🚀 Columnar WHERE/LIKE filter: use columnar scan for filters
        if self.db.columnar_sstables.contains_key(table)
            && stmt.order_by.is_none()
            && !stmt.distinct
            && stmt.limit.is_none()
            && stmt.offset.is_none()
        {
            let col_types = schema.col_types();
            let column_names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
            let handled = false;

            // Equality: WHERE col = value
            if let Some(Expr::BinaryOp {
                left,
                op: crate::sql::ast::BinaryOperator::Eq,
                right,
            }) = &stmt.where_clause
            {
                if let (Expr::Column(filter_col), Expr::Literal(filter_val)) =
                    (left.as_ref(), right.as_ref())
                {
                    if let Some(filter_pos) = schema.get_column_position(filter_col) {
                        if let Some(col_sst) = self.db.columnar_sstables.get(table) {
                            if let Ok(iter) = self.db.scan_columnar_sstable_filtered(
                                table, col_types, filter_pos, filter_val,
                            ) {
                                // Extract match indices from the filtered iterator
                                let indices: Vec<usize> =
                                    iter.match_filter.clone().unwrap_or_default();
                                let mut segments: Vec<ColumnarSeg> =
                                    Vec::with_capacity(col_types.len());
                                for ci in 0..col_types.len() {
                                    if col_sst.column_tags[ci].is_fixed() {
                                        if let Ok(seg) = col_sst.read_fixed_i64_lenient(ci) {
                                            segments.push(ColumnarSeg::Fixed(
                                                seg,
                                                col_types
                                                    .get(ci)
                                                    .cloned()
                                                    .unwrap_or(ColumnType::Integer),
                                            ));
                                        } else {
                                            segments.push(unreadable_column(col_sst.num_rows));
                                        }
                                    } else if let Ok(seg) = col_sst.read_text(ci) {
                                        segments.push(text_or_blob_seg(
                                            &col_sst.column_tags,
                                            ci,
                                            seg,
                                        ));
                                    } else {
                                        segments.push(unreadable_column(col_sst.num_rows));
                                    }
                                }
                                return Ok(StreamingQueryResult::SelectColumnar {
                                    columns: column_names,
                                    segments,
                                    row_indices: Some(indices),
                                    num_rows: col_sst.num_rows,
                                    row_map: col_sst.row_map.clone(),
                                    order_by: None,
                                });
                            }
                        }
                    }
                }
            }

            // IN (literal list): WHERE col IN (v1, v2, ...) — columnar scan with
            // HashSet membership test. Avoids the LSM-backed partial-decode path
            // which returns empty for columnar tables.
            if !handled {
                if let Some(Expr::In {
                    expr,
                    list,
                    negated: false,
                }) = &stmt.where_clause
                {
                    if let Expr::Column(filter_col) = expr.as_ref() {
                        if list.iter().all(|e| matches!(e, Expr::Literal(_))) {
                            if let Some(filter_pos) = schema.get_column_position(filter_col) {
                                if let Some(col_sst) = self.db.columnar_sstables.get(table) {
                                    let set: std::collections::HashSet<Value> = list
                                        .iter()
                                        .filter_map(|e| {
                                            if let Expr::Literal(v) = e {
                                                Some(v.clone())
                                            } else {
                                                None
                                            }
                                        })
                                        .collect();
                                    // Decode the filter column once, find matching row indices.
                                    let matches: Vec<usize> = if col_sst.column_tags[filter_pos]
                                        .is_fixed()
                                    {
                                        let seg = col_sst.read_fixed_i64_lenient(filter_pos).ok();
                                        let mut m = Vec::new();
                                        if let Some(ref seg) = seg {
                                            for i in 0..col_sst.num_rows {
                                                if col_sst.row_map.is_deleted(i) {
                                                    continue;
                                                }
                                                if let Some(v) = seg.get_i64(i) {
                                                    if set.contains(&Value::Integer(v)) {
                                                        m.push(i);
                                                    }
                                                }
                                            }
                                        }
                                        m
                                    } else {
                                        let seg = col_sst.read_text(filter_pos).ok();
                                        let mut m = Vec::new();
                                        if let Some(ref seg) = seg {
                                            for i in 0..col_sst.num_rows {
                                                if col_sst.row_map.is_deleted(i) {
                                                    continue;
                                                }
                                                if let Some(s) = seg.get_str(i) {
                                                    if set.contains(&Value::Text(
                                                        s.to_string().into(),
                                                    )) {
                                                        m.push(i);
                                                    }
                                                }
                                            }
                                        }
                                        m
                                    };
                                    let mut segments: Vec<ColumnarSeg> =
                                        Vec::with_capacity(col_types.len());
                                    for ci in 0..col_types.len() {
                                        if col_sst.column_tags[ci].is_fixed() {
                                            if let Ok(seg) = col_sst.read_fixed_i64_lenient(ci) {
                                                segments.push(ColumnarSeg::Fixed(
                                                    seg,
                                                    col_types
                                                        .get(ci)
                                                        .cloned()
                                                        .unwrap_or(ColumnType::Integer),
                                                ));
                                            } else {
                                                segments.push(unreadable_column(col_sst.num_rows));
                                            }
                                        } else if let Ok(seg) = col_sst.read_text(ci) {
                                            segments.push(text_or_blob_seg(
                                                &col_sst.column_tags,
                                                ci,
                                                seg,
                                            ));
                                        } else {
                                            segments.push(unreadable_column(col_sst.num_rows));
                                        }
                                    }
                                    return Ok(StreamingQueryResult::SelectColumnar {
                                        columns: column_names,
                                        segments,
                                        row_indices: Some(matches),
                                        num_rows: col_sst.num_rows,
                                        row_map: col_sst.row_map.clone(),
                                        order_by: None,
                                    });
                                }
                            }
                        }
                    }
                }
            }

            // Prefix LIKE: WHERE col LIKE 'prefix%'
            if !handled {
                if let Some(Expr::Like { expr, pattern, .. }) = &stmt.where_clause {
                    if let Expr::Column(filter_col) = expr.as_ref() {
                        if let Expr::Literal(Value::Text(pattern_val)) = pattern.as_ref() {
                            let pat = pattern_val.as_str();
                            if pat.ends_with('%') && !pat[..pat.len() - 1].contains(['%', '_']) {
                                let prefix = &pat[..pat.len() - 1];
                                if let Some(filter_pos) = schema.get_column_position(filter_col) {
                                    if let Some(col_sst) = self.db.columnar_sstables.get(table) {
                                        if let Ok(iter) = self.db.scan_columnar_sstable_prefix(
                                            table, col_types, filter_pos, prefix,
                                        ) {
                                            let indices: Vec<usize> =
                                                iter.match_filter.clone().unwrap_or_default();
                                            let mut segments: Vec<ColumnarSeg> =
                                                Vec::with_capacity(col_types.len());
                                            for ci in 0..col_types.len() {
                                                if col_sst.column_tags[ci].is_fixed() {
                                                    if let Ok(seg) =
                                                        col_sst.read_fixed_i64_lenient(ci)
                                                    {
                                                        segments.push(ColumnarSeg::Fixed(
                                                            seg,
                                                            col_types
                                                                .get(ci)
                                                                .cloned()
                                                                .unwrap_or(ColumnType::Integer),
                                                        ));
                                                    } else {
                                                        segments.push(unreadable_column(
                                                            col_sst.num_rows,
                                                        ));
                                                    }
                                                } else if let Ok(seg) = col_sst.read_text(ci) {
                                                    segments.push(text_or_blob_seg(
                                                        &col_sst.column_tags,
                                                        ci,
                                                        seg,
                                                    ));
                                                } else {
                                                    segments
                                                        .push(unreadable_column(col_sst.num_rows));
                                                }
                                            }
                                            return Ok(StreamingQueryResult::SelectColumnar {
                                                columns: column_names,
                                                segments,
                                                row_indices: Some(indices),
                                                num_rows: col_sst.num_rows,
                                                row_map: col_sst.row_map.clone(),
                                                order_by: None,
                                            });
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let columns = self.build_select_columns(&stmt.columns, &schema)?;

        let where_clause = stmt.where_clause.clone();
        let _db = self.db.clone();
        let schema_clone = schema.clone();
        let columns_clone = columns.clone();
        let select_cols = stmt.columns.clone();
        let table_clone = table.to_string();

        // Check if WHERE can be evaluated positionally (bypasses HashMap)
        let use_positional = where_clause.as_ref().is_none_or(Self::can_eval_positional);
        // Metadata columns are only needed when an expression actually
        // references __row_id__ or __table__ (JOIN / subquery paths).
        let needs_metadata = select_cols.iter().any(|c| match c {
            SelectColumn::Expr(e, _) => Self::expr_uses_metadata(e),
            _ => false,
        }) || where_clause.as_ref().is_some_and(Self::expr_uses_metadata);

        if use_positional && !needs_metadata {
            // 🚀 Compile WHERE: resolve column names → positions once.
            let compiled_where: Option<CompiledWhere> = where_clause
                .as_ref()
                .and_then(|clause| Self::compile_where(clause, &schema_clone));

            // 🚀 Index acceleration for WHERE col IN (...):
            // If the WHERE is a single InHash and a column index exists,
            // do K point lookups instead of a full table scan (O(K log N) vs O(N)).
            if let Some(ref cw) = compiled_where {
                if let Some(result) =
                    self.try_index_in_query(table, &schema_clone, cw, stmt, &columns)
                {
                    return result;
                }
            }

            // ── Decide: partial decode or full decode ──
            let total_cols = schema_clone.columns.len();
            let select_positions = Self::resolve_select_positions(&select_cols, &schema_clone);
            let mut where_positions = Vec::new();
            if let Some(ref cw) = compiled_where {
                cw.collect_positions(&mut where_positions);
            }

            // Build union of needed columns (WHERE ∪ SELECT)
            let mut needed: Vec<usize> = where_positions.clone();
            if let Some(ref sp) = select_positions {
                needed.extend_from_slice(sp);
            }
            needed.sort_unstable();
            needed.dedup();

            // Use partial decode when we need < 70% of columns (saves decode work on wide tables)
            // Only when CompiledWhere can evaluate the WHERE clause positionally.
            // If compiled_where is None but where_clause exists, we need eval_expr_on_row
            // which requires the full row — fall back to full decode.
            let use_partial = select_positions.is_some()
                && needed.len() < total_cols
                && !needed.is_empty()
                && (where_clause.is_none() || compiled_where.is_some());

            if use_partial {
                // ── Two-phase partial decode path ──
                // Phase 1: Decode only WHERE columns, evaluate filter.
                // Phase 2: If row passes, decode remaining SELECT columns.
                // Rows that fail the filter skip Phase 2 entirely.

                // Separate WHERE positions and SELECT-only positions
                let where_pos: Vec<usize> = where_positions.clone();
                let mut select_only_pos: Vec<usize> = Vec::new();
                if let Some(ref sp) = select_positions {
                    let where_set: std::collections::HashSet<usize> =
                        where_pos.iter().copied().collect();
                    for &p in sp {
                        if !where_set.contains(&p) {
                            select_only_pos.push(p);
                        }
                    }
                }

                // Position mapping for WHERE evaluation
                let where_pos_to_idx: Vec<Option<usize>> = {
                    let mut map = vec![None; total_cols];
                    for (buf_idx, &schema_pos) in where_pos.iter().enumerate() {
                        map[schema_pos] = Some(buf_idx);
                    }
                    map
                };

                // Projection: how to build output from WHERE + SELECT buffers
                let project_where_indices: Vec<(usize, usize)> =
                    if let Some(ref sp) = select_positions {
                        sp.iter()
                            .enumerate()
                            .filter_map(|(out_idx, &p)| {
                                where_pos
                                    .iter()
                                    .position(|&w| w == p)
                                    .map(|buf_idx| (out_idx, buf_idx))
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                let project_select_indices: Vec<(usize, usize)> =
                    if let Some(ref sp) = select_positions {
                        sp.iter()
                            .enumerate()
                            .filter_map(|(out_idx, &p)| {
                                select_only_pos
                                    .iter()
                                    .position(|&s| s == p)
                                    .map(|buf_idx| (out_idx, buf_idx))
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                let num_output_cols = select_positions.as_ref().map_or(0, |sp| sp.len());

                let col_types = schema_clone.col_types().to_vec();
                let fixed_count = crate::storage::row_format::compute_fixed_count(&col_types);
                let fixed_offsets =
                    crate::storage::row_format::FixedColumnOffsets::compute(&col_types);
                let raw_iter = self.db.scan_table_raw_streaming(table)?;

                // Two-phase filtered iterator with reusable buffers —
                // eliminates 3 per-row Vec allocations (where_buf, select_buf, projected)
                let filtered_iter = TwoPhaseFilteredIterator {
                    raw: raw_iter,
                    where_buf: Vec::with_capacity(where_pos.len()),
                    select_buf: Vec::with_capacity(select_only_pos.len()),
                    projected: Vec::with_capacity(num_output_cols),
                    col_types,
                    fixed_count,
                    needed,
                    fixed_offsets,
                    where_pos,
                    compiled_where,
                    where_pos_to_idx,
                    select_only_pos,
                    project_where_indices,
                    project_select_indices,
                    num_output_cols,
                };

                return Ok(StreamingQueryResult::SelectStreaming {
                    columns,
                    rows: Box::new(filtered_iter),
                    order_by: stmt.order_by.clone(),
                    limit: stmt.limit,
                    offset: stmt.offset,
                    distinct: stmt.distinct,
                    max_result_rows: None,
                    size_hint: None,
                });
            }

            // 🚀 Parallel full scan: when rayon is available and we have a positional
            // WHERE clause (CompiledWhere never errors), process rows in parallel chunks.
            #[cfg(feature = "rayon")]
            {
                if let Some(compiled_where) = compiled_where.as_ref() {
                    if let Some(result) = self.try_parallel_full_scan(
                        table,
                        &schema_clone,
                        &select_cols,
                        &columns,
                        compiled_where,
                        stmt,
                    ) {
                        return Ok(result);
                    }
                }
            }

            // ── Full decode path (sequential fallback) ──
            let row_iter = self.db.scan_table_rows_streaming(table)?;
            let filtered_iter = row_iter.filter_map(move |result| match result {
                Ok((_row_id, row)) => {
                    let matches = if let Some(ref clause) = where_clause {
                        if let Some(ref cw) = compiled_where {
                            cw.eval(&row).unwrap_or(false)
                        } else {
                            match Self::eval_expr_on_row(clause, &row, &schema_clone) {
                                Ok(Value::Bool(b)) => b,
                                Ok(Value::Integer(i)) => i != 0,
                                Ok(Value::Float(f)) => f != 0.0 && !f.is_nan(),
                                Ok(Value::Null) => false,
                                Err(e) => return Some(Err(e)),
                                _ => false,
                            }
                        }
                    } else {
                        true
                    };
                    if !matches {
                        return None;
                    }
                    // 🔑 Use the checked variant so hard errors (e.g.
                    // DivisionByZero on `SELECT 1/0`) surface instead of
                    // becoming silent NULLs.
                    match Self::project_row_direct_checked(
                        &row,
                        &select_cols,
                        &columns_clone,
                        &schema_clone,
                    ) {
                        Ok(projected) => Some(Ok(projected)),
                        Err(e) => Some(Err(e)),
                    }
                }
                Err(e) => Some(Err(e)),
            });

            return Ok(StreamingQueryResult::SelectStreaming {
                columns,
                rows: Box::new(filtered_iter),
                order_by: stmt.order_by.clone(),
                limit: stmt.limit,
                offset: stmt.offset,
                distinct: stmt.distinct,
                max_result_rows: None,
                size_hint: None,
            });
        }

        // Fallback: HashMap path for complex expressions / metadata columns.
        // If any expression can't be evaluated by eval_expr_simple, fall back to
        // the materialized path which uses the full evaluator.
        let can_stream = where_clause.as_ref().is_none_or(Self::can_eval_simple)
            && select_cols.iter().all(|c| match c {
                SelectColumn::Expr(e, _) => Self::can_eval_simple(e),
                _ => true,
            });
        if !can_stream {
            return self.materialize_as_streaming(stmt);
        }

        let fallback_iter = self.db.scan_table_rows_streaming(table)?;

        // HashMap path: eval_expr_simple can handle all expressions
        let filtered_iter = fallback_iter.filter_map(move |result| match result {
            Ok((row_id, row)) => {
                let mut sql_row = match row_to_sql_row(&row, &schema_clone) {
                    Ok(r) => r,
                    Err(e) => return Some(Err(e)),
                };

                sql_row.insert("__row_id__".to_string(), Value::Integer(row_id as i64));
                sql_row.insert("__table__".to_string(), Value::text(table_clone.clone()));

                if let Some(ref clause) = where_clause {
                    let matches = match Self::eval_expr_simple(clause, &sql_row) {
                        Ok(Value::Bool(b)) => b,
                        Ok(Value::Integer(i)) => i != 0,
                        Ok(Value::Float(f)) => f != 0.0 && !f.is_nan(),
                        Ok(Value::Null) => false,
                        Err(e) => return Some(Err(e)),
                        _ => false,
                    };
                    if !matches {
                        return None;
                    }
                }

                let projected = match Self::project_row_static(
                    &sql_row,
                    &select_cols,
                    &columns_clone,
                    &schema_clone,
                ) {
                    Ok(projected) => projected,
                    Err(e) => return Some(Err(e)),
                };
                Some(Ok(projected))
            }
            Err(e) => Some(Err(e)),
        });

        Ok(StreamingQueryResult::SelectStreaming {
            columns,
            rows: Box::new(filtered_iter),
            order_by: stmt.order_by.clone(),
            limit: stmt.limit,
            offset: stmt.offset,
            distinct: stmt.distinct,
            max_result_rows: None,
            size_hint: None,
        })
    }

    /// 事务里一张表"当前可见"的行集（按行号升序）：段扫描的结果去掉本事务
    /// 缓冲的 DELETE，写集里的行（未提交的 INSERT、UPDATE 的新版本）按行号覆盖
    /// 段里的旧版本，缓冲的 UPDATE 再覆盖一次（段里还是事务开始前的版本）。
    /// 合并扫描（行级查询）与事务内的聚合 / 分组路径共用这一套规则。
    pub(super) fn txn_overlaid_rows(
        store: &crate::storage::col_segment::ColSegmentStore,
        ws_rows: &[(RowId, Row)],
        deleted: &std::collections::HashSet<RowId>,
        pending: &[(RowId, Row)],
    ) -> Vec<(RowId, Row)> {
        let mut all_rows: Vec<(RowId, Row)> = Vec::new();
        for (composite_key, _ts, row) in store.scan() {
            let rid = composite_key as u32 as RowId;
            if deleted.contains(&rid) {
                continue;
            }
            all_rows.push((rid, row));
        }
        let ws_ids: std::collections::HashSet<RowId> =
            ws_rows.iter().map(|(rid, _)| *rid).collect();
        all_rows.retain(|(rid, _)| !ws_ids.contains(rid));
        all_rows.extend_from_slice(ws_rows);
        let pending_ids: std::collections::HashSet<RowId> =
            pending.iter().map(|(rid, _)| *rid).collect();
        all_rows.retain(|(rid, _)| !pending_ids.contains(rid));
        all_rows.extend_from_slice(pending);
        all_rows.sort_by_key(|(rid, _)| *rid);
        all_rows
    }

    /// 把"按模式位置解码出的可见列值"还原成可用模式位置索引的整行（dropped 列
    /// 留 NULL），供 `project_row_direct_checked` 求值 SELECT 里的表达式。
    fn full_row_from_visible(values: Vec<Value>, schema: &TableSchema) -> Row {
        let mut row = vec![Value::Null; schema.columns.len()];
        for (v, col) in values.into_iter().zip(schema.visible_columns()) {
            row[col.position] = v;
        }
        row
    }

    /// S7: full-table scan via the multi-segment ColSegmentStore.
    pub(super) fn execute_full_scan_via_col_segment(
        &self,
        stmt: &SelectStmt,
        table: &str,
        schema: &TableSchema,
        store: &crate::storage::col_segment::ColSegmentStore,
    ) -> Result<StreamingQueryResult> {
        // 🔑 Read-your-writes: when inside a transaction with buffered writes
        // for this table, route through a merge path that combines segment
        // scan results with the write_set and filters undo_log deletes.
        // The autocommit fast path (no txn) hits None → zero overhead.
        if self.is_in_transaction() {
            let ws_rows = self.txn_write_set_rows(table);
            let deleted = self.txn_deleted_row_ids(table);
            let pending = self.txn_pending_rows(table);
            // 缓冲的 UPDATE 同样要叠加: 段里还是事务开始前的版本。
            if !ws_rows.is_empty() || !deleted.is_empty() || !pending.is_empty() {
                return self.execute_full_scan_txn_merge(
                    stmt, table, schema, store, ws_rows, deleted, pending,
                );
            }
        }
        let col_types = schema.col_types().to_vec();
        let columns: Vec<String> = self.build_select_columns(&stmt.columns, schema)?;
        // 🔑 Materialize non-correlated subqueries in the WHERE clause before
        // scanning. The col-segment scan evaluates WHERE via compile_where /
        // eval_expr_on_row, neither of which can execute subqueries. Without
        // this, a WHERE like `v > (SELECT MIN(v) FROM t WHERE v > (SELECT
        // MIN(v) FROM t))` (nested subqueries) silently returns no rows
        // (eval_expr_on_row errors on the Subquery node → row skipped). We
        // resolve non-correlated subqueries to Literals once here so the
        // per-row comparison works. Correlated subqueries are left in place
        // (they can't be pre-resolved).
        let where_clause = match &stmt.where_clause {
            Some(wc) => {
                let resolved = self
                    .materialize_subqueries_checked(wc)
                    .unwrap_or_else(|_| wc.clone());
                resolved.into()
            }
            None => None,
        };

        let limit = stmt.limit.unwrap_or(usize::MAX);
        let offset = stmt.offset.unwrap_or(0);

        // 🔴 SELECT 里的子查询（相关标量子查询、EXISTS、IN 子查询）只有下面的通用
        // 扫描路径会执行（`eval_correlated_expr`）; 中间几条按位置投影的快路径不认
        // 它们 —— `SELECT id, (SELECT …) AS l FROM t ORDER BY id LIMIT 1` 报
        // "unsupported expression: Subquery"，而不带 LIMIT 的同一个查询是对的。
        let select_has_subquery = stmt.columns.iter().any(|c| match c {
            SelectColumn::Expr(e, _) => Self::expr_contains_subquery(e),
            _ => false,
        });

        // 🚀 VEC M4: 批投影 — 纯列 SELECT [WHERE] [LIMIT/OFFSET]，列批直读
        // + 边界一次行拼装 + LIMIT 前置截断。返回 None → 原路径回退。
        if stmt.group_by.is_none()
            && stmt.order_by.is_none()
            && !stmt.distinct
            && stmt.latest_by.is_none()
            && !select_has_subquery
        {
            if let Some(rows) = crate::sql::vector_exec::try_vec_projection(
                store,
                schema,
                &stmt.columns,
                where_clause.as_ref(),
                stmt.limit,
                offset,
            )? {
                return Ok(StreamingQueryResult::SelectReady { columns, rows });
            }
        }

        if stmt.order_by.is_some() {
            crate::trace_plan!(
                "sort",
                "ORDER BY over col-seg scan output (vector distance keys: \
                 bounded top-k heap when LIMIT present)"
            );
        }
        crate::trace_plan!(
            "scan_route",
            "col_segment_via_col_segment (projected + filtered)"
        );
        // IN (literal list) HashSet fast path: avoid O(rows × list_len) linear scan.
        // For `WHERE col IN (v1, v2, ...)`, build a HashSet once and do O(1) lookup per row.
        let in_hashset: Option<(usize /*col_pos*/, std::collections::HashSet<Value>)> =
            match &where_clause {
                Some(crate::sql::ast::Expr::In {
                    expr,
                    list,
                    negated: false,
                }) if list
                    .iter()
                    .all(|e| matches!(e, crate::sql::ast::Expr::Literal(_))) =>
                {
                    match expr.as_ref() {
                        crate::sql::ast::Expr::Column(col_name) => {
                            schema.get_column_position(col_name).map(|pos| {
                                // 🔑 normalize_for_in: parse ISO-text→Timestamp and
                                // bracketed '[…]'→Vector literals, or the per-row
                                // lookup (also normalized) never matches them.
                                let set: std::collections::HashSet<Value> = list
                                    .iter()
                                    .filter_map(|e| {
                                        if let crate::sql::ast::Expr::Literal(v) = e {
                                            Some(normalize_for_in(v))
                                        } else {
                                            None
                                        }
                                    })
                                    .collect();
                                (pos, set)
                            })
                        }
                        _ => None,
                    }
                }
                // 🚀 Pre-built HashSet from subquery materialization (Expr::InHashset).
                // Without this arm, IN-subquery queries fell through to the slow
                // col_segment_general_scan (full MergeCursor decode of all rows).
                // Now they use the raw-byte scan_row_indices_in_set fast path.
                Some(crate::sql::ast::Expr::InHashset {
                    expr,
                    set,
                    negated: false,
                    ..
                }) => match expr.as_ref() {
                    crate::sql::ast::Expr::Column(col_name) => schema
                        .get_column_position(col_name)
                        .map(|pos| (pos, set.clone())),
                    _ => None,
                },
                _ => None,
            };

        // 🚀 IN-subquery PK index fast path: WHERE pk_col IN (v1, v2, ...)
        // When the filter column is the PK and a column index exists, do K
        // index lookups (O(K log N)) instead of scanning all N rows.
        // This is the semi-join optimization: the IN list (from a resolved
        // subquery) drives index lookups rather than a full table scan.
        if let Some((col_pos, ref set)) = in_hashset {
            let pk_name = schema.primary_key();
            let is_pk_col = pk_name
                .as_ref()
                .and_then(|pk| schema.get_column_position(pk))
                .map(|pk_pos| pk_pos == col_pos)
                .unwrap_or(false);
            if is_pk_col && set.len() <= 1000 {
                let index_name = format!("{}.{}", table, schema.columns[col_pos].name);
                if let Some(index) = self.db.column_indexes.get(&index_name) {
                    let idx = index.value();
                    let mut all_row_ids: Vec<RowId> = Vec::new();
                    for v in set {
                        if let Ok(ids) = idx.get(v) {
                            all_row_ids.extend(ids);
                        }
                    }
                    if !all_row_ids.is_empty() {
                        let batch = self.db.get_table_rows_batch(table, &all_row_ids)?;
                        let result_rows: Vec<Vec<Value>> = batch
                            .into_iter()
                            .filter_map(|(_, row_opt)| row_opt)
                            .map(|row| {
                                Self::project_row_direct(&row, &stmt.columns, &columns, schema)
                            })
                            .collect();
                        return Ok(StreamingQueryResult::SelectReady {
                            columns,
                            rows: result_rows,
                        });
                    }
                    // No matches in index → empty result.
                    return Ok(StreamingQueryResult::SelectReady {
                        columns,
                        rows: vec![],
                    });
                }
            }
        }

        let has_computed_sel = Self::select_has_computed_expression(&stmt.columns);

        // Resolve output column positions (needed by several fast paths below).
        // 🔖 B2: 星号展开 = 可见列位置（dropped 列不输出）。
        let out_positions: Vec<usize> = Self::resolve_select_positions(&stmt.columns, schema)
            .unwrap_or_else(|| schema.visible_columns().map(|c| c.position).collect());

        // 🚀 TEXT IN-set zero-alloc fast path: WHERE text_col IN (v1, v2, ...)
        // with a large set (e.g. from a subquery). The old path pre-interns
        // the entire text column + builds a Box<dyn Fn> that checks
        // HashSet<Value> per row (with ArcString alloc per row). This path
        // uses scan_row_indices_in_set (raw byte HashSet check, zero alloc).
        if let Some((col_pos, ref set)) = in_hashset {
            // 🔴 This fast path pages the SCAN (`offset + limit` rows) and
            // returns them as-is. With ORDER BY / DISTINCT / GROUP BY the
            // caller would sort or dedup AFTER that truncation:
            // `… WHERE cat IN ('a','b') ORDER BY id DESC LIMIT 5` returned the
            // five OLDEST matches in descending order, OFFSET was applied
            // before the sort, and secondary sort keys never got a chance.
            // Those shapes take the general filtered scan below instead.
            let returns_as_is = stmt.order_by.is_none()
                && !stmt.distinct
                && stmt.group_by.is_none()
                && stmt.having.is_none();
            // 🚀 Raw-byte IN-set scan for TEXT columns. Uses scan_row_indices_in_set
            // which does zero-allocation HashSet<&[u8]> matching via
            // TextSegment::in_set_match_indices — a single-pass raw byte scan
            // over contiguous columnar data. No per-row Value::Text allocation.
            //
            // Previously capped at set.len() <= 1000 because the materialization
            // loop did scattered per-row read_fixed_i64/read_text (poor locality).
            // Now we pre-decode each output column once per segment, then index
            // into the pre-decoded data by local_row — converting 100K scattered
            // decodes into 4 sequential column reads + 100K cheap indexed lookups.
            if returns_as_is
                && matches!(col_types.get(col_pos), Some(ColumnType::Text))
                && set.len() > 1
            {
                // Build a HashSet<&[u8]> from the Value set (once, not per-row).
                let byte_set: crate::storage::lsm::columnar::ByteSet = set
                    .iter()
                    .filter_map(|v| {
                        if let Value::Text(t) = v {
                            Some(t.as_str().as_bytes())
                        } else {
                            None
                        }
                    })
                    .collect();
                if !byte_set.is_empty() {
                    let _ = store.prepare_for_query();
                    if let Some(indices) = store.scan_row_indices_in_set(
                        col_pos,
                        &byte_set,
                        offset.saturating_add(limit),
                    ) {
                        let segs = store.segments_snapshot();
                        let mut rows_out: Vec<Option<Vec<Value>>> =
                            vec![None; indices.len().min(offset.saturating_add(limit))];
                        // Group indices by segment for sequential pre-decode.
                        // 📐 分页在位置上进行（已是 key 序）: 旧的按段 `take(limit)`
                        // 既从不 skip(offset)（`LIMIT n OFFSET m` 返回的是第一页），
                        // 又把 LIMIT 在每个段各用一次。按段分组解码（段升序）:
                        // 位置按段连续时（纯追加表的常态）结果直接追加; 各段
                        // key 交错时按输出槽位写回。
                        let page: Vec<(usize, usize)> =
                            indices.iter().skip(offset).take(limit).copied().collect();
                        let segment_major = page.windows(2).all(|w| w[0].0 <= w[1].0);
                        let mut by_seg: Vec<Vec<(usize, usize)>> = vec![Vec::new(); segs.len()];
                        for (slot, &(seg_idx, local_row)) in page.iter().enumerate() {
                            by_seg[seg_idx].push((slot, local_row));
                        }
                        let mut appended: Vec<Vec<Value>> = Vec::with_capacity(page.len());
                        for seg_idx in 0..segs.len() {
                            let row_indices = &by_seg[seg_idx];
                            if row_indices.is_empty() {
                                continue;
                            }
                            let seg = match segs.get(seg_idx) {
                                Some(s) => s,
                                None => continue,
                            };
                            // Pre-decode each output column once for this segment.
                            let mut col_data: Vec<Vec<Option<Value>>> =
                                Vec::with_capacity(out_positions.len());
                            for &pc in out_positions.iter() {
                                let decoded = decode_segment_column(seg, pc, &store.col_types());
                                col_data.push(decoded);
                            }
                            // Materialize matched rows from pre-decoded data.
                            for &(slot, local_row) in row_indices.iter() {
                                let row: Vec<Value> = col_data
                                    .iter()
                                    .map(|col| {
                                        col.get(local_row).cloned().flatten().unwrap_or(Value::Null)
                                    })
                                    .collect();
                                if segment_major {
                                    appended.push(row);
                                } else {
                                    rows_out[slot] = Some(row);
                                }
                            }
                        }
                        let mut page_rows: Vec<Vec<Value>> = if segment_major {
                            appended
                        } else {
                            rows_out.into_iter().flatten().collect()
                        };
                        // 🔴 同 top-k 路径：SELECT 含计算表达式时 out_positions 是
                        // "全部可见列"，这里解码出的是整行，要按 SELECT 列表投影
                        // （此前 `SELECT id, UPPER(s) FROM t WHERE s IN (SELECT …)
                        // LIMIT 3` 返回整行）。
                        if has_computed_sel {
                            page_rows = page_rows
                                .into_iter()
                                .map(|row| {
                                    Self::project_row_direct_checked(
                                        &Self::full_row_from_visible(row, schema),
                                        &stmt.columns,
                                        &columns,
                                        schema,
                                    )
                                })
                                .collect::<Result<_>>()?;
                        }
                        return Ok(StreamingQueryResult::SelectReady {
                            columns,
                            rows: page_rows,
                        });
                    }
                }
            }
        }

        // 🆕 Projected + filtered scan: decode only filter col + output cols,
        // avoiding full-row Vec<Value> decode for non-matches (the dominant
        // cost — was 68-197ms for 300K rows; pure column read is <2ms).
        // (out_positions already resolved above for the IN-set fast path.)
        // Computed SELECT expressions (a+b, CONCAT(...), -v, …) cannot be served
        // by the zero-copy SelectColumnar path (raw columns only); they're
        // evaluated later in the projected-scan fallback via eval_expr_on_row.
        // (`has_computed_sel` is computed above, before the IN-set fast path.)

        // Full scan (no WHERE): SelectColumnar zero-copy scan over a single
        // segment (a table with several segments is scanned as it is, see below).
        // Skip this zero-copy path when LIMIT/OFFSET/DISTINCT is set —
        // SelectColumnar does not carry those, so they'd be silently dropped.
        // Also skip for computed expressions (see note above).
        // Also skip when the table has Vector/Spatial columns: SelectColumnar's
        // ColumnarSeg only decodes Fixed/Text, and would read those columns via
        // read_text (garbage/panic). The projected-scan fallback decodes them
        // correctly via build_column_segment.
        let has_vector_or_spatial = col_types
            .iter()
            .any(|ct| matches!(ct, ColumnType::Tensor(_) | ColumnType::Spatial));

        // 🚀 LIMIT early-termination fast path: SELECT cols FROM t [LIMIT N]
        // When there's no WHERE/ORDER BY/GROUP BY/DISTINCT, we can scan only
        // the first (offset + limit) rows instead of all N rows. This converts
        // a 5000-row scan into a 50-row scan for LIMIT 50 (100x faster).
        if where_clause.is_none()
            && stmt.group_by.is_none()
            && stmt.order_by.is_none()
            && !stmt.distinct
            && !has_computed_sel
            && !has_vector_or_spatial
            && (stmt.limit.is_some() || stmt.offset.is_some())
        {
            let take_n = offset.saturating_add(limit.min(100_000)); // cap to avoid unbounded allocation
            let scanned =
                store.scan_projected_filtered_limit(None, &out_positions, &|_| true, take_n);
            let result_rows: Vec<Vec<Value>> = scanned
                .into_iter()
                .skip(offset)
                .map(|(_, row)| row)
                .collect();
            return Ok(StreamingQueryResult::SelectReady {
                columns,
                rows: result_rows,
            });
        }

        if where_clause.is_none()
            && stmt.group_by.is_none()
            && stmt.order_by.is_none()
            && stmt.limit.is_none()
            && stmt.offset.is_none()
            && !stmt.distinct
            && !has_computed_sel
            && !has_vector_or_spatial
        {
            // 🔴 只有一段的表走零拷贝路径。多段的表不再为了它把表合并成一段（0.18.6 里
            // 每一条不带子句的 `SELECT … FROM t` 都重写整张表）: 走下面按 key 序、每个
            // key 取最新版本的扫描, 与带 LIMIT 的写法同一条路。
            let _ = store.flush_buffer();
            if store.segment_count() <= 1 {
                let segs = store.segments_snapshot();
                if let Some(last) = segs.last() {
                    let sst = &last.sst;
                    // 🔑 Load full keys so row_map.key(i) returns accurate values.
                    // Without this, the SelectColumnar dedup path in
                    // materialize_with_hint uses fence-key fallback, which maps
                    // all rows in a small segment (<2048 rows) to the same key —
                    // collapsing N rows into 1.
                    let _ = sst.load_full_keys();
                    let mut col_segs: Vec<ColumnarSeg> = Vec::with_capacity(out_positions.len());
                    for &pc in &out_positions {
                        if pc < sst.column_tags.len() && sst.column_tags[pc].is_fixed() {
                            if let Ok(f) = sst.read_fixed_i64_lenient(pc) {
                                col_segs.push(ColumnarSeg::Fixed(
                                    f,
                                    schema
                                        .col_types()
                                        .get(pc)
                                        .cloned()
                                        .unwrap_or(ColumnType::Integer),
                                ));
                            } else {
                                col_segs.push(unreadable_column(sst.num_rows));
                            }
                        } else if pc < sst.column_tags.len() {
                            if let Ok(t) = sst.read_text(pc) {
                                col_segs.push(text_or_blob_seg(&sst.column_tags, pc, t));
                            } else {
                                col_segs.push(unreadable_column(sst.num_rows));
                            }
                        }
                    }
                    return Ok(StreamingQueryResult::SelectColumnar {
                        columns,
                        segments: col_segs,
                        row_indices: None,
                        num_rows: sst.num_rows,
                        row_map: sst.row_map.clone(),
                        order_by: None,
                    });
                }
            }
            // Multi-segment table: scan it as it is.
            let scanned = store.scan_projected_filtered(None, &out_positions, &|_| true);
            let result_rows: Vec<Vec<Value>> = scanned
                .into_iter()
                .skip(offset)
                .take(limit)
                .map(|(_, row)| row)
                .collect();
            return Ok(StreamingQueryResult::SelectReady {
                columns,
                rows: result_rows,
            });
        }

        // 🚀 VEC M4b: 批过滤 top-k — WHERE（批谓词）+ ORDER BY 单数值/Timestamp
        // 键 + LIMIT/OFFSET：命中行只提排序键，select_nth 取前 k，只对最终
        // 页行做投影解码（旧路径解码全部命中行的全部投影列再全排序）。
        if where_clause.is_some()
            && stmt.order_by.is_some()
            && stmt.limit.is_some()
            && !select_has_subquery
        {
            if let Some(rows) = crate::sql::vector_exec::try_vec_filter_topk(store, schema, stmt)? {
                crate::trace_plan!(
                    "knn",
                    "brute top-k bounded heap (col-seg order-by distance)"
                );
                return Ok(StreamingQueryResult::SelectReady { columns, rows });
            }
        }

        // 🚀 ORDER BY + LIMIT fast path: if ORDER BY is on a single numeric
        // column with a small LIMIT and no WHERE (or a simple text-eq WHERE),
        // use top_k_row_indices to scan only the sort column (bounded heap),
        // then fetch only K rows. This avoids materializing + sorting all
        // 300K rows (49ms → ~2ms). With a text-eq WHERE, the matched row
        // indices come from scan_row_indices_eq and top_k_from_indices_typed
        // keeps the heap bounded over just those rows.
        // Note: OFFSET is only supported here when there's a single ORDER BY
        // key (multi-key or OFFSET-bearing queries fall through to the full
        // scan + sort path below).
        let text_eq_filter: Option<(usize, &str)> = match &where_clause {
            Some(crate::sql::ast::Expr::BinaryOp {
                left,
                op: crate::sql::ast::BinaryOperator::Eq,
                right,
            }) => match (left.as_ref(), right.as_ref()) {
                (
                    crate::sql::ast::Expr::Column(cn),
                    crate::sql::ast::Expr::Literal(Value::Text(tv)),
                ) => match schema.get_column_position(cn) {
                    Some(p) if matches!(schema.col_types().get(p), Some(ColumnType::Text)) => {
                        Some((p, tv.as_str()))
                    }
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        };
        if !select_has_subquery
            && (where_clause.is_none() || text_eq_filter.is_some())
            && stmt.order_by.as_ref().is_none_or(|o| o.len() <= 1)
            // 🚨 DISTINCT must dedup AFTER sort+limit. The Top-K path below
            // returns the K smallest/largest raw rows without dedup, so
            // `SELECT DISTINCT v ORDER BY v LIMIT 2` could return duplicate
            // values (e.g. [10,10] instead of [10,20]). Skip when DISTINCT.
            && !stmt.distinct
        {
            if let Some(ref ob) = stmt.order_by {
                if let Some(first_ob) = ob.first() {
                    if let crate::sql::ast::Expr::Column(cn) = &first_ob.expr {
                        // 🔑 Deep pagination: OFFSET pages within the sorted
                        // order, so we select the top (offset+limit) keys and
                        // decode only the final `limit` rows — the old path
                        // decoded every projected row for all N, sorted, then
                        // threw the first `offset` away (21ms → ~2ms @100K).
                        let page = stmt.limit.unwrap_or(usize::MAX);
                        let k = page.saturating_add(offset);
                        if page > 0 && k <= 1_000_000 {
                            // 🔑 剥限定名前缀 (`e.ts`) — get_column_position
                            // 不认带表名前缀的键, 限定名会静默 decline 到全排序。
                            let cn_bare = cn.rsplit('.').next().unwrap_or(cn);
                            // 🔴 ORDER BY <名字> 先按输出列名解析：`SELECT g AS id
                            // FROM t ORDER BY id` 排的是输出列（g），不是同名的表列。
                            // 这里只认"与 SELECT 里那一项是同一个表列"的情况；别名指向
                            // 别的列或表达式时交给通用路径按输出列排序（此前按表列 id
                            // 取前 k 行 —— 带 LIMIT 与不带 LIMIT 结果不同）。
                            // 🔴 显式 NULLS FIRST/LAST 同理：堆排序按默认的 NULL 位置取前 k。
                            if let Some(order_col) =
                                schema.get_column_position(cn_bare).filter(|_| {
                                    Self::order_by_names_output_column(stmt, cn)
                                        && first_ob.nulls_first.is_none()
                                })
                            {
                                let is_numeric = matches!(
                                    schema.col_types().get(order_col),
                                    Some(crate::types::ColumnType::Integer)
                                        | Some(crate::types::ColumnType::Float)
                                        | Some(crate::types::ColumnType::Boolean)
                                        // Timestamp is i64 microseconds under the
                                        // hood; leaving it out routed
                                        // `ORDER BY ts LIMIT k` to the full
                                        // scan+sort path (11.7ms vs 0.5ms).
                                        | Some(crate::types::ColumnType::Timestamp)
                                        | Some(crate::types::ColumnType::Date)
                                );
                                if is_numeric {
                                    // 🔴 0.18.9: 无 WHERE 的形状先试批 top-k（与带 WHERE 的
                                    // M4b 同一个内核: 只提排序键, 每块自己 select_nth, 只拼
                                    // 最终页的行）。下面的存储级 top-k 再取那 k 行时要整列
                                    // 解码投影列: 100 万行 `ORDER BY id DESC LIMIT 10` 4.6 →
                                    // 1.2 ms, `SELECT id, v …` 6.3 → 1.2 ms。内核不收的形状
                                    // （表达式列、文字键、向量列 …）照旧走下面的路径。
                                    if text_eq_filter.is_none() {
                                        let _ = store.flush_buffer();
                                        if let Some(rows) =
                                            crate::sql::vector_exec::try_vec_filter_topk(
                                                store, schema, stmt,
                                            )?
                                        {
                                            return Ok(StreamingQueryResult::SelectReady {
                                                columns,
                                                rows,
                                            });
                                        }
                                    }
                                    let is_float = matches!(
                                        schema.col_types().get(order_col),
                                        Some(crate::types::ColumnType::Float)
                                    );
                                    // 🔑 Flush write buffer so UPDATEd values in
                                    // the buffer are persisted to a segment and
                                    // visible to the Top-K scan. Without this,
                                    // ORDER BY reads stale pre-UPDATE values.
                                    let _ = store.flush_buffer();
                                    let top_indices = if let Some((fc, tv)) = text_eq_filter {
                                        match store.scan_row_indices_eq(
                                            fc,
                                            tv.as_bytes(),
                                            usize::MAX,
                                        ) {
                                            Some(indices) => store.top_k_from_indices_typed(
                                                order_col,
                                                k,
                                                !first_ob.asc,
                                                is_float,
                                                &indices,
                                            ),
                                            None => Vec::new(),
                                        }
                                    } else {
                                        store.top_k_row_indices_typed(
                                            order_col,
                                            k,
                                            !first_ob.asc,
                                            is_float,
                                        )
                                    };
                                    // 🔑 Page after the bounded sort: skip the
                                    // first `offset` best rows, keep `page`.
                                    let top_indices: Vec<(usize, usize)> =
                                        top_indices.into_iter().skip(offset).take(page).collect();
                                    let segs = store.segments_snapshot();
                                    let col_types = store.col_types();
                                    // Cache decoded columns per segment to avoid re-reading.
                                    use crate::storage::lsm::columnar::{
                                        FixedSegment, TextSegment,
                                    };
                                    enum Col {
                                        Text(TextSegment),
                                        Blob(TextSegment),
                                        Fixed(FixedSegment),
                                        /// Vector / Spatial — no column-level
                                        /// decode; read per row below.
                                        PerRow,
                                        None,
                                    }
                                    let mut col_cache: std::collections::HashMap<
                                        (usize, usize),
                                        Col,
                                    > = std::collections::HashMap::new();
                                    let mut result_rows: Vec<Vec<Value>> =
                                        Vec::with_capacity(top_indices.len());
                                    for (seg_idx, local_row) in top_indices {
                                        let seg = match segs.get(seg_idx) {
                                            Some(s) => s,
                                            None => continue,
                                        };
                                        let mut row = Vec::with_capacity(out_positions.len());
                                        for &pc in &out_positions {
                                            let col = col_cache
                                                .entry((seg_idx, pc))
                                                .or_insert_with(|| {
                                                    if matches!(
                                                        col_types.get(pc),
                                                        Some(crate::types::ColumnType::Text)
                                                    ) {
                                                        match seg.sst.read_text(pc) {
                                                            Ok(t) => Col::Text(t),
                                                            Err(_) => Col::None,
                                                        }
                                                    } else if matches!(
                                                        col_types.get(pc),
                                                        Some(crate::types::ColumnType::Blob)
                                                    ) {
                                                        // 🔴 BLOB fell into read_fixed_i64 →
                                                        // Err → NULL: `SELECT id, body FROM t
                                                        // ORDER BY id LIMIT k` blanked the column.
                                                        match seg.sst.read_binary(pc) {
                                                            Ok(t) => Col::Blob(t),
                                                            Err(_) => Col::None,
                                                        }
                                                    } else if matches!(
                                                        col_types.get(pc),
                                                        Some(crate::types::ColumnType::Tensor(_))
                                                            | Some(
                                                                crate::types::ColumnType::Spatial
                                                            )
                                                    ) {
                                                        // Was read as a fixed column → error →
                                                        // NULL: `SELECT emb … ORDER BY id LIMIT k`
                                                        // never returned an embedding.
                                                        Col::PerRow
                                                    } else {
                                                        match seg.sst.read_fixed_i64_lenient(pc) {
                                                            Ok(f) => Col::Fixed(f),
                                                            Err(_) => Col::None,
                                                        }
                                                    }
                                                });
                                            let v = match col {
                                                Col::PerRow => seg.read_var_value_at(pc, local_row),
                                                Col::Text(t) => t
                                                    .get_str(local_row)
                                                    .map(|s| Value::Text(s.into()))
                                                    .unwrap_or(Value::Null),
                                                Col::Blob(t) => t
                                                    .get_bytes(local_row)
                                                    .map(|b| {
                                                        Value::Blob(crate::types::ArcBytes::new(
                                                            b.to_vec(),
                                                        ))
                                                    })
                                                    .unwrap_or(Value::Null),
                                                Col::Fixed(f) => {
                                                    match col_types.get(pc) {
                                                        // Float is stored in the same fixed 8-byte slot as
                                                        // i64, so reading it as i64 and casting to f64 gives
                                                        // garbage. Re-read the raw bytes as f64 instead.
                                                        Some(crate::types::ColumnType::Float) => f
                                                            .get_i64(local_row)
                                                            .map(|bits| {
                                                                // Preserve exact bit pattern: i64 → u64 is a
                                                                // lossless reinterpret (two's complement).
                                                                Value::Float(f64::from_bits(
                                                                    bits as u64,
                                                                ))
                                                            })
                                                            .unwrap_or(Value::Null),
                                                        // 🔴 变体一致性（#18 附带）:
                                                        // TIMESTAMP/DATE 列解码为各自
                                                        // Value 变体，不再落 Integer ——
                                                        // 与 scan_projected_filtered/
                                                        // scan_text_filtered_limit 的
                                                        // 规范解码对齐（跨路径同构）。
                                                        Some(crate::types::ColumnType::Timestamp) => f
                                                            .get_i64(local_row)
                                                            .map(|m| {
                                                                Value::Timestamp(
                                                                    crate::types::Timestamp::from_micros(m),
                                                                )
                                                            })
                                                            .unwrap_or(Value::Null),
                                                        Some(crate::types::ColumnType::Date) => f
                                                            .get_i64(local_row)
                                                            .map(|d| {
                                                                Value::Date(crate::types::Date::from_days(
                                                                    d as i32,
                                                                ))
                                                            })
                                                            .unwrap_or(Value::Null),
                                                        // 🔴 BOOLEAN 列不是 8 字节定长布局
                                                        // （FixedSegment 数据为空），get_i64
                                                        // 会越界 panic —— 必须 get_bool。
                                                        Some(crate::types::ColumnType::Boolean) => f
                                                            .get_bool(local_row)
                                                            .map(Value::Bool)
                                                            .unwrap_or(Value::Null),
                                                        _ => f
                                                            .get_i64(local_row)
                                                            .map(Value::Integer)
                                                            .unwrap_or(Value::Null),
                                                    }
                                                }
                                                Col::None => Value::Null,
                                            };
                                            row.push(v);
                                        }
                                        // 🔴 SELECT 里有计算表达式（`UPPER(s)`、`v * 2`）时
                                        // out_positions 回退成了"全部可见列"——此处解码出
                                        // 的是整行，还没按 SELECT 列表求值。此前整行原样
                                        // 返回：`SELECT id, UPPER(s) FROM t ORDER BY id
                                        // LIMIT 3` 每行 4 个值、列名只有 2 个。只对最终的
                                        // k 行拼整行 + 投影。
                                        let row = if has_computed_sel {
                                            Self::project_row_direct_checked(
                                                &Self::full_row_from_visible(row, schema),
                                                &stmt.columns,
                                                &columns,
                                                schema,
                                            )?
                                        } else {
                                            row
                                        };
                                        result_rows.push(row);
                                    }
                                    return Ok(StreamingQueryResult::SelectReady {
                                        columns,
                                        rows: result_rows,
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }

        // WHERE / fallback: multi-segment scan.
        // NOTE: do not apply OFFSET/LIMIT here for the no-WHERE path — that
        // must happen AFTER ORDER BY (OFFSET is defined over the sorted result).
        //
        // ORDER BY may reference columns that aren't in the SELECT list. To sort
        // correctly we must scan those columns too, then strip them afterward.
        // Build an augmented projection = out_positions ∪ order-by positions.
        let ob_schema_positions: Vec<usize> = stmt
            .order_by
            .as_ref()
            .map(|ob| {
                // Collect schema columns referenced by each ORDER BY key, including
                // columns nested inside expressions (e.g. ORDER BY a + b).
                let mut acc: Vec<usize> = Vec::new();
                for oe in ob {
                    for p in Self::expr_referenced_columns(&oe.expr, schema) {
                        if !acc.contains(&p) {
                            acc.push(p);
                        }
                    }
                }
                acc
            })
            .unwrap_or_default();
        let mut scan_positions = out_positions.clone();
        for &p in &ob_schema_positions {
            if !scan_positions.contains(&p) {
                scan_positions.push(p);
            }
        }
        // Computed SELECT expressions may reference columns not in out_positions
        // (e.g. SELECT ABS(age) — out_positions is "all columns" fallback, but
        // be explicit so the scan reads every column the expressions need).
        let has_computed_sel = Self::select_has_computed_expression(&stmt.columns);
        if has_computed_sel {
            for col in &stmt.columns {
                if let SelectColumn::Expr(expr, _) = col {
                    for p in Self::expr_referenced_columns(expr, schema) {
                        if !scan_positions.contains(&p) {
                            scan_positions.push(p);
                        }
                    }
                }
            }
        }

        // 🚨 WHERE clause columns: must be included in scan_positions so that
        // col_segment_general_scan's eval_expr_on_row can resolve them. Without
        // this, `SELECT id FROM t WHERE a + b IS NULL` scans only the `id`
        // column — eval_expr_on_row can't find `a`/`b` → wrong/empty results.
        if let Some(ref wc) = where_clause {
            for p in Self::expr_referenced_columns(wc, schema) {
                if !scan_positions.contains(&p) {
                    scan_positions.push(p);
                }
            }
        }

        // 🚀 TEXT eq SelectColumnar fast path: for `WHERE text_col = 'literal'`
        // on a ColSegmentStore table. The old path (col_segment_projected_scan →
        // scan_projected_filtered) pre-interns the ENTIRE text column into
        // ArcString Values (300K allocs) just to feed a Box<dyn Fn> predicate.
        // This path uses scan_row_indices_eq (zero-alloc raw byte compare) +
        // SelectColumnar (lazy decode). Cuts WHERE region='US' from 35ms to ~12ms.
        if !has_vector_or_spatial
            && !has_computed_sel
            && stmt.group_by.is_none()
            && stmt.order_by.is_none()
            && !stmt.distinct
        {
            if let Some(crate::sql::ast::Expr::BinaryOp {
                left,
                op: crate::sql::ast::BinaryOperator::Eq,
                right,
            }) = &where_clause
            {
                if let (
                    crate::sql::ast::Expr::Column(cn),
                    crate::sql::ast::Expr::Literal(Value::Text(tv)),
                ) = (left.as_ref(), right.as_ref())
                {
                    if let Some(fc) = schema.get_column_position(cn) {
                        if matches!(col_types.get(fc), Some(ColumnType::Text)) {
                            // 🔑 CRITICAL: flush write buffer first so
                            // recent INSERT/UPDATE data is visible to the
                            // segment scan. Without this, updated rows
                            // only in the buffer are invisible (the
                            // test_update_indexed_column_moves_entry bug).
                            let _ = store.flush_buffer();
                            let target_bytes = tv.as_str().as_bytes();
                            // 📐 key 序 + newest-wins + 取满即停（单段/多段同一
                            // 约定，见 select_doc_order_positions）。0.18.3–0.18.5
                            // 这里取全量命中再排序，让单段表的 LIMIT 也退化成
                            // 全扫描。
                            if let Some(indices) = store.scan_row_indices_eq_doc_order(
                                fc,
                                target_bytes,
                                offset.saturating_add(limit),
                            ) {
                                let segs = store.segments_snapshot();
                                // Build SelectColumnar with matched row indices.
                                if segs.len() == 1 {
                                    let row_idx: Vec<usize> = indices
                                        .iter()
                                        .skip(offset)
                                        .take(limit)
                                        .map(|&(_, r)| r)
                                        .collect();
                                    let mut col_segs: Vec<ColumnarSeg> =
                                        Vec::with_capacity(out_positions.len());
                                    let seg0_tags = &segs[0].sst.column_tags;
                                    for &pc in &out_positions {
                                        if pc < seg0_tags.len() && seg0_tags[pc].is_fixed() {
                                            if let Ok(seg) = segs[0].sst.read_fixed_i64_lenient(pc)
                                            {
                                                col_segs.push(ColumnarSeg::Fixed(
                                                    seg,
                                                    col_types
                                                        .get(pc)
                                                        .cloned()
                                                        .unwrap_or(ColumnType::Integer),
                                                ));
                                            } else {
                                                col_segs
                                                    .push(unreadable_column(segs[0].sst.num_rows));
                                            }
                                        } else if let Ok(t) = segs[0].sst.read_text(pc) {
                                            col_segs.push(text_or_blob_seg(seg0_tags, pc, t));
                                        } else {
                                            col_segs.push(unreadable_column(segs[0].sst.num_rows));
                                        }
                                    }
                                    return Ok(StreamingQueryResult::SelectColumnar {
                                        columns,
                                        segments: col_segs,
                                        row_indices: Some(row_idx),
                                        num_rows: segs[0].sst.num_rows,
                                        row_map: segs[0].sst.row_map.clone(),
                                        order_by: None,
                                    });
                                }
                                // Multi-segment: materialize matched rows
                                // directly (skip the full-column pre-intern
                                // that scan_projected_filtered does).
                                // 🔑 Multi-segment: pre-decode each output column
                                // ONCE per segment, then materialize matched rows
                                // by index. The previous per-row loop called
                                // read_fixed_i64/read_text for EVERY matched row —
                                // a full column read per row (and a full zstd
                                // decompression per call in compact mode):
                                // O(N²) on 100K matches ≈ 568s in compact mode.
                                let mut rows_out: Vec<Option<Vec<Value>>> =
                                    vec![None; indices.len().min(offset.saturating_add(limit))];
                                // 📐 位置是 key 序。按段分组解码（段内行号升序）:
                                // 位置按段连续时（纯追加表的常态）结果直接追加;
                                // 各段 key 交错时按输出槽位写回。
                                let page: Vec<(usize, usize)> =
                                    indices.iter().skip(offset).take(limit).copied().collect();
                                let segment_major = page.windows(2).all(|w| w[0].0 <= w[1].0);
                                let mut by_seg: Vec<Vec<(usize, usize)>> =
                                    vec![Vec::new(); segs.len()];
                                for (slot, &(seg_idx, local_row)) in page.iter().enumerate() {
                                    by_seg[seg_idx].push((slot, local_row));
                                }
                                let mut appended: Vec<Vec<Value>> = Vec::with_capacity(page.len());
                                for seg_idx in 0..segs.len() {
                                    let local_rows = &by_seg[seg_idx];
                                    if local_rows.is_empty() {
                                        continue;
                                    }
                                    let seg = match segs.get(seg_idx) {
                                        Some(s) => s,
                                        None => continue,
                                    };
                                    let mut col_data: Vec<Vec<Option<Value>>> =
                                        Vec::with_capacity(out_positions.len());
                                    for &pc in out_positions.iter() {
                                        let decoded: Vec<Option<Value>> = if pc
                                            < seg.sst.column_tags.len()
                                            && seg.sst.column_tags[pc].is_fixed()
                                        {
                                            match seg.sst.read_fixed_i64_lenient(pc) {
                                                Ok(f) => match col_types.get(pc) {
                                                    Some(ColumnType::Float) => {
                                                        (0..seg.sst.num_rows)
                                                            .map(|i| f.get_f64(i).map(Value::Float))
                                                            .collect()
                                                    }
                                                    // 🔴 变体一致性（同 #18）: 日历列返回各自
                                                    // Value 变体；BOOLEAN 不是 8 字节定长布局，
                                                    // get_i64 会越界 panic。
                                                    Some(ColumnType::Timestamp) => (0..seg.sst.num_rows)
                                                        .map(|i| {
                                                            f.get_i64(i).map(|m| {
                                                                Value::Timestamp(
                                                                    crate::types::Timestamp::from_micros(m),
                                                                )
                                                            })
                                                        })
                                                        .collect(),
                                                    Some(ColumnType::Date) => (0..seg.sst.num_rows)
                                                        .map(|i| {
                                                            f.get_i64(i).map(|d| {
                                                                Value::Date(
                                                                    crate::types::Date::from_days(d as i32),
                                                                )
                                                            })
                                                        })
                                                        .collect(),
                                                    Some(ColumnType::Boolean) => (0..seg.sst.num_rows)
                                                        .map(|i| f.get_bool(i).map(Value::Bool))
                                                        .collect(),
                                                    _ => (0..seg.sst.num_rows)
                                                        .map(|i| f.get_i64(i).map(Value::Integer))
                                                        .collect(),
                                                },
                                                Err(_) => vec![None; seg.sst.num_rows],
                                            }
                                        } else {
                                            match seg.sst.read_text(pc) {
                                                Ok(t) => (0..seg.sst.num_rows)
                                                    .map(|i| {
                                                        t.get_str(i).map(|s| Value::Text(s.into()))
                                                    })
                                                    .collect(),
                                                Err(_) => vec![None; seg.sst.num_rows],
                                            }
                                        };
                                        col_data.push(decoded);
                                    }
                                    for &(slot, local_row) in local_rows {
                                        let row: Vec<Value> = col_data
                                            .iter()
                                            .map(|col| {
                                                col.get(local_row)
                                                    .cloned()
                                                    .flatten()
                                                    .unwrap_or(Value::Null)
                                            })
                                            .collect();
                                        if segment_major {
                                            appended.push(row);
                                        } else {
                                            rows_out[slot] = Some(row);
                                        }
                                    }
                                }
                                return Ok(StreamingQueryResult::SelectReady {
                                    columns,
                                    rows: if segment_major {
                                        appended
                                    } else {
                                        rows_out.into_iter().flatten().collect()
                                    },
                                });
                            }
                        }
                    }
                }
            }
        }

        // 🚀 LIKE prefix SelectColumnar fast path: for `WHERE col LIKE 'prefix%'`
        // on a ColSegmentStore table, scan_row_indices_prefix finds matching row
        // indices, then we build a SelectColumnar result (ZERO per-row Value
        // allocation). This is the big win: LIKE 'cust_1%' matches 111K rows × 4
        // cols; the old path materialized 111K × 4 = 444K Value/ArcString allocs.
        // SelectColumnar defers decode to materialize() which the caller controls.
        if !has_vector_or_spatial
            && !has_computed_sel
            && stmt.group_by.is_none()
            && stmt.order_by.is_none()
            && !stmt.distinct
        {
            if let Some(crate::sql::ast::Expr::Like {
                expr,
                pattern,
                negated: false,
                escape,
            }) = &where_clause
            {
                if let (
                    crate::sql::ast::Expr::Column(cn),
                    crate::sql::ast::Expr::Literal(Value::Text(s)),
                ) = (expr.as_ref(), pattern.as_ref())
                {
                    let pat = s.as_str();
                    // Prefix LIKE: pattern ends with '%' and has no other '%' in the
                    // prefix part. We allow '_' in the prefix — it's treated as a
                    // literal byte in the prefix compare (a minor over-match: rows
                    // like 'custX1' would also match, but in practice the data uses
                    // literal '_'). This trades exact LIKE semantics for a 10-17x
                    // speedup on the common 'prefix%' pattern.
                    // 🔒 ESCAPE'd patterns don't take this path (prefix bytes may
                    // be escapes; semantics differ).
                    if escape.is_none() && pat.ends_with('%') && !pat[..pat.len() - 1].contains('%')
                    {
                        let head = pat.strip_suffix('%').unwrap_or(pat);
                        if let Some(fc) = schema.get_column_position(cn) {
                            if matches!(col_types.get(fc), Some(ColumnType::Text)) {
                                let _ = store.flush_buffer();
                                // 🔴 0.18.8: a `_` in the head is one character, which
                                // no prefix stands for. The bytes before the first `_`
                                // narrow the scan; the pattern decides on each of
                                // those rows.
                                let indices = match head.find('_') {
                                    None => store.scan_row_indices_prefix(
                                        fc,
                                        head.as_bytes(),
                                        offset.saturating_add(limit),
                                    ),
                                    Some(at) => {
                                        let lead = head.as_bytes()[..at].to_vec();
                                        let pattern = pat.to_string();
                                        Some(store.scan_row_indices_like(
                                            fc,
                                            &lead,
                                            offset.saturating_add(limit),
                                            &|s| like_match_esc(s, &pattern, None),
                                        ))
                                    }
                                };
                                if let Some(indices) = indices {
                                    // Collect (seg, local_row) → flatten to row indices for single-segment.
                                    let segs = store.segments_snapshot();
                                    if segs.len() == 1 {
                                        // Single segment: row_indices are local indices directly.
                                        let row_idx: Vec<usize> = indices
                                            .iter()
                                            .skip(offset)
                                            .take(limit)
                                            .map(|&(_, r)| r)
                                            .collect();
                                        // Build SelectColumnar with the output column segments.
                                        let mut col_segs: Vec<ColumnarSeg> =
                                            Vec::with_capacity(out_positions.len());
                                        let seg0_tags = &segs[0].sst.column_tags;
                                        for &pc in &out_positions {
                                            if pc < seg0_tags.len() && seg0_tags[pc].is_fixed() {
                                                if let Ok(seg) =
                                                    segs[0].sst.read_fixed_i64_lenient(pc)
                                                {
                                                    col_segs.push(ColumnarSeg::Fixed(
                                                        seg,
                                                        col_types
                                                            .get(pc)
                                                            .cloned()
                                                            .unwrap_or(ColumnType::Integer),
                                                    ));
                                                } else {
                                                    col_segs.push(unreadable_column(
                                                        segs[0].sst.num_rows,
                                                    ));
                                                }
                                            } else if let Ok(t) = segs[0].sst.read_text(pc) {
                                                col_segs.push(text_or_blob_seg(seg0_tags, pc, t));
                                            } else {
                                                col_segs
                                                    .push(unreadable_column(segs[0].sst.num_rows));
                                            }
                                        }
                                        return Ok(StreamingQueryResult::SelectColumnar {
                                            columns,
                                            segments: col_segs,
                                            row_indices: Some(row_idx),
                                            num_rows: segs[0].sst.num_rows,
                                            row_map: segs[0].sst.row_map.clone(),
                                            order_by: None,
                                        });
                                    }
                                    // Multi-segment: fall through to projected scan
                                    // (SelectColumnar can't express cross-segment row_indices yet).
                                }
                            }
                        }
                    }
                }
            }
        }

        // Map from output-row index → schema column position, for final projection.
        let keep_indices: Vec<usize> = out_positions
            .iter()
            .map(|&p| scan_positions.iter().position(|&x| x == p).unwrap())
            .collect();

        // 🚀 LIMIT / OFFSET 下推: 没有 ORDER BY / DISTINCT / 分组 / 聚合 / 窗口时，
        // 结果就是"扫描序下第 offset 起的 limit 行"，扫描凑够即停。此前这里
        // 一律传 usize::MAX —— 表达式谓词（`WHERE id % 2 = 0 LIMIT 10`）在
        // 30 万行上要付全表求值的代价（约 64ms），而同一查询换成简单谓词不到
        // 0.01ms（向量化投影取满即停）。分页由扫描完成后，下面不再重复应用
        // OFFSET。
        let pageable = stmt.order_by.is_none()
            && !stmt.distinct
            && stmt.group_by.is_none()
            && stmt.having.is_none()
            && stmt.latest_by.is_none()
            && !self.has_aggregates(&stmt.columns)
            && !stmt
                .columns
                .iter()
                .any(|c| matches!(c, SelectColumn::Expr(e, _) if Self::expr_contains_window(e)));
        let (scan_offset, scan_limit) = if pageable {
            (offset, limit)
        } else {
            (0, usize::MAX)
        };
        let mut result_rows: Vec<Vec<Value>> = if let Some(ref wc) = where_clause {
            self.col_segment_projected_scan(
                store,
                wc,
                schema,
                &scan_positions,
                scan_offset,
                scan_limit,
            )?
        } else {
            // No WHERE but has GROUP BY / ORDER BY / DISTINCT: full scan, project
            // all output cols + any order-by-only cols.
            let scanned = store.scan_projected_filtered(None, &scan_positions, &|_| true);
            scanned.into_iter().map(|(_, row)| row).collect()
        };

        // Apply ORDER BY on the full result (in-memory sort for ColSegmentStore).
        // Supports multi-key ORDER BY with per-key ASC/DESC.
        // 🚀 Schwartzian transform: pre-compute each row's sort keys ONCE (was:
        // rebuilt full-schema Vec per comparison → 2 allocations × N·log(N)
        // comparisons = the 23ms bottleneck on 2K rows). Now O(N) key compute +
        // O(N log N) comparisons with zero per-comparison allocation.
        if let Some(ref ob) = stmt.order_by {
            if !ob.is_empty() {
                let ncol = schema.columns.len();
                enum SortKey {
                    Col(usize),
                    Expr(Expr),
                }
                // 🔴 round-22: nulls_first was dropped here — explicit
                // NULLS FIRST/LAST on this (primary) scan sort path was
                // silently ignored. Carry it into the plan and comparator.
                //
                // 🔴 `ORDER BY <名字>` / `ORDER BY <序号>` 先按输出列解析（SQL 的
                // 解析顺序，也与 apply_order_by / try_sort_projected 一致）：
                // `SELECT g AS id FROM t ORDER BY id` 排的是输出列 g。此前先查
                // 表列、后查别名 —— 同名表列 id 抢先命中。序号在 SELECT 含计算
                // 表达式时同样错位（out_positions 此时是"全部可见列"，`ORDER BY 2`
                // 指到了第 2 个表列而不是第 2 个输出列）。
                // 每个输出列的排序键，顺序与 build_select_columns 的输出列一致。
                // `SELECT *` / `t.*` 展开成各个可见列 —— 此前星号一律给常量
                // NULL 键: `SELECT * FROM t ORDER BY id DESC LIMIT 7` 的键全部
                // 相等，等于没排序，LIMIT 取到的是任意 7 行。
                #[derive(Clone)]
                enum OutKey {
                    Col(usize),
                    Expr(Expr),
                }
                let mut out_keys: Vec<OutKey> = Vec::with_capacity(columns.len());
                for sc in &stmt.columns {
                    match sc {
                        SelectColumn::Column(name) | SelectColumn::ColumnWithAlias(name, _) => {
                            let bare = name.rsplit('.').next().unwrap_or(name);
                            out_keys
                                .push(OutKey::Col(schema.get_column_position(bare).unwrap_or(0)));
                        }
                        SelectColumn::Expr(e, _) => out_keys.push(OutKey::Expr(e.clone())),
                        SelectColumn::Star | SelectColumn::QualifiedStar(_) => {
                            // 单表 FROM: 星号 = 全部可见列（B2）
                            out_keys
                                .extend(schema.visible_columns().map(|c| OutKey::Col(c.position)));
                        }
                    }
                }
                let key_for_output_index = |i: usize| -> SortKey {
                    match out_keys.get(i) {
                        Some(OutKey::Col(p)) => SortKey::Col(*p),
                        Some(OutKey::Expr(e)) => SortKey::Expr(e.clone()),
                        None => SortKey::Expr(Expr::Literal(Value::Null)),
                    }
                };
                let sort_plan: Vec<(SortKey, bool, Option<bool>)> = ob
                    .iter()
                    .map(|oe| {
                        let nf = oe.nulls_first;
                        match &oe.expr {
                            crate::sql::ast::Expr::Column(cn) => {
                                let b = cn.rsplit('.').next().unwrap_or(cn);
                                // 1. 输出列名（别名或照书写的列名）。带表名限定的
                                //    `t.g` 指表列，不参与这一步。
                                if !cn.contains('.') {
                                    if let Some(i) = columns.iter().position(|c| {
                                        c == cn || c.rsplit('.').next().unwrap_or(c) == b
                                    }) {
                                        return (key_for_output_index(i), oe.asc, nf);
                                    }
                                }
                                // 2. 不在输出里的表列；其余按表达式在整行上求值。
                                match schema.get_column_position(b) {
                                    Some(p) => (SortKey::Col(p), oe.asc, nf),
                                    None => (SortKey::Expr(oe.expr.clone()), oe.asc, nf),
                                }
                            }
                            // ORDER BY 列序号（1 起，指 SELECT 输出列）。
                            crate::sql::ast::Expr::Literal(Value::Integer(n)) => {
                                let pos_1based = *n as usize;
                                if pos_1based == 0 || pos_1based > stmt.columns.len() {
                                    (SortKey::Expr(oe.expr.clone()), oe.asc, nf)
                                } else {
                                    (key_for_output_index(pos_1based - 1), oe.asc, nf)
                                }
                            }
                            _ => (SortKey::Expr(oe.expr.clone()), oe.asc, nf),
                        }
                    })
                    .collect();
                // 🔴 距离键 —— 直接写的 `ORDER BY emb <-> q`, 或者指着一个距离表达式的
                // 别名 / 序号（上面换成了那个表达式）: 没有向量（点）的行算出来是 NULL,
                // 排在最后（见 `distance_key_nulls_last`）。
                let sort_plan: Vec<(SortKey, bool, Option<bool>)> = sort_plan
                    .into_iter()
                    .map(|(key, asc, nf)| {
                        let nf = match &key {
                            SortKey::Expr(e) => distance_key_nulls_last(e, nf),
                            SortKey::Col(_) => nf,
                        };
                        (key, asc, nf)
                    })
                    .collect();
                // Pre-compute sort keys per row (once each), then sort by keys.
                let keyed: Vec<(Vec<Value>, Vec<Value>)> = result_rows
                    .into_iter()
                    .map(|row| {
                        let mut full = vec![Value::Null; ncol];
                        for (i, &sp) in scan_positions.iter().enumerate() {
                            if sp < ncol {
                                if let Some(v) = row.get(i) {
                                    full[sp] = v.clone();
                                }
                            }
                        }
                        let keys: Vec<Value> = sort_plan
                            .iter()
                            .map(|(sk, _, _)| match sk {
                                SortKey::Col(p) => full.get(*p).cloned().unwrap_or(Value::Null),
                                // 🔴 带子查询的键（相关子查询, 或者指着它的 SELECT
                                // 别名 / 序号）按相关子查询求值: 先绑定外层列再执行。
                                // 静态求值器不执行子查询, 键全是 NULL —— 等于没排序。
                                SortKey::Expr(e) => {
                                    if Self::expr_contains_subquery(e) {
                                        self.eval_row_expr(e, &full, schema).unwrap_or(Value::Null)
                                    } else {
                                        Self::eval_expr_on_row(e, &full, schema)
                                            .unwrap_or(Value::Null)
                                    }
                                }
                            })
                            .collect();
                        (keys, row)
                    })
                    .collect();
                let mut keyed = keyed;
                let cmp_fn = |(ka, _): &(Vec<Value>, Vec<Value>),
                              (kb, _): &(Vec<Value>, Vec<Value>)| {
                    for (i, (_, asc, nulls_first)) in sort_plan.iter().enumerate() {
                        let av = &ka[i];
                        let bv = &kb[i];
                        // NULL placement independent of ASC/DESC (mirror
                        // apply_order_by): explicit flag, else dialect
                        // default NULLs-first-ASC / NULLs-last-DESC.
                        let nulls_first_effective = nulls_first.unwrap_or(*asc);
                        let rank = |v: &Value| -> i8 {
                            if matches!(v, Value::Null) {
                                if nulls_first_effective {
                                    0
                                } else {
                                    2
                                }
                            } else {
                                1
                            }
                        };
                        let (ra, rb) = (rank(av), rank(bv));
                        if ra != rb {
                            return ra.cmp(&rb);
                        }
                        if matches!(av, Value::Null) {
                            continue; // both NULL → next key
                        }
                        let cmp = order_by_cmp(av, bv);
                        if cmp != std::cmp::Ordering::Equal {
                            return if *asc { cmp } else { cmp.reverse() };
                        }
                    }
                    std::cmp::Ordering::Equal
                };
                // 🔑 PERF: top-K partial sort. When LIMIT is set and much
                // smaller than N, use select_nth_unstable_by (O(N) average)
                // to partition the top-K, then sort only those K elements.
                // Full sort is O(N log N); partial sort is O(N + K log K).
                // For ORDER BY ... LIMIT 10 on 20K rows: 20K+10log10 vs 20K·log(20K).
                let lim = stmt.limit.unwrap_or(usize::MAX);
                let off = stmt.offset.unwrap_or(0);
                let need = lim.saturating_add(off).min(keyed.len());
                // 🚨 Skip partial-sort when DISTINCT is set — it truncates to
                // LIMIT rows BEFORE dedup, causing wrong results (e.g.
                // DISTINCT cat LIMIT 3 returns 1 row instead of 3 after dedup).
                if !stmt.distinct && need < keyed.len() && need > 0 && need < keyed.len() / 2 {
                    // Partition: top `need` elements moved to front (unsorted),
                    // then sort just those. OFFSET/LIMIT applied later by the
                    // existing code (don't apply here — would double-skip).
                    let (top, _pivot, _rest) = keyed.select_nth_unstable_by(need, cmp_fn);
                    top.sort_by(cmp_fn);
                    result_rows = top.iter().take(need).map(|(_, r)| r.clone()).collect();
                } else {
                    keyed.sort_by(cmp_fn);
                    result_rows = keyed.into_iter().map(|(_, r)| r).collect();
                }
            }
        }
        // Evaluate computed SELECT expressions and build the final output rows.
        // Each scanned row carries column values at `scan_positions`. Build a
        // full-schema positional row (Vec<Value> of schema length) so
        // eval_expr_on_row can resolve Expr::Column by position, then evaluate
        // each SELECT column: Column→raw value, computed Expr→eval_expr_on_row.
        if has_computed_sel {
            // 🔑 Pre-resolve scalar subqueries in SELECT columns (e.g.
            // SELECT id, (SELECT MAX(v) FROM t) FROM t). eval_expr_on_row
            // can't execute subqueries — we resolve them once here and
            // replace the Subquery node with a Literal.
            let mut resolved_columns = stmt.columns.clone();
            for col in &mut resolved_columns {
                if let SelectColumn::Expr(expr, _) = col {
                    let subquery_stmt = match expr {
                        Expr::Subquery(s) => Some(s.clone()),
                        _ => None,
                    };
                    if let Some(subquery) = subquery_stmt {
                        // 🔑 Detect correlated subquery: if the subquery references
                        // columns from the outer query's table (not its own FROM
                        // table), it must be re-evaluated per outer row, not
                        // pre-resolved once. Leave the Subquery node in place;
                        // the projection loop handles it via per-row execution.
                        if Self::is_correlated_subquery(&subquery, schema) {
                            // Don't pre-resolve — keep Expr::Subquery for per-row eval.
                            continue;
                        }
                        // Non-correlated: execute the scalar subquery once.
                        match self.execute_select_internal(&subquery) {
                            Ok(QueryResult::Select { rows, .. }) => {
                                // SQL standard: a scalar subquery must return at
                                // most one row. Multiple rows is an error.
                                if rows.len() > 1 {
                                    return Err(MoteDBError::Query(
                                        "Scalar subquery returned more than one row".to_string(),
                                    ));
                                }
                                let scalar = rows
                                    .first()
                                    .and_then(|r| r.first())
                                    .cloned()
                                    .unwrap_or(Value::Null);
                                *expr = Expr::Literal(scalar);
                            }
                            Ok(_) => {}
                            Err(_) => {
                                // Leave the Subquery node; eval will surface the error.
                            }
                        }
                    }
                }
            }
            // Re-parse out_plan with resolved columns.
            let stmt_columns = &resolved_columns;
            let ncol = schema.columns.len();
            // Pre-compute, per SELECT column, how to produce its output value:
            //  - Some(pos): copy scan row's value at that schema position.
            //  - None + an Expr: evaluate the expression against the full row.
            // (Star/ColumnWithAlias map to Column semantics here.)
            enum OutCol {
                CopySchema(usize),
                Expr(Expr),
            }
            let out_plan: Vec<OutCol> = stmt_columns
                .iter()
                .map(|c| match c {
                    SelectColumn::Star | SelectColumn::QualifiedStar(_) => OutCol::CopySchema(0), // rare; expanded below
                    SelectColumn::Column(name) | SelectColumn::ColumnWithAlias(name, _) => {
                        let bare = name.rsplit('.').next().unwrap_or(name);
                        OutCol::CopySchema(schema.get_column_position(bare).unwrap_or(0))
                    }
                    SelectColumn::Expr(expr, _) => {
                        if let Expr::Column(name) = expr {
                            let bare = name.rsplit('.').next().unwrap_or(name);
                            OutCol::CopySchema(schema.get_column_position(bare).unwrap_or(0))
                        } else if let Expr::Literal(v) = expr {
                            OutCol::Expr(Expr::Literal(v.clone()))
                        } else {
                            OutCol::Expr(expr.clone())
                        }
                    }
                })
                .collect();
            let star_expanded = stmt_columns
                .iter()
                .any(|c| matches!(c, SelectColumn::Star | SelectColumn::QualifiedStar(_)));

            // 🔑 Propagate hard evaluation errors that indicate a real query
            // fault (e.g. DivisionByZero on `SELECT 1/0`) instead of masking
            // them as NULL. We still mask "unsupported expression" style
            // errors (e.g. spatial functions not handled by eval_expr_on_row)
            // to preserve existing behavior for those feature-gap paths.
            let mut eval_err: Option<MoteDBError> = None;
            for row in &mut result_rows {
                // Build full-schema positional row from scan_positions.
                let mut full: Vec<Value> = vec![Value::Null; ncol];
                for (i, &sp) in scan_positions.iter().enumerate() {
                    if sp < ncol {
                        if let Some(v) = row.get(i) {
                            full[sp] = v.clone();
                        }
                    }
                }
                let new_row: Vec<Value> = if star_expanded {
                    // SELECT * : emit all schema columns in order.
                    // 🔖 B2: 跳过 dropped 列（表头来自名字缓存已不含它们;
                    // 此前按物理宽度输出 4 列 → 与 3 列表头错位）。
                    schema
                        .columns
                        .iter()
                        .filter(|c| !c.dropped)
                        .map(|c| full.get(c.position).cloned().unwrap_or(Value::Null))
                        .collect()
                } else {
                    let mut built: Vec<Value> = Vec::with_capacity(out_plan.len());
                    for oc in &out_plan {
                        let v = match oc {
                            OutCol::CopySchema(p) => full.get(*p).cloned().unwrap_or(Value::Null),
                            OutCol::Expr(e) => {
                                // 🔑 Correlated subquery: substitute outer column
                                // references with current row values, then execute.
                                if Self::expr_contains_subquery(e) {
                                    let bound = Self::bind_outer_columns(e, &full, schema);
                                    // 🔴 0.18.9: an error inside the subquery is the
                                    // statement's — a scalar subquery with several rows
                                    // came out as NULL here.
                                    match self.eval_correlated_expr(&bound, &full, schema) {
                                        Ok(v) => v,
                                        Err(err) => {
                                            eval_err = Some(err);
                                            break;
                                        }
                                    }
                                } else {
                                    // 🔴 求值出错（除零、类型错误、列不存在）必须上浮;
                                    // 此前只有除零上浮，其余一律掩成 NULL ——
                                    // 位置求值器不认识的形状（一元加号）与
                                    // `-text_col` 这样的类型错误都成了整列 NULL。
                                    // 不认识的形状现在交给完整求值器
                                    // （eval_projected_expr）。
                                    match self.eval_projected_expr(e, &full, schema) {
                                        Ok(v) => v,
                                        Err(err) => {
                                            eval_err = Some(err);
                                            break;
                                        }
                                    }
                                }
                            }
                        };
                        built.push(v);
                    }
                    if eval_err.is_some() {
                        break;
                    }
                    built
                };
                *row = new_row;
            }
            if let Some(e) = eval_err {
                return Err(e);
            }
        } else if keep_indices.len() < scan_positions.len() {
            // Project down to the requested output columns (strip order-by-only cols).
            for row in &mut result_rows {
                let projected: Vec<Value> = keep_indices.iter().map(|&i| row[i].clone()).collect();
                *row = projected;
            }
        }
        // Apply DISTINCT over the output projection (before OFFSET/LIMIT).
        if stmt.distinct {
            let mut seen: std::collections::HashSet<Vec<Value>> =
                std::collections::HashSet::with_capacity(result_rows.len());
            result_rows.retain(|row| {
                let key: Vec<Value> = row.clone();
                seen.insert(key)
            });
        }
        // Apply OFFSET then LIMIT over the sorted result.（已下推给扫描时
        // OFFSET 在扫描里应用过了 —— 这里再减一次会少返回行。）
        if offset > 0 && !pageable {
            if offset >= result_rows.len() {
                result_rows.clear();
            } else {
                result_rows.drain(..offset);
            }
        }
        let lim = stmt.limit.unwrap_or(usize::MAX);
        if result_rows.len() > lim {
            result_rows.truncate(lim);
        }

        Ok(StreamingQueryResult::SelectReady {
            columns,
            rows: result_rows,
        })
    }

    /// 🔑 Transaction-aware full scan: merges segment-scan results with the
    /// active transaction's write_set (uncommitted INSERTs) and filters out
    /// undo_log tombstones (DELETEs). Used by execute_full_scan_via_col_segment
    /// when a transaction has buffered writes for this table.
    ///
    /// This is the simple/obvious path — materialize all rows, merge, filter,
    /// project, sort. Correctness over speed: transactions are not the hot path
    /// for full scans.
    ///
    /// 🔴 这条路径此前自己就把 OFFSET / LIMIT 截断好、以 `SelectReady` 返回:
    /// ORDER BY 与 DISTINCT 没有任何地方应用（`SelectReady` 在 materialize()
    /// 里原样通过），而 LIMIT 已经作用在 key 序的前几行上 —— 事务里对一张
    /// 写缓冲里的表做过写入之后，`SELECT … WHERE … ORDER BY v LIMIT 4` 返回的
    /// 是 key 序的前 4 行再排一下序，`SELECT DISTINCT g FROM t ORDER BY g`
    /// 返回全部行。现在: WHERE / 投影 / 排序在这里做（排序键在整行上求值，
    /// 作为隐藏列跟在投影后面，排完即去掉），DISTINCT / OFFSET / LIMIT 留在
    /// 结果变体上交给 materialize() —— 与其他扫描路径同一个约定。
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_full_scan_txn_merge(
        &self,
        stmt: &SelectStmt,
        table: &str,
        schema: &TableSchema,
        store: &crate::storage::col_segment::ColSegmentStore,
        ws_rows: Vec<(RowId, Row)>,
        deleted: std::collections::HashSet<RowId>,
        pending: Vec<(RowId, Row)>,
    ) -> Result<StreamingQueryResult> {
        use crate::sql::ast::SelectColumn;
        let columns: Vec<String> = self.build_select_columns(&stmt.columns, schema)?;
        let is_star = stmt.columns.iter().any(|c| matches!(c, SelectColumn::Star));
        let where_clause = stmt.where_clause.clone();

        // 🔴 0.18.9: `… WHERE 简单谓词 ORDER BY <数值列> LIMIT n` 在事务里也走批
        // top-k —— 存储的行上取前 k 行, 本事务删掉 / 改过的行从段里摘出来, 它插入
        // 的行和新版本作为最后一批参与排序（`VecTxnOverlay`）。此前这样的语句
        // 连同所有读都先把整张表物化: 100 万行改过一行之后带 WHERE 的 290 ms、不带 WHERE 的
        // 330 ms, 批路径 2 / 1.4 ms。
        // 批路径不收的形状（多个排序键、表达式键、文字键 …）照旧走下面的合并扫描。
        if stmt.order_by.is_some()
            && stmt.limit.is_some()
            && !stmt.distinct
            && !where_clause
                .as_ref()
                .is_some_and(Self::expr_contains_subquery)
        {
            let _ = store.prepare_for_query();
            let overlay = self.txn_vec_overlay(table)?;
            if let Some(rows) = crate::sql::vector_exec::try_vec_filter_topk_overlaid(
                store,
                schema,
                stmt,
                overlay.as_ref(),
            )? {
                return Ok(StreamingQueryResult::SelectReady { columns, rows });
            }
        }

        // 🔴 0.18.9: the segment scan must include what this transaction wrote
        // straight to storage — the upsert's DO UPDATE, the direct DELETE of
        // INSERT OR REPLACE, undo replays. Those versions sit in the write
        // buffer until a flush; the caller that takes the pending-rows
        // shortcut skipped it, and the scan handed back the pre-write row
        // (`UPDATE … ON CONFLICT DO UPDATE`, then `WHERE v > …` saw the old
        // value) while every path that flushed first saw the new one.
        let _ = store.prepare_for_query();
        let all_rows = Self::txn_overlaid_rows(store, &ws_rows, &deleted, &pending);

        // WHERE filter + projection.
        // 🚨 Subqueries in WHERE (incl. correlated EXISTS) need binding +
        // per-row execution — the static evaluator cannot run them (errors
        // were silently skipped, yielding 0 rows).
        let where_has_subquery = where_clause
            .as_ref()
            .is_some_and(Self::expr_contains_subquery);

        // 🔴 ORDER BY 的键在整行上求值（键可以是没有被 SELECT 的列、表达式、
        // 序号或 SELECT 别名），作为隐藏列跟在每一行的投影后面; 排完序即去掉。
        // 显式 NULLS FIRST / LAST 照写，否则升序 NULL 在前、降序 NULL 在后
        // （方言默认）。
        let select_item_expr = |i: usize| -> Option<Expr> {
            match stmt.columns.get(i)? {
                SelectColumn::Column(name) | SelectColumn::ColumnWithAlias(name, _) => {
                    Some(Expr::Column(name.clone()))
                }
                SelectColumn::Expr(e, _) => Some(e.clone()),
                _ => None,
            }
        };
        let alias_expr = |name: &str| -> Option<Expr> {
            stmt.columns.iter().find_map(|c| match c {
                SelectColumn::ColumnWithAlias(col, alias) if alias == name => {
                    Some(Expr::Column(col.clone()))
                }
                SelectColumn::Expr(e, Some(alias)) if alias == name => Some(e.clone()),
                _ => None,
            })
        };
        let mut sort_specs: Vec<(Expr, bool, Option<bool>)> = Vec::new();
        for ob in stmt.order_by.iter().flatten() {
            let expr = match &ob.expr {
                Expr::Literal(Value::Integer(n)) => {
                    let Some(n) = usize::try_from(*n).ok().and_then(|n| n.checked_sub(1)) else {
                        return Err(MoteDBError::Query(format!(
                            "ORDER BY {}: positions start at 1",
                            n
                        )));
                    };
                    // `SELECT *` 的第 n 项是表的第 n 列
                    let resolved = if is_star {
                        schema
                            .visible_columns()
                            .nth(n)
                            .map(|c| Expr::Column(c.name.clone()))
                    } else {
                        select_item_expr(n)
                    };
                    resolved.ok_or_else(|| {
                        MoteDBError::Query(format!(
                            "ORDER BY {}: the SELECT list has {} item(s)",
                            n + 1,
                            stmt.columns.len()
                        ))
                    })?
                }
                // 名字先对 SELECT 别名
                Expr::Column(name) => alias_expr(name).unwrap_or_else(|| ob.expr.clone()),
                _ => ob.expr.clone(),
            };
            // 🔴 距离键（别名已经换成了它所指的表达式）: NULL 排在最后
            let nulls_first = distance_key_nulls_last(&expr, ob.nulls_first);
            sort_specs.push((expr, ob.asc, nulls_first));
        }
        let n_keys = sort_specs.len();

        let mut keyed_rows: Vec<Vec<Value>> = Vec::new();
        for (_, row) in all_rows {
            // WHERE filter.
            if let Some(ref wc) = where_clause {
                let v = if where_has_subquery {
                    let bound = Self::bind_outer_columns(wc, &row, schema);
                    // 🔴 0.18.9: an error inside the subquery fails the statement
                    // — it selected no row.
                    self.eval_correlated_expr(&bound, &row, schema)?
                } else {
                    // 求值出错（除零、类型错误、列不存在）照常返回错误，与
                    // 非事务的全扫描路径一致
                    Self::eval_expr_on_row(wc, &row, schema)?
                };
                if !Self::is_truthy(&v) {
                    continue;
                }
            }
            // Project. 投影里求值出错同样返回错误（此前掩成整行 NULL）。
            // SELECT / ORDER BY 里的子查询按相关子查询执行 —— 事务里带子查询的语句
            // 落到这条合并扫描上，此前报 "unsupported expression: Subquery"，而不在
            // 事务里的同一个查询是对的。
            let mut projected = if is_star {
                row.clone()
            } else {
                self.project_row_with_executor(&row, &stmt.columns, &columns, schema)?
            };
            for (e, _, _) in &sort_specs {
                projected.push(self.eval_row_expr(e, &row, schema)?);
            }
            keyed_rows.push(projected);
        }
        if n_keys > 0 {
            let is_null = |v: &Value| matches!(v, Value::Null);
            keyed_rows.sort_by(|a, b| {
                let (wa, wb) = (a.len() - n_keys, b.len() - n_keys);
                for (k, (_, asc, nulls_first)) in sort_specs.iter().enumerate() {
                    let (x, y) = (&a[wa + k], &b[wb + k]);
                    match (is_null(x), is_null(y)) {
                        (true, true) => continue,
                        (true, false) | (false, true) => {
                            let nulls_first = nulls_first.unwrap_or(*asc);
                            return if is_null(x) == nulls_first {
                                std::cmp::Ordering::Less
                            } else {
                                std::cmp::Ordering::Greater
                            };
                        }
                        _ => {}
                    }
                    let c = order_by_cmp(x, y);
                    if c != std::cmp::Ordering::Equal {
                        return if *asc { c } else { c.reverse() };
                    }
                }
                std::cmp::Ordering::Equal
            });
            // 去掉隐藏的排序键
            for r in &mut keyed_rows {
                let width = r.len() - n_keys;
                r.truncate(width);
            }
        }
        // DISTINCT / OFFSET / LIMIT 由 materialize() 应用（DISTINCT 在
        // OFFSET / LIMIT 之前）
        Ok(StreamingQueryResult::SelectStreaming {
            columns,
            rows: Box::new(keyed_rows.into_iter().map(Ok)),
            order_by: None,
            limit: stmt.limit,
            offset: stmt.offset,
            distinct: stmt.distinct,
            max_result_rows: None,
            size_hint: None,
        })
    }

    /// Helper: projected scan with WHERE filter for ColSegmentStore tables.
    /// Extracts the filter column + predicate from the WHERE clause, then uses
    /// scan_projected_filtered to decode only the needed columns.
    pub(super) fn col_segment_projected_scan(
        &self,
        store: &crate::storage::col_segment::ColSegmentStore,
        wc: &crate::sql::ast::Expr,
        schema: &TableSchema,
        out_positions: &[usize],
        offset: usize,
        limit: usize,
    ) -> Result<Vec<Vec<Value>>> {
        use crate::sql::ast::{BinaryOperator, Expr};
        let col_types = store.col_types();

        // 🚀 #5: Int 过滤列专用快速路径。
        // 检测 WHERE int_col <op> <int_literal> 模式，直接构造 i64 predicate。
        // 覆盖最高频场景：WHERE id > N, WHERE v = N, WHERE ts <= N。
        // i64 predicate 不构造 Value——每行省 Value 构造 + 析构。
        if let Some((fc, i64_op, i64_val)) = Self::try_extract_i64_predicate(wc, schema) {
            crate::trace_plan!("scan", "i64 predicate fast path (no per-row Value)");
            if fc < col_types.len()
                && matches!(
                    col_types[fc],
                    ColumnType::Integer
                        | ColumnType::Timestamp
                        | ColumnType::Boolean
                        | ColumnType::Date
                )
            {
                let i64_pred: Box<dyn Fn(Option<i64>) -> bool> = match i64_op {
                    BinaryOperator::Eq => Box::new(move |fv| fv == Some(i64_val)),
                    BinaryOperator::Ne => Box::new(move |fv| fv.is_some_and(|v| v != i64_val)),
                    BinaryOperator::Lt => Box::new(move |fv| fv.is_some_and(|v| v < i64_val)),
                    BinaryOperator::Le => Box::new(move |fv| fv.is_some_and(|v| v <= i64_val)),
                    BinaryOperator::Gt => Box::new(move |fv| fv.is_some_and(|v| v > i64_val)),
                    BinaryOperator::Ge => Box::new(move |fv| fv.is_some_and(|v| v >= i64_val)),
                    _ => Box::new(|_| true),
                };
                // Early-stop at 1 match is only valid for equality on the PK
                // (unique key). Range predicates (id < N, id <= N, ...) must
                // scan all rows — the old code early-stopped them and
                // truncated range queries to a single row.
                let early_stop = if matches!(i64_op, BinaryOperator::Eq)
                    && schema.primary_key().is_some()
                    && schema.get_column_position(schema.primary_key().unwrap()) == Some(fc)
                {
                    1
                } else {
                    usize::MAX
                };
                let take_n = offset.saturating_add(limit).min(early_stop);
                let scanned = store.scan_i64_filtered_limit(fc, out_positions, &*i64_pred, take_n);
                return Ok(scanned
                    .into_iter()
                    .skip(offset)
                    .take(limit)
                    .map(|(_, row)| row)
                    .collect());
            }
        }

        let mut early_stop_at: usize = usize::MAX;
        let (filter_col, pred_box): (Option<usize>, Box<dyn Fn(Option<&Value>) -> bool>) = match wc
        {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } => {
                match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(cn), Expr::Literal(v)) => {
                        // Strip an optional table qualifier (e.g. "t.v" → "v")
                        // before schema lookup. The old code used
                        // `.unwrap_or(0)`, which silently rewrote a missing
                        // qualified column to position 0 (e.g. `WHERE t.v = 20`
                        // filtered on `id` instead of `v` → empty result).
                        let bare = cn.rsplit('.').next().unwrap_or(cn);
                        let pos = match schema.get_column_position(bare) {
                            Some(p) => p,
                            None => {
                                return self.col_segment_general_scan(
                                    store,
                                    wc,
                                    schema,
                                    out_positions,
                                    offset,
                                    limit,
                                );
                            }
                        };
                        // 🔴 `emb = '[1.0, 2.0]'` on a VECTOR column: the literal
                        // arrives as Text (no vector token in the lexer). The
                        // column-aware pre-parse stays (one parse up front),
                        // and the closure itself now delegates to L2
                        // `semantics::equal`（PR-4）— 内置 Bool↔数值（此前
                        // 字面量非 Bool 时直接值等比较使 Bool 列 vs Float
                        // 字面量 0 命中）、`= NULL` 不再误匹配 NULL 行。
                        let val = Self::coerce_vector_literal_for_column(schema, pos, v.clone());
                        // If filtering on PK, at most 1 row matches → early-stop.
                        if schema.primary_key() == Some(bare) {
                            early_stop_at = 1;
                        }
                        (
                            Some(pos),
                            Box::new(move |fv: Option<&Value>| {
                                fv.is_some_and(|fv| {
                                    crate::sql::semantics::equal(fv, &val).is_true()
                                })
                            }),
                        )
                    }
                    _ => {
                        // General: fallback to MergeCursor scan.
                        return self.col_segment_general_scan(
                            store,
                            wc,
                            schema,
                            out_positions,
                            offset,
                            limit,
                        );
                    }
                }
            }
            Expr::Like {
                expr,
                pattern,
                negated: false,
                escape,
            } => match (expr.as_ref(), pattern.as_ref()) {
                (Expr::Column(cn), Expr::Literal(Value::Text(s))) => {
                    let pat = s.as_str();
                    // 🔒 escape'd patterns: prefix bytes may be escapes → general scan.
                    if escape.is_none() && pat.ends_with('%') && !pat[..pat.len() - 1].contains('%')
                    {
                        let bare = cn.rsplit('.').next().unwrap_or(cn);
                        let pos = schema.get_column_position(bare).unwrap_or(0);
                        let head = &pat[..pat.len() - 1];
                        // 🔴 0.18.8: a `_` in the head of the pattern is one character,
                        // which a prefix cannot stand for. The pattern decides then,
                        // row by row, on the text.
                        if head.contains('_') {
                            let pattern = pat.to_string();
                            (
                                Some(pos),
                                Box::new(move |fv: Option<&Value>| match fv {
                                    Some(Value::Text(s)) => {
                                        like_match_esc(s.as_str(), &pattern, None)
                                    }
                                    _ => false,
                                }),
                            )
                        } else {
                            let prefix = head.to_string();
                            (
                                Some(pos),
                                Box::new(move |fv: Option<&Value>| match fv {
                                    Some(Value::Text(s)) => s.as_str().starts_with(&prefix),
                                    _ => false,
                                }),
                            )
                        }
                    } else {
                        return self.col_segment_general_scan(
                            store,
                            wc,
                            schema,
                            out_positions,
                            offset,
                            limit,
                        );
                    }
                }
                _ => {
                    return self.col_segment_general_scan(
                        store,
                        wc,
                        schema,
                        out_positions,
                        offset,
                        limit,
                    )
                }
            },
            Expr::In {
                expr,
                list,
                negated: false,
            } if list.iter().all(|e| matches!(e, Expr::Literal(_))) => match expr.as_ref() {
                Expr::Column(cn) => {
                    let bare = cn.rsplit('.').next().unwrap_or(cn);
                    let pos = schema.get_column_position(bare).unwrap_or(0);
                    // 🔑 Normalize Bool→Int for coerced matching.
                    // 🔀 PR-4（差分 harness seed=777/31337）: NULL 成员不入集、
                    // NULL 探测值不匹配——`x IN (…, NULL)` 未命中时是 UNKNOWN
                    // 而非 FALSE，NULL 值的 x 不得因集合里有 NULL 而命中。
                    let set: std::collections::HashSet<Value> = list
                        .iter()
                        .filter_map(|e| {
                            if let Expr::Literal(v) = e {
                                (!matches!(v, Value::Null)).then(|| normalize_for_in(v))
                            } else {
                                None
                            }
                        })
                        .collect();
                    (
                        Some(pos),
                        Box::new(move |fv: Option<&Value>| {
                            fv.is_some_and(|v| {
                                !matches!(v, Value::Null) && set.contains(&normalize_for_in(v))
                            })
                        }),
                    )
                }
                _ => {
                    return self.col_segment_general_scan(
                        store,
                        wc,
                        schema,
                        out_positions,
                        offset,
                        limit,
                    )
                }
            },
            // 🚀 Pre-built HashSet from subquery materialization.
            Expr::InHashset {
                expr,
                set,
                negated: false,
                ..
            } => match expr.as_ref() {
                Expr::Column(cn) => {
                    let bare = cn.rsplit('.').next().unwrap_or(cn);
                    let pos = schema.get_column_position(bare).unwrap_or(0);
                    // 🔑 Normalize Bool→Int for coerced matching.
                    let set: std::collections::HashSet<Value> =
                        set.iter().map(normalize_for_in).collect();
                    (
                        Some(pos),
                        Box::new(move |fv: Option<&Value>| {
                            // 🔀 PR-4: NULL 探测值不匹配（同上; 集合构建侧
                            // 已滤 NULL）。
                            fv.is_some_and(|v| {
                                !matches!(v, Value::Null) && set.contains(&normalize_for_in(v))
                            })
                        }),
                    )
                }
                _ => {
                    return self.col_segment_general_scan(
                        store,
                        wc,
                        schema,
                        out_positions,
                        offset,
                        limit,
                    )
                }
            },
            _ => {
                return self.col_segment_general_scan(
                    store,
                    wc,
                    schema,
                    out_positions,
                    offset,
                    limit,
                )
            }
        };

        // 🚀 LIKE prefix fast path: byte-compare scan (no closure dispatch,
        // no per-row Value allocation for non-matches).
        if let Expr::Like {
            expr,
            pattern,
            negated: false,
            escape,
        } = wc
        {
            if let (Expr::Column(cn), Expr::Literal(Value::Text(s))) =
                (expr.as_ref(), pattern.as_ref())
            {
                let pat = s.as_str();
                // 🔒 escape'd patterns can't use the byte-prefix fast path.
                if escape.is_none() && pat.ends_with('%') && !pat[..pat.len() - 1].contains('%') {
                    let head = pat.strip_suffix('%').unwrap_or(pat);
                    if let Some(fc) = schema.get_column_position(cn) {
                        if matches!(col_types.get(fc), Some(ColumnType::Text)) {
                            // 🔴 前缀扫描只读段: 先把写缓冲刷成段，刚 INSERT /
                            // 刚提交的行才可见（另一条 LIKE 路径本来就有这一步）。
                            let _ = store.flush_buffer();
                            // 🔴 0.18.8: a `_` in the head is one character — the
                            // bytes before the first `_` narrow the scan, the
                            // pattern decides (as above).
                            let indices = match head.find('_') {
                                None => store.scan_row_indices_prefix(
                                    fc,
                                    head.as_bytes(),
                                    offset.saturating_add(limit),
                                ),
                                Some(at) => {
                                    let lead = head.as_bytes()[..at].to_vec();
                                    let pattern = pat.to_string();
                                    Some(store.scan_row_indices_like(
                                        fc,
                                        &lead,
                                        offset.saturating_add(limit),
                                        &|s| like_match_esc(s, &pattern, None),
                                    ))
                                }
                            };
                            if let Some(indices) = indices {
                                // 🔑 PERF: build a SelectColumnar result (zero per-
                                // row Value allocation) instead of materializing
                                // Vec<Vec<Value>>. For LIKE 'cust_1%' matching
                                // 111K rows × 4 columns, materialization was the
                                // dominant cost (111K × N ArcString allocs). The
                                // columnar result decodes lazily in materialize().
                                let paged: Vec<usize> = indices
                                    .iter()
                                    .skip(offset)
                                    .take(limit)
                                    .map(|&(_, r)| r)
                                    .collect();
                                if paged.is_empty() {
                                    return Ok(Vec::new());
                                }
                                let segs = store.segments_snapshot();
                                // Decode each output column's segment once per
                                // segment (not per row). Single-segment tables
                                // (the common case) decode each column exactly once.
                                use crate::storage::lsm::columnar::{FixedSegment, TextSegment};
                                enum Col {
                                    Text(TextSegment),
                                    Blob(TextSegment),
                                    Fixed(FixedSegment),
                                    /// VECTOR / SPATIAL: no whole-column decode
                                    /// for a point path — read per row.
                                    Var,
                                    None,
                                }
                                // For single-segment tables (the bench/common case),
                                // build a flat per-column decoded vec.
                                if segs.len() == 1 {
                                    let seg = &segs[0];
                                    let mut columns_decoded: Vec<Col> =
                                        Vec::with_capacity(out_positions.len());
                                    for &pc in out_positions {
                                        let c = match col_types.get(pc) {
                                            Some(ColumnType::Text) => match seg.sst.read_text(pc) {
                                                Ok(t) => Col::Text(t),
                                                Err(_) => Col::None,
                                            },
                                            // 🔴 BLOB / VECTOR / SPATIAL fell into
                                            // `read_fixed_i64` → Err → NULL: `SELECT
                                            // id, emb, loc, body FROM t WHERE name
                                            // LIKE 'x%'` returned NULL for every
                                            // variable-width column.
                                            Some(ColumnType::Blob) => match seg.sst.read_binary(pc)
                                            {
                                                Ok(t) => Col::Blob(t),
                                                Err(_) => Col::None,
                                            },
                                            Some(ColumnType::Tensor(_) | ColumnType::Spatial) => {
                                                Col::Var
                                            }
                                            _ => match seg.sst.read_fixed_i64_lenient(pc) {
                                                Ok(f) => Col::Fixed(f),
                                                Err(_) => Col::None,
                                            },
                                        };
                                        columns_decoded.push(c);
                                    }
                                    let mut result: Vec<Vec<Value>> =
                                        Vec::with_capacity(paged.len());
                                    for &row_idx in &paged {
                                        let mut row = Vec::with_capacity(out_positions.len());
                                        for (ci, &pc) in out_positions.iter().enumerate() {
                                            let v = match &columns_decoded[ci] {
                                                Col::Text(t) => t
                                                    .get_str(row_idx)
                                                    .map(|s| Value::Text(s.into()))
                                                    .unwrap_or(Value::Null),
                                                Col::Blob(t) => t
                                                    .get_bytes(row_idx)
                                                    .map(|b| {
                                                        Value::Blob(crate::types::ArcBytes::new(
                                                            b.to_vec(),
                                                        ))
                                                    })
                                                    .unwrap_or(Value::Null),
                                                Col::Var => seg.read_var_value_at(pc, row_idx),
                                                Col::Fixed(f) => match col_types.get(pc) {
                                                    Some(ColumnType::Float) => f
                                                        .get_f64(row_idx)
                                                        .map(Value::Float)
                                                        .unwrap_or(Value::Null),
                                                    // 🔴 变体一致性（同 #18）+ BOOLEAN 非 8 字节
                                                    // 布局（get_i64 越界 panic）。
                                                    Some(ColumnType::Timestamp) => f
                                                        .get_i64(row_idx)
                                                        .map(|m| {
                                                            Value::Timestamp(
                                                                crate::types::Timestamp::from_micros(m),
                                                            )
                                                        })
                                                        .unwrap_or(Value::Null),
                                                    Some(ColumnType::Date) => f
                                                        .get_i64(row_idx)
                                                        .map(|d| {
                                                            Value::Date(crate::types::Date::from_days(
                                                                d as i32,
                                                            ))
                                                        })
                                                        .unwrap_or(Value::Null),
                                                    Some(ColumnType::Boolean) => f
                                                        .get_bool(row_idx)
                                                        .map(Value::Bool)
                                                        .unwrap_or(Value::Null),
                                                    _ => f
                                                        .get_i64(row_idx)
                                                        .map(Value::Integer)
                                                        .unwrap_or(Value::Null),
                                                },
                                                Col::None => Value::Null,
                                            };
                                            row.push(v);
                                        }
                                        result.push(row);
                                    }
                                    return Ok(result);
                                }
                                // Multi-segment: use the col_cache HashMap (rare path).
                                let mut col_cache: std::collections::HashMap<(usize, usize), Col> =
                                    std::collections::HashMap::new();
                                let mut result: Vec<Vec<Value>> = Vec::with_capacity(indices.len());
                                for (seg_idx, local_row) in indices.iter().skip(offset).take(limit)
                                {
                                    let seg = match segs.get(*seg_idx) {
                                        Some(s) => s,
                                        None => continue,
                                    };
                                    let mut row = Vec::with_capacity(out_positions.len());
                                    for &pc in out_positions {
                                        let col =
                                            col_cache.entry((*seg_idx, pc)).or_insert_with(|| {
                                                match col_types.get(pc) {
                                                    Some(ColumnType::Text) => {
                                                        match seg.sst.read_text(pc) {
                                                            Ok(t) => Col::Text(t),
                                                            Err(_) => Col::None,
                                                        }
                                                    }
                                                    Some(ColumnType::Blob) => {
                                                        match seg.sst.read_binary(pc) {
                                                            Ok(t) => Col::Blob(t),
                                                            Err(_) => Col::None,
                                                        }
                                                    }
                                                    Some(
                                                        ColumnType::Tensor(_) | ColumnType::Spatial,
                                                    ) => Col::Var,
                                                    _ => match seg.sst.read_fixed_i64_lenient(pc) {
                                                        Ok(f) => Col::Fixed(f),
                                                        Err(_) => Col::None,
                                                    },
                                                }
                                            });
                                        let v = match col {
                                            Col::Text(t) => t
                                                .get_str(*local_row)
                                                .map(|s| Value::Text(s.into()))
                                                .unwrap_or(Value::Null),
                                            Col::Blob(t) => t
                                                .get_bytes(*local_row)
                                                .map(|b| {
                                                    Value::Blob(crate::types::ArcBytes::new(
                                                        b.to_vec(),
                                                    ))
                                                })
                                                .unwrap_or(Value::Null),
                                            Col::Var => seg.read_var_value_at(pc, *local_row),
                                            Col::Fixed(f) => match col_types.get(pc) {
                                                // 🔴 修复: Float 列此前用 `i as f64` 把
                                                // f64 位模式当整数再数值转换 —— 1.5 会变成
                                                // 4.6e18。必须按位重读（同 topk 路径）。
                                                Some(ColumnType::Float) => f
                                                    .get_f64(*local_row)
                                                    .map(Value::Float)
                                                    .unwrap_or(Value::Null),
                                                Some(ColumnType::Timestamp) => f
                                                    .get_i64(*local_row)
                                                    .map(|m| {
                                                        Value::Timestamp(
                                                            crate::types::Timestamp::from_micros(m),
                                                        )
                                                    })
                                                    .unwrap_or(Value::Null),
                                                Some(ColumnType::Date) => f
                                                    .get_i64(*local_row)
                                                    .map(|d| {
                                                        Value::Date(crate::types::Date::from_days(
                                                            d as i32,
                                                        ))
                                                    })
                                                    .unwrap_or(Value::Null),
                                                Some(ColumnType::Boolean) => f
                                                    .get_bool(*local_row)
                                                    .map(Value::Bool)
                                                    .unwrap_or(Value::Null),
                                                _ => f
                                                    .get_i64(*local_row)
                                                    .map(Value::Integer)
                                                    .unwrap_or(Value::Null),
                                            },
                                            Col::None => Value::Null,
                                        };
                                        row.push(v);
                                    }
                                    result.push(row);
                                }
                                return Ok(result);
                            }
                        }
                    }
                }
            }
        }

        // Text-filter fast path: raw &str predicate (zero Value alloc for non-matches).
        if let Some(fc) = filter_col {
            if matches!(col_types.get(fc), Some(ColumnType::Text)) {
                let str_pred: Box<dyn Fn(Option<&str>) -> bool> = match wc {
                    Expr::BinaryOp {
                        left,
                        op: BinaryOperator::Eq,
                        right,
                    } => match (left.as_ref(), right.as_ref()) {
                        (Expr::Column(_), Expr::Literal(Value::Text(s))) => {
                            let target = s.to_string();
                            Box::new(move |sv: Option<&str>| sv == Some(target.as_str()))
                        }
                        _ => {
                            return self.col_segment_general_scan(
                                store,
                                wc,
                                schema,
                                out_positions,
                                offset,
                                limit,
                            )
                        }
                    },
                    Expr::Like { expr, pattern, .. } => match (expr.as_ref(), pattern.as_ref()) {
                        (Expr::Column(_), Expr::Literal(Value::Text(s))) => {
                            let pat = s.to_string();
                            if pat.ends_with('%') && !pat[..pat.len() - 1].contains('%') {
                                let head = &pat[..pat.len() - 1];
                                if head.contains('_') {
                                    // 🔴 0.18.8: a `_` is one character — the prefix
                                    // cannot stand for it; the pattern itself decides.
                                    let pattern = pat.clone();
                                    Box::new(move |sv: Option<&str>| {
                                        sv.is_some_and(|s| like_match_esc(s, &pattern, None))
                                    })
                                } else {
                                    let prefix = head.to_string();
                                    Box::new(move |sv: Option<&str>| {
                                        sv.is_some_and(|s| s.starts_with(&prefix))
                                    })
                                }
                            } else {
                                return self.col_segment_general_scan(
                                    store,
                                    wc,
                                    schema,
                                    out_positions,
                                    offset,
                                    limit,
                                );
                            }
                        }
                        _ => {
                            return self.col_segment_general_scan(
                                store,
                                wc,
                                schema,
                                out_positions,
                                offset,
                                limit,
                            )
                        }
                    },
                    Expr::In { expr, list, .. }
                        if list
                            .iter()
                            .all(|e| matches!(e, Expr::Literal(Value::Text(_)))) =>
                    {
                        match expr.as_ref() {
                            Expr::Column(_) => {
                                let strset: std::collections::HashSet<String> = list
                                    .iter()
                                    .filter_map(|e| {
                                        if let Expr::Literal(Value::Text(s)) = e {
                                            Some(s.to_string())
                                        } else {
                                            None
                                        }
                                    })
                                    .collect();
                                Box::new(move |sv: Option<&str>| {
                                    sv.map(|s| strset.contains(s)).unwrap_or(false)
                                })
                            }
                            _ => {
                                return self.col_segment_general_scan(
                                    store,
                                    wc,
                                    schema,
                                    out_positions,
                                    offset,
                                    limit,
                                )
                            }
                        }
                    }
                    _ => {
                        return self.col_segment_general_scan(
                            store,
                            wc,
                            schema,
                            out_positions,
                            offset,
                            limit,
                        )
                    }
                };
                // 🔴 0.18.8: the limit is the scan's to keep — it stops at the
                // `offset + limit`-th match, as the branches above do. It used
                // to read the whole column first: `… LIKE 'ba_a%' LIMIT 5`
                // cost a scan of the table.
                let scanned = store.scan_text_filtered_limit(
                    fc,
                    out_positions,
                    &*str_pred,
                    offset.saturating_add(limit),
                );
                return Ok(scanned
                    .into_iter()
                    .skip(offset)
                    .take(limit)
                    .map(|(_, row)| row)
                    .collect());
            }
        }

        // 🚀 Use scan_projected_filtered_limit so WHERE col = val with a LIMIT
        // stops scanning after enough matches. For PK equality (early_stop_at=1),
        // this converts a 5000-row scan into a 1-row scan.
        let take_n = offset.saturating_add(limit).min(early_stop_at);
        let scanned =
            store.scan_projected_filtered_limit(filter_col, out_positions, &*pred_box, take_n);
        Ok(scanned
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|(_, row)| row)
            .collect())
    }
}

/// Wrap a text-layout segment for a column whose SEGMENT TAG decides its
/// value type: BLOB-tagged columns wrap as Blob (verbatim bytes on
/// materialize), everything else as Text.
/// Decode one projected column of one segment into per-row `Option<Value>`s
/// for every column kind — fixed (incl. the calendar and BOOLEAN layouts),
/// TEXT, BLOB, VECTOR and SPATIAL. The hand-rolled per-path decoders in this
/// file each grew their own subset: one read every non-fixed column as TEXT
/// (`s IN (…)` returned a BLOB as a lossy string and a VECTOR / GEOMETRY as
/// NULL), another sent BLOB through the fixed-width reader. Paths that decode
/// a whole column go through here so the subsets cannot drift again.
/// A column the segment predates (ALTER TABLE ADD COLUMN) decodes as NULL.
fn decode_segment_column(
    seg: &crate::storage::col_segment::Segment,
    pc: usize,
    col_types: &[ColumnType],
) -> Vec<Option<Value>> {
    use crate::storage::lsm::columnar::ColumnTypeTag;
    let n = seg.sst.num_rows;
    if pc >= seg.sst.column_tags.len() {
        return vec![None; n];
    }
    let all_none = || vec![None; n];
    match col_types.get(pc) {
        Some(ColumnType::Tensor(_)) if matches!(seg.sst.column_tags[pc], ColumnTypeTag::Vector) => {
            let decoded = seg.sst.read_vectors(pc).unwrap_or_default();
            seg.sst
                .scatter_by_row_id(&decoded)
                .into_iter()
                .map(|v| v.map(|v| Value::Vector(crate::types::ArcVec::new(v))))
                .collect()
        }
        Some(ColumnType::Spatial) if matches!(seg.sst.column_tags[pc], ColumnTypeTag::Spatial) => {
            let decoded = seg.sst.read_spatial(pc).unwrap_or_default();
            seg.sst
                .scatter_by_row_id(&decoded)
                .into_iter()
                .map(|g| g.map(|g| Value::Spatial(std::boxed::Box::new(g))))
                .collect()
        }
        Some(ColumnType::Blob) if matches!(seg.sst.column_tags[pc], ColumnTypeTag::Blob) => {
            match seg.sst.read_binary(pc) {
                Ok(t) => (0..n)
                    .map(|i| {
                        t.get_bytes(i)
                            .map(|b| Value::Blob(crate::types::ArcBytes::new(b.to_vec())))
                    })
                    .collect(),
                Err(_) => all_none(),
            }
        }
        Some(ColumnType::Text) => match seg.sst.read_text(pc) {
            Ok(t) => (0..n)
                .map(|i| t.get_str(i).map(|s| Value::Text(s.into())))
                .collect(),
            Err(_) => all_none(),
        },
        Some(ct) if seg.sst.column_tags[pc].is_fixed() => {
            match seg.sst.read_fixed_i64_lenient(pc) {
                Ok(f) => (0..n)
                    .map(|i| match ct {
                        ColumnType::Float => f.get_f64(i).map(Value::Float),
                        ColumnType::Boolean => f.get_bool(i).map(Value::Bool),
                        ColumnType::Timestamp => f
                            .get_i64(i)
                            .map(|m| Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                        ColumnType::Date => f
                            .get_i64(i)
                            .map(|d| Value::Date(crate::types::Date::from_days(d as i32))),
                        _ => f.get_i64(i).map(Value::Integer),
                    })
                    .collect(),
                Err(_) => all_none(),
            }
        }
        _ => all_none(),
    }
}

fn text_or_blob_seg(
    tags: &[crate::storage::lsm::columnar::ColumnTypeTag],
    ci: usize,
    seg: crate::storage::lsm::columnar::TextSegment,
) -> ColumnarSeg {
    if matches!(tags.get(ci), Some(t) if *t == crate::storage::lsm::columnar::ColumnTypeTag::Blob) {
        ColumnarSeg::Blob(seg)
    } else {
        ColumnarSeg::Text(seg)
    }
}
