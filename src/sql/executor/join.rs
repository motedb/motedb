//! JOIN 执行簇：multi-way/positional/hash/expr-key join + 左右全外连接。
use super::*;
use crate::sql::semantics::JoinKeyRule;

/// The hash key of every hash join — see `join_hash_key`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum JoinHashKey {
    /// `canonical_float_bits` of a FLOAT, of an integer that is exactly a
    /// float — a BOOLEAN is 1 or 0 —, or of the microseconds of a TIMESTAMP.
    Numeric(u64),
    /// An integer no float equals (`types::int_as_float_bits`): its own bits.
    Integer(u64),
    /// The days of a DATE — or of a TIMESTAMP whose other key is a DATE.
    Day(i64),
    Text(String),
    Blob(Vec<u8>),
}

impl JoinHashKey {
    fn of_int(i: i64) -> Self {
        match crate::types::int_as_float_bits(i) {
            Some(bits) => JoinHashKey::Numeric(bits),
            None => JoinHashKey::Integer(i as u64),
        }
    }
}

/// 🔴 0.18.8: one key function for every hash join. Each path had a copy, and
/// in all of them a DATE or a BLOB had no key: it matched nothing — a `LEFT
/// JOIN … ON a.d = b.d` answered with NULL on every row. The copies had rules
/// of their own besides, none of them the rule of `=` (`semantics::equal`):
///
/// * a BOOLEAN was a key of its own: `flags f JOIN codes c ON f.flag = c.n`
///   matched nothing where `f.flag = c.n` is true (`TRUE = 1`). It is 1 or 0
///   here.
/// * a FLOAT was keyed by its bits, and `-0.0` never met `0.0` (the two-table
///   path and the vectorized one). They share `canonical_float_bits`, as in
///   `Value::hash`.
/// * an integer above 2^53 had a key no float has, even when it is exactly
///   one: `9007199254740994` never met `9007199254740994.0`.
/// * a DATE was keyed by its days as a number, and met an INT column holding
///   that number (`d = n` is false). A DATE has a key of its own.
/// * a TEXT never met a TIMESTAMP or a DATE: `logs l JOIN days d ON l.day =
///   d.d` had no row where `l.day = d.d` reads the text as a date. A text is
///   read as a timestamp or a date when the other key column is one
///   (`semantics::JoinKeyRule`); a text that does not read keeps a key of
///   its own.
///
/// A TIMESTAMP is keyed by its microseconds — the number it equals an integer
/// by (`Value::eq`) — or, when the other key column is a DATE, by its day:
/// the two compare by the day of the timestamp.
///
/// Two values share a key whenever `=` says they are equal.
pub(crate) fn join_hash_key(value: &Value, rule: JoinKeyRule) -> Option<JoinHashKey> {
    const DAY_MICROS: i64 = 86_400_000_000;
    match value {
        Value::Integer(i) => Some(JoinHashKey::of_int(*i)),
        Value::Bool(b) => Some(JoinHashKey::of_int(*b as i64)),
        Value::Float(f) => Some(JoinHashKey::Numeric(crate::types::canonical_float_bits(*f))),
        Value::Text(s) => match rule {
            JoinKeyRule::TextAsStamp => crate::types::Timestamp::parse_iso(s.as_str())
                .map(|t| JoinHashKey::of_int(t.as_micros())),
            JoinKeyRule::TextAsDay => {
                crate::types::Date::parse(s.as_str()).map(|d| JoinHashKey::Day(d.days() as i64))
            }
            _ => Some(JoinHashKey::Text(s.to_string())),
        },
        Value::Null => None, // SQL: NULL != NULL in joins
        Value::Timestamp(t) => Some(if rule == JoinKeyRule::StampByDay {
            JoinHashKey::Day(t.as_micros().div_euclid(DAY_MICROS))
        } else {
            JoinHashKey::of_int(t.as_micros())
        }),
        Value::Date(d) => Some(JoinHashKey::Day(d.days() as i64)),
        Value::Blob(b) => Some(JoinHashKey::Blob(b.as_slice().to_vec())),
        _ => None,
    }
}

/// 🔴 0.18.8: the key of the joins that hash on the value itself — the
/// multi-way chain, a `HashMap<Value, _>`; the rule of `join_hash_key` in the
/// one form `Value` can hash by. A BOOLEAN is the integer 1 or 0 (`Value::eq`
/// does not know that; `=` does); with a DATE on the other side a TIMESTAMP is
/// the date of its day; with a TIMESTAMP or a DATE on the other side a TEXT is
/// the timestamp or date it reads as. Everything else is the value as it is:
/// `Value::hash` and `Value::eq` already agree on integers and floats (a
/// `-0.0`, an integer that is exactly a float) and on a TIMESTAMP with its
/// microseconds.
pub(crate) fn join_set_key(
    value: &Value,
    rule: JoinKeyRule,
) -> Option<std::borrow::Cow<'_, Value>> {
    const DAY_MICROS: i64 = 86_400_000_000;
    match value {
        Value::Null => None, // SQL: NULL != NULL in joins
        Value::Bool(b) => Some(std::borrow::Cow::Owned(Value::Integer(*b as i64))),
        Value::Timestamp(t) if rule == JoinKeyRule::StampByDay => {
            Some(std::borrow::Cow::Owned(Value::Date(
                crate::types::Date::from_days(t.as_micros().div_euclid(DAY_MICROS) as i32),
            )))
        }
        Value::Text(s) => match rule {
            JoinKeyRule::TextAsStamp => crate::types::Timestamp::parse_iso(s.as_str())
                .map(|t| std::borrow::Cow::Owned(Value::Timestamp(t))),
            JoinKeyRule::TextAsDay => crate::types::Date::parse(s.as_str())
                .map(|d| std::borrow::Cow::Owned(Value::Date(d))),
            _ => None,
        }
        // a text that does not read as the other side's type keeps its own key
        .or(Some(std::borrow::Cow::Borrowed(value))),
        other => Some(std::borrow::Cow::Borrowed(other)),
    }
}

/// The column of a joined row that a SELECT item names; `combined` holds every
/// column as `table.column`, `taken` the ones items before this one took.
/// 🔴 0.18.8: a qualified name names one column, and selecting it twice is
/// fine (`SELECT c.k AS a, c.k AS b`). The second item used to find its column
/// "taken" and settle for a column of the other table with the same bare name
/// (`b.k` for `c.k`), or fail with "Column not found" where there was none
/// (`SELECT c.v AS a, c.v AS b`). A bare name still takes the first column no
/// item before it took.
fn join_named_column(
    combined: &[String],
    taken: &std::collections::HashSet<usize>,
    name: &str,
) -> Option<usize> {
    combined.iter().position(|c| c == name).or_else(|| {
        let bare = name.rsplit('.').next().unwrap_or(name);
        combined
            .iter()
            .enumerate()
            .find(|(i, c)| !taken.contains(i) && c.rsplit('.').next().unwrap_or(c) == bare)
            .map(|(i, _)| i)
    })
}

/// 两表 JOIN 快路径的 ORDER BY 键 —— 都在合并行（两表全列、列名带表前缀）上取值。
#[derive(Clone)]
enum JoinOrderKey {
    /// 合并行的列下标（表列；`SELECT *` 时是第 i 个输出列）
    Combined(usize),
    /// SELECT 列表第 i 项是表达式，键取它的值（被输出列名 / 别名 / 序号引用）
    ItemExpr(usize),
    /// 在合并行上求值的 ORDER BY 表达式
    Expr(Expr),
}

/// The schema of a joined row on the two-table fast paths: the left table's
/// columns under the left prefix, then the right table's under the right
/// prefix.
fn positional_combined_schema(
    lschema: &TableSchema,
    lprefix: &str,
    rschema: &TableSchema,
    rprefix: &str,
) -> TableSchema {
    let lncol = lschema.columns.len();
    let mut s: TableSchema = (*lschema).clone();
    for c in &mut s.columns {
        c.name = format!("{}.{}", lprefix, c.name);
    }
    let mut rcols: Vec<_> = rschema.columns.clone();
    for c in &mut rcols {
        c.name = format!("{}.{}", rprefix, c.name);
        c.position += lncol;
    }
    s.columns.extend(rcols);
    s.rebuild_column_map();
    s
}

/// The columns of `schema` at `positions` (ascending), numbered from 0 — the
/// layout of rows a projected scan returns.
pub(super) fn positional_projected_schema(
    schema: &TableSchema,
    positions: &[usize],
) -> TableSchema {
    let mut s: TableSchema = (*schema).clone();
    s.columns = positions
        .iter()
        .enumerate()
        .map(|(i, &p)| {
            let mut c = schema.columns[p].clone();
            c.position = i;
            c
        })
        .collect();
    s.rebuild_column_map();
    s
}

/// One side's columns under its prefix — the layout of that table's own rows,
/// which [`positional_combined_schema`] gives the two sides together.
fn positional_side_schema(schema: &TableSchema, prefix: &str) -> TableSchema {
    let mut s: TableSchema = (*schema).clone();
    for c in &mut s.columns {
        c.name = format!("{}.{}", prefix, c.name);
    }
    s.rebuild_column_map();
    s
}

/// A conjunct of a WHERE that names the columns of one side of a join only
/// (`try_positional_inner_join`), applied to that side's rows before the join.
enum SidePred<'a> {
    /// `col op literal`: the column's position among the side's rows.
    Cmp(usize, crate::sql::ast::BinaryOperator, Value),
    /// Any other shape, evaluated as the WHERE is after the join.
    Expr(&'a Expr),
}

impl SidePred<'_> {
    /// Whether the conjunct is TRUE on `row` — as the WHERE after the join
    /// reads it (`schema`: the side's columns under its prefix).
    fn holds(&self, row: &[Value], schema: Option<&TableSchema>) -> bool {
        match self {
            SidePred::Cmp(pos, op, lit) => apply_op_value(op, row.get(*pos), lit),
            SidePred::Expr(e) => matches!(
                QueryExecutor::eval_expr_on_row(e, row, schema.expect("the side's schema")),
                Ok(Value::Bool(true))
            ),
        }
    }
}

impl QueryExecutor {
    /// Shared JOIN result finalization: the other conjuncts of `ON` + WHERE
    /// filter + ORDER BY + projection + DISTINCT + OFFSET/LIMIT.
    /// Used by both the hash-join and PK-index-join paths to avoid code duplication.
    fn finalize_join_result(
        &self,
        stmt: &SelectStmt,
        joined: Vec<Vec<Value>>,
        combined_cols: &[String],
        order_keys: &[(JoinOrderKey, bool, Option<bool>)],
        lschema: &TableSchema,
        rschema: &TableSchema,
        lprefix: &str,
        rprefix: &str,
        on_residual: Option<&Expr>,
    ) -> Result<QueryResult> {
        use crate::sql::ast::SelectColumn;
        let combined_schema = || positional_combined_schema(lschema, lprefix, rschema, rprefix);
        // Apply WHERE on the combined (pre-projection) rows if present — and
        // first the rest of `ON` (🔴 0.18.8): a condition of the join, as much
        // as `WHERE` is one of the query.
        let filtered_joined = if on_residual.is_some() || stmt.where_clause.is_some() {
            let temp_schema = combined_schema();
            joined
                .into_iter()
                .filter(|row| {
                    on_residual.is_none_or(|r| {
                        matches!(
                            Self::eval_expr_on_row(r, row, &temp_schema),
                            Ok(Value::Bool(true))
                        )
                    }) && stmt.where_clause.as_ref().is_none_or(|wc| {
                        matches!(
                            Self::eval_expr_on_row(wc, row, &temp_schema),
                            Ok(Value::Bool(true))
                        )
                    })
                })
                .collect::<Vec<_>>()
        } else {
            joined
        };

        // 🔑 ORDER BY 在投影之前、合并行（两表全列）上求值：键可以是没投影的
        // 表列（`ORDER BY b.id`）、表达式（`ORDER BY a.v + b.w`）、输出列名 /
        // 别名 / 序号。键的解析见 `join_order_keys`；此前这条路径只认
        // "合并行里唯一命中的列名"，其余键静默跳过 —— `ORDER BY a.v + b.w`、
        // `ORDER BY 2` 的 JOIN 结果根本不排序，显式 NULLS FIRST/LAST 也被忽略。
        let needs_schema = order_keys
            .iter()
            .any(|(k, _, _)| !matches!(k, JoinOrderKey::Combined(_)));
        let schema = needs_schema.then(combined_schema);
        let mut keyed: Vec<(Vec<Value>, Vec<Value>)> = filtered_joined
            .into_iter()
            .map(|row| {
                let keys = order_keys
                    .iter()
                    .map(|(k, _, _)| self.join_order_key_value(k, &row, stmt, schema.as_ref()))
                    .collect::<Result<Vec<_>>>()?;
                Ok((keys, row))
            })
            .collect::<Result<Vec<_>>>()?;
        keyed.sort_by(|a, b| {
            for (i, (_, asc, nulls_first)) in order_keys.iter().enumerate() {
                let cmp = order_key_cmp(&a.0[i], &b.0[i], *asc, *nulls_first);
                if cmp != std::cmp::Ordering::Equal {
                    return cmp;
                }
            }
            std::cmp::Ordering::Equal
        });
        let filtered_joined: Vec<Vec<Value>> = keyed.into_iter().map(|(_, row)| row).collect();

        // Resolve output columns.
        let (column_names, projected_rows) = if stmt.columns.len() == 1
            && matches!(stmt.columns[0], SelectColumn::Star)
        {
            let names: Vec<String> = combined_cols
                .iter()
                .map(|c| c.rsplit('.').next().unwrap_or(c).to_string())
                .collect();
            (names, filtered_joined)
        } else {
            let mut col_indices: Vec<Option<usize>> = Vec::new();
            let mut out_names: Vec<String> = Vec::new();
            // (输出位置, 表达式) —— SELECT 列表里没起别名的表达式
            let mut expr_cols: Vec<(usize, &crate::sql::ast::Expr)> = Vec::new();
            // Track which combined_cols indices have already been claimed by a
            // previous SELECT column. This prevents two SELECT columns from
            // matching the same combined_col when bare names are ambiguous
            // (e.g. SELECT a.name, b.name where both have suffix "name").
            let mut claimed: std::collections::HashSet<usize> = std::collections::HashSet::new();
            for sc in &stmt.columns {
                match sc {
                    SelectColumn::QualifiedStar(q) => {
                        return Err(MoteDBError::Query(format!(
                            "SELECT {}.* is not supported on this join path",
                            q
                        )));
                    }
                    SelectColumn::Star => {
                        for (i, name) in combined_cols.iter().enumerate() {
                            col_indices.push(Some(i));
                            // 与单个 `SELECT *` 一致: 不带表前缀
                            out_names.push(name.rsplit('.').next().unwrap_or(name).to_string());
                        }
                    }
                    SelectColumn::Column(name) => {
                        let bare = name.rsplit('.').next().unwrap_or(name);
                        // 🔑 combined_cols are table-qualified ("a.name", "b.val").
                        // A qualified name is that column; a bare one the first
                        // not taken yet (see `join_named_column`).
                        if let Some(p) = join_named_column(combined_cols, &claimed, name) {
                            claimed.insert(p);
                            col_indices.push(Some(p));
                            // JOIN 的约定: 列按列名输出、不带表前缀（`b.id` → `id`）
                            out_names.push(bare.to_string());
                        } else {
                            // 两张表里都没有这一列: 是错误，不是一列 NULL
                            return Err(MoteDBError::ColumnNotFound(name.clone()));
                        }
                    }
                    SelectColumn::ColumnWithAlias(name, alias) => {
                        if let Some(p) = join_named_column(combined_cols, &claimed, name) {
                            claimed.insert(p);
                            col_indices.push(Some(p));
                            out_names.push(alias.clone());
                        } else {
                            return Err(MoteDBError::ColumnNotFound(name.clone()));
                        }
                    }
                    SelectColumn::Expr(expr, alias) => {
                        col_indices.push(None);
                        out_names.push(
                            alias
                                .clone()
                                .unwrap_or_else(|| format!("expr_{}", out_names.len())),
                        );
                        expr_cols.push((out_names.len() - 1, expr));
                    }
                }
            }
            // 🔴 SELECT 列表里的表达式在合并行（两表全列，列名带表前缀）上求值。
            // 此前这一臂只登记"无来源列"，表达式一律输出 NULL、列名叫
            // `expr` —— `SELECT a.x + b.y FROM a JOIN b …` 静默得到整列 NULL。
            let expr_schema = (!expr_cols.is_empty()).then(combined_schema);
            let proj = filtered_joined
                .into_iter()
                .map(|row| {
                    let mut out: Vec<Value> = col_indices
                        .iter()
                        .map(|&oi| oi.and_then(|i| row.get(i)).cloned().unwrap_or(Value::Null))
                        .collect();
                    if let Some(schema) = &expr_schema {
                        for (pos, expr) in &expr_cols {
                            out[*pos] = self.eval_projected_expr(expr, &row, schema)?;
                        }
                    }
                    Ok(out)
                })
                .collect::<Result<Vec<_>>>()?;
            (out_names, proj)
        };

        // 🔴 DISTINCT 作用在投影后的输出行上。此前这条路径把 DISTINCT 整个
        // 丢了：`SELECT DISTINCT t.g, u.g FROM t JOIN u ON …` 返回全部 join 行。
        let final_rows = if stmt.distinct {
            StreamingQueryResult::apply_distinct(projected_rows)
        } else {
            projected_rows
        };

        // Apply OFFSET/LIMIT.
        let offset = stmt.offset.unwrap_or(0);
        let limit = stmt.limit;
        let final_rows: Vec<Vec<Value>> = final_rows
            .into_iter()
            .skip(offset)
            .take(limit.unwrap_or(usize::MAX))
            .collect();

        Ok(QueryResult::Select {
            columns: column_names,
            rows: final_rows,
        })
    }

    /// ORDER BY 键在一条合并行上的取值。
    fn join_order_key_value(
        &self,
        key: &JoinOrderKey,
        row: &[Value],
        stmt: &SelectStmt,
        schema: Option<&TableSchema>,
    ) -> Result<Value> {
        Ok(match key {
            JoinOrderKey::Combined(i) => row.get(*i).cloned().unwrap_or(Value::Null),
            JoinOrderKey::ItemExpr(i) => {
                let schema = schema.expect("expression keys build the combined schema");
                match stmt.columns.get(*i) {
                    Some(crate::sql::ast::SelectColumn::Expr(e, _)) => {
                        self.eval_projected_expr(e, row, schema)?
                    }
                    _ => Value::Null,
                }
            }
            JoinOrderKey::Expr(e) => {
                let schema = schema.expect("expression keys build the combined schema");
                self.eval_projected_expr(e, row, schema)?
            }
        })
    }

    /// 把 `stmt.order_by` 的每个键解析成合并行上的取值方式。解析不了的键
    /// （不存在的列、两表里都有的裸名、引用别名 / 子查询的表达式）返回 None
    /// —— 调用方放弃快路径，交给通用路径。
    fn join_order_keys(
        stmt: &SelectStmt,
        combined_cols: &[String],
    ) -> Option<Vec<(JoinOrderKey, bool, Option<bool>)>> {
        use crate::sql::ast::SelectColumn;
        let Some(order_by) = stmt.order_by.as_ref() else {
            // 🔴 0.18.8: no `ORDER BY` is no key to resolve — it returned `None`
            // here, and the two-table fast path declined *every* join without
            // an `ORDER BY`: those went down the general path (a `SqlRow` per
            // side, one `HashMap` per joined row) — a 100K-row self join took
            // 347 ms against 20 ms, a join on a non-key column 2.2 s against
            // 0.27 s.
            return Some(Vec::new());
        };
        fn bare(s: &str) -> &str {
            s.rsplit('.').next().unwrap_or(s)
        }
        // 合并行里的列：限定名精确匹配，裸名只认唯一命中
        let combined_pos = |name: &str| -> Option<usize> {
            if let Some(i) = combined_cols.iter().position(|c| c == name) {
                return Some(i);
            }
            let b = bare(name);
            let mut hits = combined_cols
                .iter()
                .enumerate()
                .filter(|(_, c)| bare(c) == b)
                .map(|(i, _)| i);
            let first = hits.next()?;
            if hits.next().is_some() {
                None
            } else {
                Some(first)
            }
        };
        let star_only = stmt.columns.len() == 1 && matches!(stmt.columns[0], SelectColumn::Star);
        // 输出列名 —— 与 finalize_join_result 的投影规则一致：列按裸名、别名照写
        let out_name = |i: usize| -> String {
            if star_only {
                return bare(&combined_cols[i]).to_string();
            }
            match &stmt.columns[i] {
                SelectColumn::Column(n) => bare(n).to_string(),
                SelectColumn::ColumnWithAlias(_, a) | SelectColumn::Expr(_, Some(a)) => a.clone(),
                _ => String::new(),
            }
        };
        // SELECT 列表第 i 项的取值方式
        let item_key = |i: usize| -> Option<JoinOrderKey> {
            if star_only {
                return Some(JoinOrderKey::Combined(i));
            }
            match &stmt.columns[i] {
                SelectColumn::Column(n) | SelectColumn::ColumnWithAlias(n, _) => {
                    Some(JoinOrderKey::Combined(combined_pos(n)?))
                }
                SelectColumn::Expr(e, _) => {
                    let mut names = Vec::new();
                    if !Self::join_expr_columns(e, &mut names)
                        || !names.iter().all(|n| combined_pos(n).is_some())
                    {
                        return None;
                    }
                    Some(JoinOrderKey::ItemExpr(i))
                }
                _ => None,
            }
        };
        let n_out = if star_only {
            combined_cols.len()
        } else {
            stmt.columns.len()
        };
        let mut keys = Vec::with_capacity(order_by.len());
        for ob in order_by {
            let key = match &ob.expr {
                Expr::Column(cn) => {
                    // 输出列名优先：别名（`SELECT b.w AS v … ORDER BY v` 排的是
                    // b.w，不是表列 a.v / b.v）；两个输出列同名则是歧义
                    let out_hits: Vec<usize> = (0..n_out).filter(|&i| out_name(i) == *cn).collect();
                    match out_hits.as_slice() {
                        [] => JoinOrderKey::Combined(combined_pos(cn)?),
                        [i] => item_key(*i)?,
                        _ => return None,
                    }
                }
                // 序号
                Expr::Literal(Value::Integer(n)) => {
                    let i = usize::try_from(*n).ok()?.checked_sub(1)?;
                    if i >= n_out {
                        return None;
                    }
                    item_key(i)?
                }
                other => {
                    if Self::is_aggregate_expr(other) || Self::expr_contains_window(other) {
                        return None;
                    }
                    let mut names = Vec::new();
                    if !Self::join_expr_columns(other, &mut names)
                        || !names.iter().all(|n| combined_pos(n).is_some())
                    {
                        return None;
                    }
                    JoinOrderKey::Expr(other.clone())
                }
            };
            // 🔴 距离键（见 `distance_key_nulls_last`）: 没有向量（点）的行算出来是
            // NULL, 排在所有有距离的行之后
            let distance = match &key {
                JoinOrderKey::Expr(e) => is_distance_expr(e),
                JoinOrderKey::ItemExpr(i) => matches!(
                    stmt.columns.get(*i),
                    Some(SelectColumn::Expr(e, _)) if is_distance_expr(e)
                ),
                JoinOrderKey::Combined(_) => false,
            };
            let nulls_first = if distance && ob.nulls_first.is_none() {
                Some(false)
            } else {
                ob.nulls_first
            };
            keys.push((key, ob.asc, nulls_first));
        }
        Some(keys)
    }

    /// 收集"纯"表达式（列、字面量、标量运算与函数）里引用的列名。遇到子查询、
    /// 窗口、索引谓词这些不能在合并行上直接求值的节点返回 false。
    fn join_expr_columns(expr: &Expr, out: &mut Vec<String>) -> bool {
        match expr {
            Expr::Column(n) => {
                out.push(n.clone());
                true
            }
            Expr::Literal(_) | Expr::Parameter(_) => true,
            Expr::UnaryOp { expr, .. } => Self::join_expr_columns(expr, out),
            Expr::BinaryOp { left, right, .. } => {
                Self::join_expr_columns(left, out) && Self::join_expr_columns(right, out)
            }
            Expr::FunctionCall { args, .. } => args.iter().all(|a| Self::join_expr_columns(a, out)),
            Expr::In { expr, list, .. } => {
                Self::join_expr_columns(expr, out)
                    && list.iter().all(|e| Self::join_expr_columns(e, out))
            }
            Expr::InHashset { expr, .. } => Self::join_expr_columns(expr, out),
            Expr::Like { expr, pattern, .. } => {
                Self::join_expr_columns(expr, out) && Self::join_expr_columns(pattern, out)
            }
            Expr::IsNull { expr, .. } => Self::join_expr_columns(expr, out),
            Expr::Between {
                expr, low, high, ..
            } => {
                Self::join_expr_columns(expr, out)
                    && Self::join_expr_columns(low, out)
                    && Self::join_expr_columns(high, out)
            }
            Expr::Case { whens, else_expr } => {
                whens.iter().all(|(c, v)| {
                    Self::join_expr_columns(c, out) && Self::join_expr_columns(v, out)
                }) && else_expr
                    .as_deref()
                    .is_none_or(|e| Self::join_expr_columns(e, out))
            }
            _ => false,
        }
    }

    /// Positional INNER JOIN fast path: scans both tables as Vec<Value> rows,
    /// builds a hash table on the join column, probes, and concatenates — all
    /// without converting to SqlRow(HashMap). Returns None if the query is too
    /// complex for this path (e.g. column not found).
    ///
    /// 🔴 0.18.8: `on_residual` — the other conjuncts of an `ON` that is an
    /// equality AND more (`ON a.k = b.k AND a.v > b.v`). Such an `ON` used to
    /// keep this path out and land on the general one, where a conjunct naming
    /// both sides means the nested loop: every pair of rows combined and
    /// evaluated. The equality picks the pairs here; the rest is evaluated on
    /// each joined row, as `WHERE` is.
    pub(super) fn try_positional_inner_join(
        &self,
        stmt: &SelectStmt,
        ltable: &str,
        lalias: Option<&str>,
        rtable: &str,
        ralias: Option<&str>,
        lcol_full: &str,
        rcol_full: &str,
        on_residual: Option<&Expr>,
        join_type: JoinType,
    ) -> Result<Option<QueryResult>> {
        // 🚀 0.18.9: LEFT / RIGHT JOIN take this path too. They used to pay
        // the general one for every statement — a `SqlRow` (a map keyed by a
        // freshly built qualified `String` per cell) for every row of both
        // tables, then `combine_rows` per joined row: 90–100 ms against
        // 10–15 ms here for 32768 × 32768 rows (one machine, minimum of five
        // runs). `keep_unmatched` says the rows of the
        // left side without a match are kept, the right side's columns NULL.
        // A RIGHT JOIN is the LEFT JOIN of the two sides the other way round:
        // the roles below are (kept side, nullable side) = (right table, left
        // table); the output keeps the left table's columns first, as written.
        let (keep_unmatched, swap_output) = match join_type {
            JoinType::Inner => (false, false),
            JoinType::Left => (true, false),
            JoinType::Right => (true, true),
            _ => return Ok(None),
        };
        let (ltable, lalias, rtable, ralias) = if swap_output {
            (rtable, ralias, ltable, lalias)
        } else {
            (ltable, lalias, rtable, ralias)
        };
        let lprefix = lalias.unwrap_or(ltable);
        let rprefix = ralias.unwrap_or(rtable);

        // 这条路径只实现 "WHERE + 投影 + ORDER BY + DISTINCT + OFFSET/LIMIT"。
        // LATEST BY、窗口函数、SELECT / WHERE 里的子查询交给通用路径 —— 此前
        // LATEST BY 被静默丢掉，窗口 / 子查询按位置求值失败后被当成不匹配。
        //
        // 🔴 0.18.8: 按行号查索引的谓词（KNN_SEARCH、ST_KNN_3D、ST_RADIUS_3D、
        // ST_WITHIN_3D 及 st_distance 一族）同理 —— 通用 JOIN 路径让每一侧带着
        // 自己的行号判定成员; 这里的位置求值器对它们只会报错: 在 WHERE 里被当成
        // "不匹配"（0 行），在 SELECT 列表里就是那个错误。此前这类语句只是碰巧
        // 进不来 —— ON 必须写成"左表的列在前"才走这条路径。MATCH 按行内文本
        // 分词匹配，位置求值器认得它，不受此限。
        let needs_index = Self::expr_needs_index_rows;
        if stmt.latest_by.is_some()
            || Self::stmt_has_window(stmt)
            || stmt
                .columns
                .iter()
                .any(|c| matches!(c, SelectColumn::Expr(e, _) if Self::expr_contains_subquery(e)))
            || stmt
                .where_clause
                .as_ref()
                .is_some_and(Self::expr_contains_subquery)
            || stmt.where_clause.as_ref().is_some_and(needs_index)
            || stmt
                .order_by
                .iter()
                .flatten()
                .any(|ob| needs_index(&ob.expr))
            || stmt
                .columns
                .iter()
                .any(|c| matches!(c, SelectColumn::Expr(e, _) if needs_index(e)))
            // The other conjuncts of `ON` are evaluated here as `WHERE` is —
            // the same two things are out of this path's reach.
            || on_residual.is_some_and(|r| {
                Self::expr_contains_subquery(r) || Self::expr_any(r, &|x| needs_index(x))
            })
        {
            return Ok(None);
        }

        // 🔴 0.18.8: a qualified join column has to name one of the two sides
        // (`ON a.k = b.k`, either order). The prefix was stripped without a
        // look: `ON a.k = c.k`, `c` not in this FROM, joined the two tables on
        // their bare `k`. Decline → the general path evaluates the condition.
        let names_side = |q: &str, prefix: &str, table: &str| {
            q.eq_ignore_ascii_case(prefix) || q.eq_ignore_ascii_case(table)
        };
        let qualifiers = (
            lcol_full.split_once('.').map(|(q, _)| q),
            rcol_full.split_once('.').map(|(q, _)| q),
        );
        let (as_written, reversed) = match qualifiers {
            (Some(lq), Some(rq)) => (
                names_side(lq, lprefix, ltable) && names_side(rq, rprefix, rtable),
                names_side(lq, rprefix, rtable) && names_side(rq, lprefix, ltable),
            ),
            _ => (false, false),
        };
        if matches!(qualifiers, (Some(_), Some(_))) && !(as_written || reversed) {
            return Ok(None);
        }

        let lschema = match self.db.get_table_schema(ltable) {
            Ok(s) => s,
            Err(_) => return Ok(None),
        };
        let rschema = match self.db.get_table_schema(rtable) {
            Ok(s) => s,
            Err(_) => return Ok(None),
        };

        // 🔴 0.18.8: the pair comes in the order it is written, and the two
        // sides were not told apart: `FROM t JOIN u ON u.t_id = t.id` looked
        // for `t_id` in the left table `t`, found nothing, and declined — every
        // join with the right table's column written first went down the
        // general path (215 ms for a 100K × 100K join, 20 ms on this path).
        // The qualifiers say which side a column is on; bare names are looked
        // up in the two schemas.
        let reversed = if as_written {
            false
        } else if reversed {
            true
        } else {
            let has = |schema: &TableSchema, name: &str| {
                schema
                    .get_column_position(name.rsplit('.').next().unwrap_or(name))
                    .is_some()
            };
            !(has(&lschema, lcol_full) && has(&rschema, rcol_full))
                && has(&rschema, lcol_full)
                && has(&lschema, rcol_full)
        };
        let (lcol_full, rcol_full) = if reversed {
            (rcol_full, lcol_full)
        } else {
            (lcol_full, rcol_full)
        };
        // Resolve the bare join column names (strip table prefix).
        let lcol_bare = lcol_full.rsplit('.').next().unwrap_or(lcol_full);
        let rcol_bare = rcol_full.rsplit('.').next().unwrap_or(rcol_full);

        let lcol_pos = match lschema.get_column_position(lcol_bare) {
            Some(p) => p,
            None => return Ok(None),
        };
        let rcol_pos = match rschema.get_column_position(rcol_bare) {
            Some(p) => p,
            None => return Ok(None),
        };

        // 🚀 0.18.9: only the columns the statement names are decoded. The
        // two tables were scanned whole — a join of two tables that carry a
        // VECTOR or a TEXT column decoded both in full for every statement,
        // `SELECT a.id FROM a JOIN b ON a.id = b.id` included (`join_needed_columns`
        // lists what a statement can read; a `*` or a node it does not know
        // keeps every column). A bare name that both tables have is kept on
        // both, as the statement may name either.
        let on_extra: Vec<&Expr> = on_residual.iter().copied().collect();
        let needed_cols = Self::join_needed_columns(stmt, &on_extra, &[lcol_bare, rcol_bare]);
        // 🔴 0.18.9: a dropped column (`ALTER TABLE … DROP COLUMN`) is not
        // among them — `SELECT * FROM a JOIN b …` listed it, with the values
        // it held before the drop, where a single-table `SELECT * FROM a`
        // does not.
        let project = |schema: &TableSchema| -> Vec<usize> {
            schema
                .columns
                .iter()
                .enumerate()
                .filter(|(_, c)| {
                    !c.dropped
                        && needed_cols
                            .as_ref()
                            .is_none_or(|names| names.contains(c.name.as_str()))
                })
                .map(|(i, _)| i)
                .collect()
        };
        let lproj = project(&lschema);
        let rproj = project(&rschema);
        // The tables' columns as the rows of this path hold them: the left
        // table's projected; the right table's whole on the lookup route (its
        // rows come from the column store under the key), projected on the
        // hash route.
        let whole = |proj: &[usize], schema: &TableSchema| proj.len() == schema.columns.len();
        let lschema_p = if whole(&lproj, &lschema) {
            (*lschema).clone()
        } else {
            positional_projected_schema(&lschema, &lproj)
        };
        let rschema_p = if whole(&rproj, &rschema) {
            (*rschema).clone()
        } else {
            positional_projected_schema(&rschema, &rproj)
        };
        let lcol_pos_p = match lschema_p.get_column_position(lcol_bare) {
            Some(p) => p,
            None => return Ok(None),
        };
        let rcol_pos_p = match rschema_p.get_column_position(rcol_bare) {
            Some(p) => p,
            None => return Ok(None),
        };

        // Column names of the concatenated rows (left table's, then right
        // table's — for a RIGHT JOIN in the statement's order: its left table
        // first).
        let lcols: Vec<String> = lschema_p
            .columns
            .iter()
            .map(|c| format!("{}.{}", lprefix, c.name))
            .collect();
        let rcols: Vec<String> = rschema_p
            .columns
            .iter()
            .map(|c| format!("{}.{}", rprefix, c.name))
            .collect();
        let combined_cols: Vec<String> = if swap_output {
            rcols.into_iter().chain(lcols).collect()
        } else {
            lcols.into_iter().chain(rcols).collect()
        };
        // A joined row, in that layout: the left row as held, the right row's
        // columns at `rpos` (see the two routes); and the two sides as the
        // layout has them (what the finalization resolves names against).
        let combine = |lrow: &[Value], rrow: &[Value], rpos: &[usize]| -> Vec<Value> {
            let mut combined = Vec::with_capacity(lrow.len() + rpos.len());
            if swap_output {
                combined.extend(rpos.iter().map(|&p| rrow[p].clone()));
                combined.extend_from_slice(lrow);
            } else {
                combined.extend_from_slice(lrow);
                combined.extend(rpos.iter().map(|&p| rrow[p].clone()));
            }
            combined
        };
        let (out_lschema, out_lprefix, out_rschema, out_rprefix) = if swap_output {
            (rschema_p.clone(), rprefix, lschema_p.clone(), lprefix)
        } else {
            (lschema_p.clone(), lprefix, rschema_p.clone(), rprefix)
        };
        // With a kept side the other conjuncts of `ON` decide here whether a
        // pair is a match: a kept row whose pairs all fail them has no match.
        let residual_schema = (keep_unmatched && on_residual.is_some()).then(|| {
            positional_combined_schema(&out_lschema, out_lprefix, &out_rschema, out_rprefix)
        });
        let pair_matches = |row: &[Value]| match (&residual_schema, on_residual) {
            (Some(schema), Some(r)) => matches!(
                Self::eval_expr_on_row(r, row, schema),
                Ok(Value::Bool(true))
            ),
            _ => true,
        };
        let null_right: Vec<Value> = if keep_unmatched {
            vec![Value::Null; rschema_p.columns.len()]
        } else {
            Vec::new()
        };
        // ORDER BY 的每个键都要能在合并行上取值，否则这条路径给不出正确的顺序
        let order_keys = match Self::join_order_keys(stmt, &combined_cols) {
            Some(k) => k,
            None => return Ok(None),
        };
        // 🔑 早停只在 "纯 join + LIMIT" 时成立：WHERE / ORDER BY / DISTINCT 都要
        // 先看到完整的 join 结果；带 OFFSET 时要凑够 OFFSET + LIMIT 行（此前
        // 凑够 LIMIT 行就停，`LIMIT 5 OFFSET 3` 只剩 2 行）。`ON` 的其余合取在连接
        // 之后才判（见 `on_residual`）—— 那之前凑够的不算。
        let early_break_ok = stmt.where_clause.is_none()
            && stmt.order_by.is_none()
            && !stmt.distinct
            && on_residual.is_none();
        let needed = stmt
            .offset
            .unwrap_or(0)
            .saturating_add(stmt.limit.unwrap_or(usize::MAX));

        // 🔑 PERF: PK-index nested-loop JOIN. When the right (inner) table's
        // join column is its PK and it uses ColSegmentStore, we can do O(K·log N)
        // PK lookups instead of scanning all N inner rows. For LIMIT 100 on a
        // 20K-row inner table, this is 100 binary searches vs 20K row decodes.
        // The outer (left) table is still fully scanned (but can early-stop
        // at LIMIT).
        // 🔴 0.18.8: the right table's join column has to be its INTEGER
        // primary key — the tables whose rows are kept under the key itself
        // (`pk_key`) — and the left key column an integer one. A TEXT, FLOAT,
        // BOOL, TIMESTAMP or DATE key had no key here: `orders JOIN customers
        // ON orders.customer_id = customers.id` with a TEXT primary key
        // returned no row (3 on the general path). Every other key type takes
        // the hash path below.
        // 🔑 单表谓词下推 (同多路 join): 扫描侧过滤, 避免全表叉积后过滤。
        // The driver of either route below: the left table's rows, less those
        // the WHERE rules out by their own columns — the same rows the WHERE
        // drops later. 🔴 0.18.8: the lookup route scanned the whole left table
        // and looked every row up by key before the WHERE was applied: `… JOIN
        // p ON c.cid = p.id WHERE c.cid < 2000` made 100 000 lookups for the
        // 2 000 rows that pass. 🔴 0.18.9: every conjunct of the WHERE that
        // names one side's columns only (`split_side_preds`), the right
        // side's too — on the lookup route they spare the lookups, on the
        // hash route the probes.
        //
        // The right table's conjuncts are read against the layout its rows
        // have on each route: whole on the lookup route, projected on the
        // hash route. A padded row is in the output's layout already.
        let side_preds = |rs: &TableSchema| {
            Self::split_side_preds(
                stmt.where_clause.as_ref(),
                &lschema_p,
                lprefix,
                rs,
                rprefix,
                keep_unmatched,
            )
        };
        let side_schema = |preds: &[SidePred], schema: &TableSchema, prefix: &str| {
            preds
                .iter()
                .any(|p| matches!(p, SidePred::Expr(_)))
                .then(|| positional_side_schema(schema, prefix))
        };
        let (lpd, rpd) = side_preds(&rschema);
        let lside_schema = side_schema(&lpd, &lschema_p, lprefix);
        let rident: Vec<usize> = (0..rproj.len()).collect();
        let lrows: Vec<(u64, Vec<Value>)> = self
            .scan_table_rows_fast_projected(ltable, &lschema, Some(&lproj))?
            .into_iter()
            .filter(|(_, row)| lpd.iter().all(|p| p.holds(row, lside_schema.as_ref())))
            .collect();

        let r_key_is_integer_pk =
            crate::database::pk_key::integer_pk_position(&rschema) == Some(rcol_pos);
        let l_key_is_integer = matches!(
            lschema.columns.get(lcol_pos).map(|c| &c.col_type),
            Some(ColumnType::Integer)
        );
        if r_key_is_integer_pk && l_key_is_integer && self.db.has_col_segment_store(rtable) {
            let rstore = self
                .db
                .get_or_create_col_segment_store(rtable, rschema.col_types())?;
            let _ = rstore.flush_buffer();
            let rtable_id = self.db.table_registry.get_table_id(rtable).unwrap_or(0) as u64;
            let capacity = stmt.limit.unwrap_or(lrows.len());
            let mut joined: Vec<Vec<Value>> = Vec::with_capacity(lrows.len().min(capacity));
            // The rows come whole from the store: their conjuncts are read
            // on that layout (`rpd`, `side_preds(&rschema)`), and the joined
            // row takes the projected columns of it (`rproj`).
            let rside_schema = side_schema(&rpd, &rschema, rprefix);

            for (_, lrow) in &lrows {
                if early_break_ok && joined.len() >= needed {
                    break;
                }
                let mut matched = false;
                // Resolve PK value → composite key for right table. A table of
                // an integer primary key keeps a row under the key itself
                // (`pk_key::pk_row_id`), AUTO_INCREMENT or not.
                // 🔴 0.18.8: a table that does not assign its keys used to
                // resolve the value in `pk_lookup` first — a bounded cache
                // (`pk_lookup_capacity`, 5000 rows by default), and a miss
                // was taken for "no such row". Past the capacity the join
                // answered with the last rows of the table only: 32768 rows
                // in `p`, `c JOIN p ON c.cid = p.id WHERE c.cid < 10` gave no
                // row, the same join with `ORDER BY c.cid LIMIT 5` gave the
                // first five ids from 27769 on.
                if let Some(Value::Integer(id)) = lrow.get(lcol_pos_p) {
                    let rkey =
                        (rtable_id << 32) | (crate::database::pk_key::pk_row_id(*id) & 0xFFFF_FFFF);
                    // Binary search in right table's row_map.
                    if let Some(rrow) = rstore.get(rkey) {
                        // 🔴 0.18.8: the row under a key counts only when it is
                        // the row of that key — the rule of every other lookup by
                        // key (`WHERE pk = v`, UPDATE, DELETE). A row written by
                        // an earlier release beyond the range is kept under the
                        // low bits of its key, and a negative key shares its place
                        // with one from 2^31 up; neither is the row that was asked
                        // for.
                        if crate::database::pk_key::row_has_pk(&rrow, rcol_pos, *id)
                            // 🔴 0.18.9: the WHERE's conjuncts on the right
                            // table's columns, before the pair is made.
                            && rpd.iter().all(|p| p.holds(&rrow, rside_schema.as_ref()))
                        {
                            let combined = combine(lrow, &rrow, &rproj);
                            if pair_matches(&combined) {
                                joined.push(combined);
                                matched = true;
                            }
                        }
                    }
                }
                // the kept side: a row without a match, the other side NULL
                if keep_unmatched && !matched {
                    joined.push(combine(lrow, &null_right, &rident));
                }
            }

            return Ok(Some(self.finalize_join_result(
                stmt,
                joined,
                &combined_cols,
                &order_keys,
                &out_lschema,
                &out_rschema,
                out_lprefix,
                out_rprefix,
                // With a kept side the other conjuncts of `ON` were applied
                // above, to the pairs alone: they are a condition of the join
                // and do not touch a kept row without a match.
                on_residual.filter(|_| !keep_unmatched),
            )?));
        }

        // 🔑 PERF: scan via ColSegmentStore (avoids the legacy
        // scan_table_rows_streaming path which triggers compaction). When either
        // join column is the PK, we could use index lookups instead of a full
        // scan — but for now, use ColSegmentStore's projected scan which only
        // decodes the join column + output columns (not all columns).
        // The previous code used scan_table_rows_streaming which materialized
        // ALL columns of ALL rows of BOTH tables — 2×N full-row decodes.
        // 🔴 0.18.9: the right table is scanned projected too (`rproj`), and
        // the WHERE's conjuncts on its columns are applied to its rows here
        // (`split_side_preds`), read on that layout.
        let (_, rpd) = side_preds(&rschema_p);
        let rside_schema = side_schema(&rpd, &rschema_p, rprefix);
        let rrows: Vec<(u64, Vec<Value>)> = self
            .scan_table_rows_fast_projected(rtable, &rschema, Some(&rproj))?
            .into_iter()
            .filter(|(_, row)| rpd.iter().all(|p| p.holds(row, rside_schema.as_ref())))
            .collect();

        // Build hash table on the smaller side (right) keyed by join column value.
        use std::collections::HashMap;
        // 🔴 0.18.8: the key of every hash join, `join_hash_key` — this path
        // had a copy of its own, which keyed a FLOAT by its bits and a BOOLEAN
        // by itself. How the two key columns compare — by the day of a
        // timestamp next to a date, a text read as a timestamp or a date — is
        // `JoinKeyRule`, from the two column types.
        let col_type =
            |schema: &TableSchema, pos: usize| schema.columns.get(pos).map(|c| c.col_type.clone());
        let key_rule = JoinKeyRule::of_columns(
            col_type(&lschema, lcol_pos).as_ref(),
            col_type(&rschema, rcol_pos).as_ref(),
        );
        let to_key = |v: &Value| join_hash_key(v, key_rule);
        let mut hash: HashMap<JoinHashKey, Vec<usize>> = HashMap::with_capacity(rrows.len());
        for (ri, (_, row)) in rrows.iter().enumerate() {
            if let Some(k) = row.get(rcol_pos_p).and_then(to_key) {
                hash.entry(k).or_default().push(ri);
            }
        }

        // Probe with the left side and concatenate matching rows.
        // 🔑 PERF: early-terminate when LIMIT is set — avoids probing all N
        // left rows when only K matches are needed. For LIMIT 100 on a 20K-row
        // table this cuts the probe loop from 20K to ~100 iterations.
        // 🔑 但 ORDER BY 存在时禁止早停: join 输出必须先收集全量再排序,
        // 截断 27 行再排序会让 LIMIT 边界取到错误的行 (differential fuzz:
        // ORDER BY i.id, t.id LIMIT 27 的最后一行与无 LIMIT 版本不一致)。
        let capacity = stmt.limit.unwrap_or(lrows.len());
        let mut joined: Vec<Vec<Value>> = Vec::with_capacity(lrows.len().min(capacity));
        for (_, lrow) in &lrows {
            if early_break_ok && joined.len() >= needed {
                break;
            }
            let mut matched = false;
            if let Some(k) = lrow.get(lcol_pos_p).and_then(to_key) {
                if let Some(matches) = hash.get(&k) {
                    for &ri in matches {
                        if early_break_ok && joined.len() >= needed {
                            break;
                        }
                        let rrow = &rrows[ri].1;
                        let combined = combine(lrow, rrow, &rident);
                        if !pair_matches(&combined) {
                            continue;
                        }
                        joined.push(combined);
                        matched = true;
                    }
                }
            }
            // the kept side: a row without a match, the other side NULL
            if keep_unmatched && !matched {
                joined.push(combine(lrow, &null_right, &rident));
            }
        }

        // Shared result finalization (WHERE + ORDER BY + projection + DISTINCT + paging).
        Ok(Some(self.finalize_join_result(
            stmt,
            joined,
            &combined_cols,
            &order_keys,
            &out_lschema,
            &out_rschema,
            out_lprefix,
            out_rprefix,
            // See the route above: with a kept side `ON`'s other conjuncts
            // were applied to the pairs alone.
            on_residual.filter(|_| !keep_unmatched),
        )?))
    }

    /// A predicate that is judged by the row's id (KNN_SEARCH, ST_KNN_3D,
    /// ST_WITHIN_3D, ST_RADIUS_3D, the `st_distance` family): the positional
    /// evaluator of the join fast paths cannot read one — it takes the row
    /// for a non-match.
    fn expr_needs_index_rows(e: &Expr) -> bool {
        match e {
            Expr::KnnSearch { .. }
            | Expr::StKnn3D { .. }
            | Expr::StWithin3D { .. }
            | Expr::StRadius3D { .. } => true,
            Expr::FunctionCall { name, .. } => matches!(
                name.to_lowercase().as_str(),
                "within_radius" | "st_distance" | "st_distance_3d"
            ),
            _ => false,
        }
    }

    /// Flatten a left-deep INNER-equi-join FROM chain into the base table
    /// plus its join steps. Returns None for non-Inner joins, right-nested
    /// joins, or a bare table.
    pub(super) fn flatten_left_deep_inner(
        from: &TableRef,
    ) -> Option<(
        (String, Option<String>),
        Vec<(String, Option<String>, Expr)>,
    )> {
        match from {
            TableRef::Table { name, alias } => Some(((name.clone(), alias.clone()), vec![])),
            TableRef::Join {
                left,
                right,
                join_type: JoinType::Inner,
                on_condition,
            } => {
                let (base, mut steps) = Self::flatten_left_deep_inner(left)?;
                match right.as_ref() {
                    TableRef::Table { name, alias } => {
                        steps.push((name.clone(), alias.clone(), on_condition.clone()));
                        Some((base, steps))
                    }
                    _ => None, // right side must be a plain table (left-deep)
                }
            }
            _ => None,
        }
    }

    /// 🚀 全乘积/链式 INNER JOIN 的 COUNT(*) 折叠。
    ///
    /// `SELECT COUNT(*) FROM a JOIN b ON 1=1` (无跨表约束) 曾走通用路径:
    /// 双侧物化 SqlRow + 每对 combine_rows 建 HashMap + eval — 20K×30K
    /// (6 亿对) 物化数分钟。当每步 ON 都是 (a) 常量表达式 或 (b) 只引用
    /// 单表列的 `col op literal` 谓词, 且 WHERE 亦全分解为单表谓词时,
    /// INNER join 的计数因式分解: 结果 = Π 各表 (过滤后) 行数 — 零物化,
    /// 复杂度 O(Σ N_i)。等值/跨表 ON decline (hash 路径已够快)。
    pub(super) fn try_join_count_fold(
        &self,
        stmt: &SelectStmt,
    ) -> Result<Option<(Vec<String>, Vec<Vec<Value>>)>> {
        use crate::sql::ast::{BinaryOperator, SelectColumn};
        if Self::is_in_transaction_tls() {
            return Ok(None); // 事务内 read-your-writes 语义留给通用路径
        }
        if stmt.group_by.is_some()
            || stmt.having.is_some()
            || stmt.distinct
            || stmt.latest_by.is_some()
        {
            return Ok(None);
        }
        // 恰好一个 COUNT(*)(无参或 *), 无其它输出列。
        if stmt.columns.len() != 1 {
            return Ok(None);
        }
        let agg_expr = match stmt.columns.first() {
            Some(SelectColumn::Expr(e, _)) => e,
            _ => return Ok(None),
        };
        let Expr::FunctionCall {
            name,
            args,
            distinct: false,
            ..
        } = agg_expr
        else {
            return Ok(None);
        };
        if !name.eq_ignore_ascii_case("COUNT") {
            return Ok(None);
        }
        let ok_arg = args.is_empty()
            || (args.len() == 1 && matches!(args.first(), Some(Expr::Column(c)) if c == "*"));
        if !ok_arg {
            return Ok(None);
        }
        let Some(from) = stmt.from.as_ref() else {
            return Ok(None);
        };
        let Some(((btable, balias), steps)) = Self::flatten_left_deep_inner(from) else {
            return Ok(None);
        };
        if steps.is_empty() {
            return Ok(None); // 单表 COUNT 走既有快路径
        }
        // 🔴 0.18.9: the alias of the item is the column's name. `SELECT
        // COUNT(*) AS c FROM a, b` (and `… CROSS JOIN b`) came back as
        // `COUNT(*)`: a derived table or CTE could not reference `c`.
        let out_name = match stmt.columns.first() {
            Some(SelectColumn::Expr(_, Some(alias))) => alias.clone(),
            _ => Self::expr_to_column_name(agg_expr),
        };

        // 表清单: (表名, 前缀, 限定谓词[(schema 位, op, 字面量)])
        type Pred = (usize, BinaryOperator, Value);
        let mut tables: Vec<(String, String, Vec<Pred>, Arc<TableSchema>)> = Vec::new();
        {
            let bprefix = balias.unwrap_or_else(|| btable.clone());
            let Ok(bschema) = self.db.get_table_schema(&btable) else {
                return Ok(None);
            };
            tables.push((btable.clone(), bprefix, Vec::new(), bschema));
            for (jt, ja, _) in &steps {
                let Ok(js) = self.db.get_table_schema(jt) else {
                    return Ok(None);
                };
                let jp = ja.clone().unwrap_or_else(|| jt.clone());
                tables.push((jt.clone(), jp, Vec::new(), js));
            }
        }
        let assign_pred = |tables: &mut Vec<(String, String, Vec<Pred>, Arc<TableSchema>)>,
                           prefix: &str,
                           bare: &str,
                           op: BinaryOperator,
                           lit: &Value|
         -> bool {
            for t in tables.iter_mut() {
                if t.1 == prefix {
                    return match t.3.get_column_position(bare) {
                        Some(p) => {
                            t.2.push((p, op, lit.clone()));
                            true
                        }
                        None => false,
                    };
                }
            }
            false
        };

        // WHERE: 严格全分解 — 每个 AND 叶都必须是 `prefix.col op literal`
        // (extract_pushdown_preds 会静默丢弃不匹配的叶, 不能直接用)。
        if let Some(wc) = &stmt.where_clause {
            let preds = Self::extract_pushdown_preds(wc);
            let mut leaves = 0usize;
            fn count_and_leaves(e: &Expr, n: &mut usize) {
                if let Expr::BinaryOp {
                    op: BinaryOperator::And,
                    left,
                    right,
                } = e
                {
                    count_and_leaves(left, n);
                    count_and_leaves(right, n);
                } else {
                    *n += 1;
                }
            }
            count_and_leaves(wc, &mut leaves);
            if preds.len() != leaves {
                return Ok(None); // 有推不下去的 WHERE → 通用路径 (join 后过滤)
            }
            for (p, bare, op, lit) in preds {
                if !assign_pred(&mut tables, &p, &bare, op, &lit) {
                    return Ok(None);
                }
            }
        }

        // 每步 ON: 常量 (true 继续 / falsy → 计数 0) 或单表谓词; 跨表 → decline。
        let zero = |col: String| Some((vec![col], vec![vec![Value::Integer(0)]]));
        for (_, _, on) in &steps {
            let mut leaves: Vec<&Expr> = Vec::new();
            fn flatten<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
                if let Expr::BinaryOp {
                    op: BinaryOperator::And,
                    left,
                    right,
                } = e
                {
                    flatten(left, out);
                    flatten(right, out);
                } else {
                    out.push(e);
                }
            }
            flatten(on, &mut leaves);
            for leaf in leaves {
                if Self::is_constant_expr(leaf) {
                    // 与通用路径同语义: eval → to_bool → falsy 即不匹配。
                    let v = self
                        .evaluator
                        .eval(leaf, &crate::types::SqlRow::new())
                        .ok()
                        .and_then(|v| self.to_bool(&v).ok())
                        .unwrap_or(false);
                    if !v {
                        return Ok(zero(out_name.clone()));
                    }
                    continue;
                }
                // 单表谓词: `prefix.col op literal`
                if let Expr::BinaryOp { left, op, right } = leaf {
                    let ok_op = matches!(
                        op,
                        BinaryOperator::Eq
                            | BinaryOperator::Ne
                            | BinaryOperator::Lt
                            | BinaryOperator::Gt
                            | BinaryOperator::Le
                            | BinaryOperator::Ge
                    );
                    if let (Expr::Column(c), Expr::Literal(v), true) =
                        (left.as_ref(), right.as_ref(), ok_op)
                    {
                        if let Some((p, bare)) = c.split_once('.') {
                            if !assign_pred(&mut tables, p, bare, op.clone(), v) {
                                return Ok(None);
                            }
                            continue;
                        }
                    }
                }
                return Ok(None); // 跨表/复杂 ON → 等值有 hash, 其余走通用路径
            }
        }

        // 计数: 无谓词 O(1) 原子计数器 (缺则投影空扫), 有谓词投影扫描过滤。
        let mut product: u128 = 1;
        for (table, _, preds, schema) in &tables {
            let n: u64 = if preds.is_empty() {
                match self.db.fast_row_count(table) {
                    Some(n) => n,
                    None => {
                        let proj: Vec<usize> = Vec::new();
                        self.scan_table_rows_fast_projected(table, schema, Some(&proj))?
                            .len() as u64
                    }
                }
            } else {
                let mut positions: Vec<usize> = preds.iter().map(|(p, _, _)| *p).collect();
                positions.sort_unstable();
                positions.dedup();
                let pos_to_slot: Vec<Option<usize>> = (0..schema.columns.len())
                    .map(|i| positions.iter().position(|&p| p == i))
                    .collect();
                let rows = self.scan_table_rows_fast_projected(table, schema, Some(&positions))?;
                rows.iter()
                    .filter(|(_, row)| {
                        preds.iter().all(|(p, op, lit)| {
                            let slot = pos_to_slot[*p].unwrap();
                            apply_op_value(op, row.get(slot), lit)
                        })
                    })
                    .count() as u64
            };
            if n == 0 {
                return Ok(zero(out_name.clone()));
            }
            product *= n as u128;
            if product > i64::MAX as u128 {
                product = i64::MAX as u128; // 饱和 (旧路径 u64 计数同样溢出语义)
                break;
            }
        }
        Ok(Some((
            vec![out_name],
            vec![vec![Value::Integer(product as i64)]],
        )))
    }

    /// 🚀 Multi-way INNER equi-join (3+ tables). Flattens a left-deep FROM
    /// chain into successive hash joins over concatenated positional rows.
    /// The general path nested-loop evaluated every candidate row pair — a
    /// bounded 10K-row three-way join ran MINUTES. Also covers JOIN +
    /// simple GROUP BY/aggregate shapes (COUNT/SUM/AVG/MIN/MAX on plain
    /// columns, plain-column keys), which previously materialized every
    /// joined row as a HashMap SqlRow (~340 ms for 200K × 5K).
    /// 2-table chains keep try_positional_inner_join (PK-index path).
    /// TableRef 的有效前缀 (alias 或表名); 复合形状返回空串 → 不下推。
    pub(super) fn table_ref_alias(tr: &crate::sql::ast::TableRef) -> String {
        use crate::sql::ast::TableRef;
        match tr {
            TableRef::Table { name, alias } => alias.clone().unwrap_or_else(|| name.clone()),
            _ => String::new(),
        }
    }

    /// WHERE 中可下推的单表谓词: AND 链里的 `alias.col op literal`。
    /// 返回 (限定前缀, 裸列名, op, literal)。OR/NOT/LIKE/IN/BETWEEN/表达式/
    /// bare 列名歧义形状不返回 — 留给 join 后过滤, 语义不变。
    /// 🔑 背景: join 快路径曾先物化全表叉积再过滤 (5K×500 自 join
    /// 11.4s + GB 级 RSS, 资源测评挖出)。
    pub(super) fn extract_pushdown_preds(
        wc: &Expr,
    ) -> Vec<(String, String, crate::sql::ast::BinaryOperator, Value)> {
        use crate::sql::ast::BinaryOperator;
        type Out = Vec<(String, String, BinaryOperator, Value)>;
        fn walk(e: &Expr, out: &mut Out) {
            match e {
                Expr::BinaryOp {
                    left,
                    op: BinaryOperator::And,
                    right,
                } => {
                    walk(left, out);
                    walk(right, out);
                }
                Expr::BinaryOp { left, op, right } => {
                    let ok_op = matches!(
                        op,
                        BinaryOperator::Eq
                            | BinaryOperator::Ne
                            | BinaryOperator::Lt
                            | BinaryOperator::Gt
                            | BinaryOperator::Le
                            | BinaryOperator::Ge
                    );
                    if let (Expr::Column(c), Expr::Literal(v), true) =
                        (left.as_ref(), right.as_ref(), ok_op)
                    {
                        if let Some((p, bare)) = c.split_once('.') {
                            out.push((p.to_string(), bare.to_string(), op.clone(), v.clone()));
                        }
                    }
                }
                _ => {}
            }
        }
        let mut out = Vec::new();
        walk(wc, &mut out);
        out
    }

    /// 把 `alias.col op literal` 谓词映射到投影行的列下标。
    /// 列必须在投影内 (needed-collection 已保证 WHERE 列入选); 不在则丢弃该谓词
    /// (留在 join 后过滤)。
    pub(super) fn map_pushdown_preds(
        preds: &[(String, String, crate::sql::ast::BinaryOperator, Value)],
        prefix: &str,
        schema: &TableSchema,
        proj: &[usize],
    ) -> Vec<(usize, crate::sql::ast::BinaryOperator, Value)> {
        preds
            .iter()
            .filter(|(p, _, _, _)| p == prefix)
            .filter_map(|(_, bare, op, lit)| {
                let spos = schema.get_column_position(bare)?;
                let pidx = proj.iter().position(|&x| x == spos)?;
                // Parse a bracketed-vector literal for a VECTOR column once
                // here rather than per row in apply_op_value.
                let lit = Self::coerce_vector_literal_for_column(schema, spos, lit.clone());
                Some((pidx, op.clone(), lit))
            })
            .collect()
    }

    /// 🔴 0.18.9: the conjuncts of a WHERE (an AND chain) that name the
    /// columns of one side of the join only, per side — the left table's under
    /// `lprefix`, the right table's under `rprefix`. This path used to take
    /// `alias.col op literal` alone ([`Self::extract_pushdown_preds`]); an
    /// `IN`, a `BETWEEN`, an `OR`, a negation, a function or a bare column
    /// name stayed after the join, and on the lookup route every row of the
    /// left table was looked up by key before it was seen: `… JOIN p ON
    /// c.cid = p.id WHERE c.cid BETWEEN 1 AND 2000` made 100 000 lookups for
    /// 2 000 rows.
    ///
    /// A conjunct of a side is TRUE on the same values before the join as
    /// after it, on the joined row. The rows of the nullable side of an outer
    /// join are the exception (`nullable_right`): one that fails the conjunct
    /// is "no match" now, and a kept row whose matches all fail it gets a
    /// padded row — one the WHERE keeps when the conjunct is TRUE on NULLs.
    /// So that side takes only a conjunct that is not TRUE on NULLs: a
    /// comparison, IN, BETWEEN, LIKE, NOT, AND / OR of those. `IS NULL`, a
    /// function and a CASE stay after the join.
    fn split_side_preds<'a>(
        where_clause: Option<&'a Expr>,
        lschema: &TableSchema,
        lprefix: &str,
        rschema: &TableSchema,
        rprefix: &str,
        nullable_right: bool,
    ) -> (Vec<SidePred<'a>>, Vec<SidePred<'a>>) {
        use crate::sql::ast::BinaryOperator;
        fn conjuncts<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
            if let Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } = e
            {
                conjuncts(left, out);
                conjuncts(right, out);
            } else {
                out.push(e);
            }
        }
        /// Not TRUE on a row of NULLs — and not TRUE on a NULL operand either
        /// way round (an empty `NOT IN ()` is).
        fn null_rejecting(e: &Expr) -> bool {
            match e {
                Expr::Column(_) | Expr::Literal(_) => true,
                Expr::BinaryOp { left, op, right } => {
                    matches!(
                        op,
                        BinaryOperator::Eq
                            | BinaryOperator::Ne
                            | BinaryOperator::Lt
                            | BinaryOperator::Gt
                            | BinaryOperator::Le
                            | BinaryOperator::Ge
                            | BinaryOperator::And
                            | BinaryOperator::Or
                    ) && null_rejecting(left)
                        && null_rejecting(right)
                }
                Expr::UnaryOp { expr, .. } => null_rejecting(expr),
                Expr::In { expr, list, .. } => {
                    !list.is_empty() && null_rejecting(expr) && list.iter().all(null_rejecting)
                }
                Expr::Between {
                    expr, low, high, ..
                } => null_rejecting(expr) && null_rejecting(low) && null_rejecting(high),
                Expr::Like { expr, pattern, .. } => null_rejecting(expr) && null_rejecting(pattern),
                _ => false,
            }
        }
        let names_side = |q: &str, prefix: &str| q.eq_ignore_ascii_case(prefix);
        // `col op literal` reads its column by position; anything else is the
        // expression itself.
        let side_pred =
            |e: &'a Expr, schema: &TableSchema, nullable: bool| -> Option<SidePred<'a>> {
                if let Expr::BinaryOp { left, op, right } = e {
                    if let (Expr::Column(name), Expr::Literal(v), true) = (
                        left.as_ref(),
                        right.as_ref(),
                        matches!(
                            op,
                            BinaryOperator::Eq
                                | BinaryOperator::Ne
                                | BinaryOperator::Lt
                                | BinaryOperator::Gt
                                | BinaryOperator::Le
                                | BinaryOperator::Ge
                        ),
                    ) {
                        let bare = name.rsplit('.').next().unwrap_or(name);
                        if let Some(pos) = schema.get_column_position(bare) {
                            return Some(SidePred::Cmp(
                                pos,
                                op.clone(),
                                Self::coerce_vector_literal_for_column(schema, pos, v.clone()),
                            ));
                        }
                    }
                }
                if nullable && !null_rejecting(e) {
                    return None;
                }
                Some(SidePred::Expr(e))
            };

        let mut lout = Vec::new();
        let mut rout = Vec::new();
        let Some(wc) = where_clause else {
            return (lout, rout);
        };
        let mut parts = Vec::new();
        conjuncts(wc, &mut parts);
        for part in parts {
            // A node this does not know (a parameter, a window function, …)
            // is left alone.
            let mut names = Vec::new();
            if !Self::collect_column_names_strict(part, &mut names) || names.is_empty() {
                continue;
            }
            let mut on_left = true;
            let mut on_right = true;
            for name in &names {
                let (qual, bare) = match name.split_once('.') {
                    Some((q, c)) => (Some(q), c),
                    None => (None, name.as_str()),
                };
                // A qualifier names a side; a bare name is on every side that
                // has the column.
                let in_left = lschema.get_column_position(bare).is_some()
                    && qual.is_none_or(|q| names_side(q, lprefix));
                let in_right = rschema.get_column_position(bare).is_some()
                    && qual.is_none_or(|q| names_side(q, rprefix));
                if !in_left && !in_right {
                    // Names neither table as written: not this path's to read.
                    on_left = false;
                    on_right = false;
                    break;
                }
                on_left &= in_left;
                on_right &= in_right;
            }
            match (on_left, on_right) {
                (true, false) => lout.extend(side_pred(part, lschema, false)),
                (false, true) => rout.extend(side_pred(part, rschema, nullable_right)),
                _ => {}
            }
        }
        (lout, rout)
    }

    /// 🚀 0.18.9: the columns a two-table join statement can read — of the
    /// SELECT list, the WHERE, the ORDER BY keys, `extra` (the other conjuncts
    /// of `ON`) and `join_cols` — by bare name; the two tables are scanned
    /// projected to them ([`Self::try_positional_inner_join`]). A name is
    /// kept on every table that has it: a bare one may be either's, and which
    /// one a statement means is decided as it was, by the same columns being
    /// present. `None`: the statement reads them all (a `*`, or an expression
    /// with a node [`Self::collect_column_names_strict`] does not know).
    fn join_needed_columns(
        stmt: &SelectStmt,
        extra: &[&Expr],
        join_cols: &[&str],
    ) -> Option<std::collections::HashSet<String>> {
        use crate::sql::ast::SelectColumn;
        let mut needed: std::collections::HashSet<String> = std::collections::HashSet::new();
        fn bare(n: &str) -> String {
            n.rsplit('.').next().unwrap_or(n).to_string()
        }
        fn add(e: &Expr, needed: &mut std::collections::HashSet<String>) -> bool {
            let mut names: Vec<String> = Vec::new();
            if !QueryExecutor::collect_column_names_strict(e, &mut names) {
                return false;
            }
            needed.extend(names.iter().map(|n| bare(n)));
            true
        }
        if stmt
            .where_clause
            .as_ref()
            .is_some_and(|wc| !add(wc, &mut needed))
        {
            return None;
        }
        if stmt
            .order_by
            .iter()
            .flatten()
            .any(|ob| !add(&ob.expr, &mut needed))
            || extra.iter().any(|e| !add(e, &mut needed))
        {
            return None;
        }
        for sc in &stmt.columns {
            match sc {
                SelectColumn::Column(c) | SelectColumn::ColumnWithAlias(c, _) => {
                    needed.insert(bare(c));
                }
                SelectColumn::Expr(e, _) => {
                    if !add(e, &mut needed) {
                        return None;
                    }
                }
                SelectColumn::Star | SelectColumn::QualifiedStar(_) => return None,
            }
        }
        needed.extend(join_cols.iter().map(|c| c.to_string()));
        Some(needed)
    }

    /// VEC M3 接线: 2 表 INNER equi-join + GROUP BY 形状 → 批 hash join。
    /// 解析 ON 的等值对、两侧 store/schema, 选小侧 build。
    pub(super) fn try_vec_equi_join_gb(
        &self,
        stmt: &SelectStmt,
        left: &crate::sql::ast::TableRef,
        right: &crate::sql::ast::TableRef,
        on_condition: &Expr,
    ) -> Result<Option<crate::sql::vector_exec::VecJoinGbOutcome>> {
        use crate::sql::ast::TableRef;
        if !crate::sql::vector_exec::vec_enabled() {
            return Ok(None);
        }
        let (
            TableRef::Table {
                name: lt,
                alias: la,
                ..
            },
            TableRef::Table {
                name: rt,
                alias: ra,
                ..
            },
        ) = (left, right)
        else {
            return Ok(None);
        };
        let (Some(lschema), Some(rschema)) = (
            self.db.get_table_schema(lt).ok(),
            self.db.get_table_schema(rt).ok(),
        ) else {
            return Ok(None);
        };
        if !self.db.has_col_segment_store(lt) || !self.db.has_col_segment_store(rt) {
            return Ok(None);
        }
        let (Some(lstore), Some(rstore)) = (
            self.db.get_or_create_col_segment_store(lt, &[]).ok(),
            self.db.get_or_create_col_segment_store(rt, &[]).ok(),
        ) else {
            return Ok(None);
        };
        let _ = lstore.prepare_for_query();
        let _ = rstore.prepare_for_query();
        // ON: 单等值对 l.col = r.col
        let Some((lc, rc)) = self.extract_equi_join_columns(on_condition) else {
            return Ok(None);
        };
        // 解析到各自 schema 的位置 + 归属别名
        let lalias = la.clone().unwrap_or_else(|| lt.clone());
        let ralias = ra.clone().unwrap_or_else(|| rt.clone());
        let resolve = |c: &str, schema: &crate::types::TableSchema| -> Option<usize> {
            if let Some((p, bare)) = c.split_once('.') {
                let _ = p;
                schema.get_column_position(bare)
            } else {
                schema.get_column_position(c)
            }
        };
        let (lpos, rpos) = match (resolve(&lc, &lschema), resolve(&rc, &rschema)) {
            (Some(a), Some(b)) => (a, b),
            _ => return Ok(None),
        };
        // 小侧 build (段行数和)
        let lrows: usize = lstore.segments_snapshot().iter().map(|s| s.row_count).sum();
        let rrows: usize = rstore.segments_snapshot().iter().map(|s| s.row_count).sum();
        let outcome = if lrows <= rrows {
            crate::sql::vector_exec::try_vec_equi_join_gb(
                (&lstore, &lschema, &lalias),
                (&rstore, &rschema, &ralias),
                lpos,
                rpos,
                stmt,
            )?
        } else {
            crate::sql::vector_exec::try_vec_equi_join_gb(
                (&rstore, &rschema, &ralias),
                (&lstore, &lschema, &lalias),
                rpos,
                lpos,
                stmt,
            )?
        };
        // 🔑 不调 release_pages_only — 它清空批缓存, Utf8 列每次重建
        // 100K Arc (曾使每查询 +7ms)。批缓存受 col_cache_budget 管控。
        Ok(outcome)
    }

    pub(super) fn try_multi_way_inner_join(
        &self,
        stmt: &SelectStmt,
    ) -> Result<Option<QueryResult>> {
        use crate::sql::ast::SelectColumn;
        use std::collections::HashMap;

        if stmt.distinct || stmt.having.is_some() || stmt.latest_by.is_some() {
            return Ok(None);
        }
        // 🔴 0.18.9: a subquery in the WHERE is not this path's to run. The
        // WHERE is read here by the positional evaluator, which runs none:
        // `… JOIN … JOIN … WHERE b.k = 1 AND EXISTS (SELECT 1 FROM c)` came
        // back with no row and no error. The two-table path declines the
        // same statements (`try_positional_inner_join`); the general one
        // runs the subquery per row.
        let beyond_positional = |e: &Expr| {
            Self::expr_contains_subquery(e) || Self::expr_any(e, &Self::expr_needs_index_rows)
        };
        if stmt.where_clause.as_ref().is_some_and(&beyond_positional) {
            return Ok(None);
        }
        let from = match stmt.from.as_ref() {
            Some(f) => f,
            None => return Ok(None),
        };
        let ((btable, balias), steps) = match Self::flatten_left_deep_inner(from) {
            Some(x) => x,
            None => return Ok(None),
        };
        // 2-table chains with GROUP BY / aggregates also land here: the
        // existing 2-table fast path only handles plain projections, and the
        // general path materializes every joined row as a HashMap SqlRow
        // (~340 ms at 200K × 5K). Plain-projection 2-table chains keep the
        // existing path (PK-index nested loop).
        if steps.len() < 2 && stmt.group_by.is_none() && !self.has_aggregates(&stmt.columns) {
            return Ok(None);
        }

        // ---- column pruning: collect every column referenced anywhere in the
        // statement (SELECT exprs, WHERE, GROUP BY, ORDER BY, each ON) and scan
        // each table projected to just those columns. The un-pruned path
        // materialized full-width rows of BOTH tables — on the 100K-row
        // competitor table that decoded 153MB of VECTOR Values for a query
        // referencing only `device`/`zone` (138 ms, +300MB RSS).
        let mut needed: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut prune_ok = true;
        {
            fn collect_into(
                e: &Expr,
                needed: &mut std::collections::HashSet<String>,
                prune_ok: &mut bool,
            ) {
                let mut names = Vec::new();
                if QueryExecutor::collect_column_names_strict(e, &mut names) {
                    for n in names {
                        let bare = n.rsplit('.').next().unwrap_or(&n);
                        needed.insert(bare.to_string());
                    }
                } else {
                    *prune_ok = false;
                }
            }
            if let Some(ref wc) = stmt.where_clause {
                collect_into(wc, &mut needed, &mut prune_ok);
            }
            if let Some(gb) = &stmt.group_by {
                for g in gb {
                    needed.insert(g.rsplit('.').next().unwrap_or(g).to_string());
                }
            }
            if let Some(ob) = &stmt.order_by {
                for item in ob {
                    collect_into(&item.expr, &mut needed, &mut prune_ok);
                }
            }
            for sc in &stmt.columns {
                match sc {
                    SelectColumn::Column(c) | SelectColumn::ColumnWithAlias(c, _) => {
                        needed.insert(c.rsplit('.').next().unwrap_or(c).to_string());
                    }
                    SelectColumn::Expr(e, _) => collect_into(e, &mut needed, &mut prune_ok),
                    SelectColumn::QualifiedStar(_) => prune_ok = false,
                    SelectColumn::Star => prune_ok = false,
                }
            }
            for (_, _, on) in &steps {
                match self.extract_equi_join_columns(on) {
                    Some((l, r)) => {
                        needed.insert(l.rsplit('.').next().unwrap_or(&l).to_string());
                        needed.insert(r.rsplit('.').next().unwrap_or(&r).to_string());
                    }
                    None => prune_ok = false,
                }
            }
        }
        let prune = prune_ok && !needed.is_empty();

        // ---- accumulate the join product as concatenated positional rows
        let bschema = match self.db.get_table_schema(&btable) {
            Ok(s) => s,
            Err(_) => return Ok(None),
        };
        let bprefix = balias.unwrap_or_else(|| btable.clone());
        // Positions of base-table columns kept in the product (all if no prune).
        // 🔴 0.18.9: never a dropped column (`ALTER TABLE … DROP COLUMN`).
        let bproj: Vec<usize> = if prune {
            bschema
                .columns
                .iter()
                .enumerate()
                .filter(|(_, c)| !c.dropped && needed.contains(c.name.as_str()))
                .map(|(i, _)| i)
                .collect()
        } else {
            (0..bschema.columns.len())
                .filter(|&i| !bschema.columns[i].dropped)
                .collect()
        };
        // 🔑 单表谓词下推: WHERE `alias.col op literal` 在扫描侧过滤,
        // 避免 join 先物化全表叉积再过滤 (资源测评: 5K×500 自 join
        // 曾 11.4s + GB 级 RSS)。
        let push_preds = stmt
            .where_clause
            .as_ref()
            .map(Self::extract_pushdown_preds)
            .unwrap_or_default();
        let bpd = Self::map_pushdown_preds(&push_preds, &bprefix, &bschema, &bproj);
        let mut acc_rows: Vec<Vec<Value>> = self
            .scan_table_rows_fast_projected(&btable, &bschema, Some(&bproj))?
            .into_iter()
            .map(|(_, r)| r)
            .filter(|row| {
                bpd.iter()
                    .all(|(p, op, t)| apply_op_value(op, row.get(*p), t))
            })
            .collect();
        // Qualified column names + types of the accumulated product.
        let mut acc_cols: Vec<String> = Vec::with_capacity(64);
        let mut acc_types: Vec<ColumnType> = Vec::with_capacity(64);
        let mut acc_prefixes: Vec<String> = vec![bprefix.clone()];
        for &p in &bproj {
            let c = &bschema.columns[p];
            acc_cols.push(format!("{}.{}", bprefix, c.name));
            acc_types.push(c.col_type.clone());
        }
        // Resolve a column reference against the accumulated product: exact
        // qualified match first, then a UNIQUE bare-suffix match.
        fn acc_resolve_in(cols: &[String], name: &str) -> Option<usize> {
            if let Some(p) = cols.iter().position(|c| c == name) {
                return Some(p);
            }
            let bare = name.rsplit('.').next().unwrap_or(name);
            let mut hit = None;
            for (i, c) in cols.iter().enumerate() {
                if c.rsplit('.').next().unwrap_or(c) == bare {
                    if hit.is_some() {
                        return None; // ambiguous bare name
                    }
                    hit = Some(i);
                }
            }
            hit
        }
        // (acc_cols mutates per step — resolve via the free fn with the live slice)

        for (jtable, jalias, on) in &steps {
            let jschema = match self.db.get_table_schema(jtable) {
                Ok(s) => s,
                Err(_) => return Ok(None),
            };
            let jprefix = jalias.clone().unwrap_or_else(|| jtable.clone());
            // 🔑 ON 合取拆分: `ON a.k = b.k AND b.x < N` → (等值对叶, 残余条件)。
            // 此前带 AND 的 ON 直接 decline → 通用嵌套循环每候选行建 SqlRow,
            // 100K×64-dev 的三表链 20min+ 跑不完 (资源测评)。残余里只引用
            // 新表的 `col op literal` 预过滤扫描; 其余在 probe 循环对合并行
            // 用 eval_expr_on_row 求值 (语义与通用路径 eval(on) 一致)。
            let (on_equi, on_residual): (Expr, Vec<Expr>) = {
                use crate::sql::ast::BinaryOperator;
                let mut leaves: Vec<Expr> = Vec::new();
                fn flatten_and(e: &Expr, out: &mut Vec<Expr>) {
                    if let Expr::BinaryOp {
                        left,
                        op: crate::sql::ast::BinaryOperator::And,
                        right,
                    } = e
                    {
                        flatten_and(left, out);
                        flatten_and(right, out);
                    } else {
                        out.push(e.clone());
                    }
                }
                flatten_and(on, &mut leaves);
                let _ = BinaryOperator::And;
                let mut equi: Option<Expr> = None;
                let mut residual: Vec<Expr> = Vec::new();
                for leaf in leaves {
                    if equi.is_none() && self.extract_equi_join_columns(&leaf).is_some() {
                        equi = Some(leaf);
                    } else {
                        residual.push(leaf);
                    }
                }
                match equi {
                    Some(e) => (e, residual),
                    // 无等值对: 若原 ON 不是合取则保持原语义; 合取但无对 → 通用路径
                    None => (on.clone(), Vec::new()),
                }
            };
            let has_on_equi = self.extract_equi_join_columns(&on_equi).is_some();
            if !has_on_equi {
                return Ok(None); // non-equi ON → general path
            }
            // Equi pair from ON: exactly one side must resolve against the
            // NEW table, the other against the accumulated product.
            let (lcol, rcol) = match self.extract_equi_join_columns(&on_equi) {
                Some(p) => p,
                None => return Ok(None), // non-equi ON → general path
            };
            let jresolve = |name: &str| -> Option<usize> {
                if let Some((p, bare)) = name.split_once('.') {
                    if p != jprefix {
                        return None;
                    }
                    return jschema.get_column_position(bare);
                }
                jschema.get_column_position(name)
            };
            // 🔴 0.18.8: the qualifier says which side a name is on. The
            // product resolution falls back on a unique bare suffix, so in a
            // self-join (`FROM t a JOIN t b ON b.id = a.id`) `b.id` resolved on
            // the product too — as `a.id` — the step read as ambiguous, and the
            // whole statement went to the general path: a hash join that
            // builds a SqlRow for every joined row (COUNT(*) over a 100K-row
            // self-join on `id`: 370 ms here, 17 ms for the same join of two
            // tables).
            let on_product = |name: &str| -> Option<Option<usize>> {
                let Some((q, _)) = name.split_once('.') else {
                    return None; // unqualified: either side may have it
                };
                if q == jprefix {
                    Some(None) // written for the table this step adds
                } else if acc_prefixes.iter().any(|p| p == q) {
                    Some(acc_cols.iter().position(|c| c == name))
                } else {
                    None // a qualifier no table here has: the lenient rules below
                }
            };
            let (acc_pos, j_pos) = match (on_product(&lcol), on_product(&rcol)) {
                (Some(None), Some(Some(a))) => (Some(a), jresolve(&lcol)),
                (Some(Some(a)), Some(None)) => (Some(a), jresolve(&rcol)),
                _ => match (acc_resolve_in(&acc_cols, &lcol), jresolve(&lcol)) {
                    (Some(a), None) => match jresolve(&rcol) {
                        Some(j) => (Some(a), Some(j)),
                        None => return Ok(None),
                    },
                    (None, Some(j)) => match acc_resolve_in(&acc_cols, &rcol) {
                        Some(a) => (Some(a), Some(j)),
                        None => return Ok(None),
                    },
                    _ => return Ok(None), // ambiguous / unresolved
                },
            };
            let (acc_pos, j_pos) = match (acc_pos, j_pos) {
                (Some(a), Some(j)) => (a, j),
                _ => return Ok(None),
            };

            // Projected scan of the joined table (see the pruning block above).
            let jproj: Vec<usize> = if prune {
                jschema
                    .columns
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| !c.dropped && needed.contains(c.name.as_str()))
                    .map(|(i, _)| i)
                    .collect()
            } else {
                (0..jschema.columns.len())
                    .filter(|&i| !jschema.columns[i].dropped)
                    .collect()
            };
            // The ON column's position within the PROJECTED row.
            let Some(j_idx) = jproj.iter().position(|&p| p == j_pos) else {
                return Ok(None);
            };
            // 🔑 ON 残余里只引用新表的 `col op literal` → 投影位映射后预过滤扫描
            let on_jpd: Vec<(usize, crate::sql::ast::BinaryOperator, Value)> = {
                use crate::sql::ast::{BinaryOperator, Expr};
                let mut raw: Vec<(usize, BinaryOperator, Value)> = Vec::new();
                for e in &on_residual {
                    if let Expr::BinaryOp { left, op, right } = e {
                        let ok_op = matches!(
                            op,
                            BinaryOperator::Eq
                                | BinaryOperator::Ne
                                | BinaryOperator::Lt
                                | BinaryOperator::Gt
                                | BinaryOperator::Le
                                | BinaryOperator::Ge
                        );
                        if let (Expr::Column(cn), Expr::Literal(v), true) =
                            (left.as_ref(), right.as_ref(), ok_op)
                        {
                            if let Some((p, bare)) = cn.split_once('.') {
                                if p == jprefix {
                                    if let Some(pos) = jschema.get_column_position(bare) {
                                        raw.push((pos, op.clone(), v.clone()));
                                    }
                                }
                            }
                        }
                    }
                }
                raw.into_iter()
                    .filter_map(|(spos, op, v)| {
                        let pidx = jproj.iter().position(|&x| x == spos)?;
                        Some((pidx, op, v))
                    })
                    .collect()
            };
            let jpd = Self::map_pushdown_preds(&push_preds, jprefix.as_str(), &jschema, &jproj);
            let jrows: Vec<(u64, Vec<Value>)> = self
                .scan_table_rows_fast_projected(jtable, &jschema, Some(&jproj))?
                .into_iter()
                .filter(|(_, row)| {
                    // 🔑 该表的单表谓词下推 (WHERE) + ON 残余单表谓词
                    jpd.iter()
                        .chain(on_jpd.iter())
                        .all(|(p, op, t)| apply_op_value(op, row.get(*p), t))
                })
                .collect();
            // 🔑 合并行合成 schema (acc 限定列 + 本步 j 限定列) — ON 残余求值用
            let step_schema: TableSchema = if on_residual.is_empty() {
                (*jschema).clone()
            } else {
                let mut sc = (*jschema).clone();
                sc.columns = acc_cols
                    .iter()
                    .zip(acc_types.iter())
                    .enumerate()
                    .map(|(i, (n, t))| crate::types::ColumnDef {
                        name: n.clone(),
                        col_type: t.clone(),
                        position: i,
                        nullable: true,
                        auto_increment: false,
                        auto_increment_start: None,
                        default_value: None,
                        dropped: false,
                    })
                    .collect();
                for (pi, &p) in jproj.iter().enumerate() {
                    let c = &jschema.columns[p];
                    sc.columns.push(crate::types::ColumnDef {
                        name: format!("{}.{}", jprefix, c.name),
                        col_type: c.col_type.clone(),
                        position: acc_cols.len() + pi,
                        nullable: true,
                        auto_increment: false,
                        auto_increment_start: None,
                        default_value: None,
                        dropped: false,
                    });
                }
                sc.rebuild_column_map();
                sc
            };
            // Build the hash side on the NEW table (probe accumulated rows).
            // 🔴 0.18.8: the rows are keyed by `join_set_key` — the rule of
            // `=` (`semantics::equal`). Keyed by the value itself, a BOOLEAN
            // never met the integer 1 or 0 it equals (`COUNT(*) FROM flags f
            // JOIN codes c ON f.on = c.n` was 0 where the join has rows), and
            // with a DATE on one side and a TIMESTAMP on the other the two
            // never met either — `COUNT(*) FROM a JOIN b ON a.d = b.ts` said 0
            // while the same join with columns selected returned its rows.
            let key_rule = JoinKeyRule::of_columns(
                acc_types.get(acc_pos),
                jschema.columns.get(j_pos).map(|c| &c.col_type),
            );
            let mut hash: HashMap<Value, Vec<usize>> = HashMap::with_capacity(jrows.len());
            for (ri, (_, rrow)) in jrows.iter().enumerate() {
                if let Some(k) = rrow.get(j_idx).and_then(|v| join_set_key(v, key_rule)) {
                    hash.entry(k.into_owned()).or_default().push(ri);
                }
            }
            let mut next: Vec<Vec<Value>> = Vec::with_capacity(acc_rows.len());
            for arow in &acc_rows {
                let Some(key) = arow.get(acc_pos).and_then(|v| join_set_key(v, key_rule)) else {
                    continue; // no key column in the row, or NULL: never matches
                };
                if let Some(matches) = hash.get(key.as_ref()) {
                    for &ri in matches {
                        let mut combined = arow.clone();
                        combined.extend(jrows[ri].1.iter().cloned());
                        // 🔑 ON 残余条件 (非等值部分) 对合并行求值 — 与通用
                        // 路径 eval(on_condition, combined) 同语义。
                        if !on_residual.is_empty()
                            && !on_residual.iter().all(|e| {
                                matches!(
                                    Self::eval_expr_on_row(e, &combined, &step_schema),
                                    Ok(Value::Bool(true))
                                )
                            })
                        {
                            continue;
                        }
                        next.push(combined);
                    }
                }
            }
            acc_rows = next;
            for &p in &jproj {
                let c = &jschema.columns[p];
                acc_cols.push(format!("{}.{}", jprefix, c.name));
                acc_types.push(c.col_type.clone());
            }
            acc_prefixes.push(jprefix);
            if acc_rows.is_empty() {
                break;
            }
        }
        let _ = &acc_prefixes;

        // ---- synthetic schema over the joined product (qualified names)
        let acc_schema: TableSchema = {
            let mut s: TableSchema = (*bschema).clone();
            s.columns.clear();
            for (i, (name, ct)) in acc_cols.iter().zip(acc_types.iter()).enumerate() {
                let mut cd = crate::types::ColumnDef::new(name.clone(), ct.clone(), i);
                cd.position = i;
                s.columns.push(cd);
            }
            s.rebuild_column_map();
            s
        };

        // ---- WHERE on the joined product
        let filtered: Vec<Vec<Value>> = if let Some(ref wc) = stmt.where_clause {
            // 🚀 Simple-comparison AND chains filter positionally (no per-row
            // expression interpretation). acc_schema's columns are qualified
            // ("e.device"), so prefixed references resolve exactly; bare
            // references only parse when unambiguous in the synthetic schema.
            // 🚨 Boolean columns/literals are excluded: the interpreter path
            // coerces `flag = 1` per SQL bool/int semantics, positional
            // Value equality does not.
            let comps = Self::parse_where_comparisons(wc, &acc_schema).filter(|comps| {
                comps.iter().all(|(p, _, t)| {
                    let boolish_col = matches!(acc_types.get(*p), Some(ColumnType::Boolean));
                    let boolish_target = matches!(t, Value::Bool(_));
                    !boolish_col && !boolish_target
                })
            });
            if let Some(comps) = comps {
                acc_rows
                    .into_iter()
                    .filter(|row| {
                        comps
                            .iter()
                            .all(|(p, op, t)| apply_op_value(op, row.get(*p), t))
                    })
                    .collect()
            } else {
                acc_rows
                    .into_iter()
                    .filter(|row| {
                        matches!(
                            Self::eval_expr_on_row(wc, row, &acc_schema),
                            Ok(Value::Bool(true))
                        )
                    })
                    .collect()
            }
        } else {
            acc_rows
        };

        // ---- aggregate / GROUP BY variant
        if stmt.group_by.is_some() || self.has_aggregates(&stmt.columns) {
            // Keys: plain columns; aggregates: plain-column COUNT/SUM/AVG/MIN/MAX.
            let group_pos: Option<Vec<usize>> = match &stmt.group_by {
                None => Some(vec![]),
                Some(items) => {
                    let mut v = Vec::with_capacity(items.len());
                    for it in items {
                        match acc_resolve_in(&acc_cols, it) {
                            Some(p) => v.push(p),
                            None => return Ok(None),
                        }
                    }
                    Some(v)
                }
            };
            let group_pos = match group_pos {
                Some(g) => g,
                None => return Ok(None),
            };
            struct Agg {
                func: String,
                pos: Option<usize>,
            }
            let mut aggs: Vec<Agg> = Vec::new();
            let mut out_names: Vec<String> = Vec::new();
            // SELECT 列表里**书写**的名字（带表前缀），与 out_names 位置对齐 ——
            // 输出列名不带前缀，而 `ORDER BY i.tier` 要按书写名精确指回
            // `SELECT i.tier`（见下方 ORDER BY 解析）。
            let mut written_names: Vec<String> = Vec::new();
            let mut key_out_pos: Vec<(usize, usize)> = Vec::new(); // (group idx, out idx)
            for sc in &stmt.columns {
                match sc {
                    SelectColumn::Expr(e, alias) => {
                        // Resolve the aggregate MANUALLY against the joined
                        // product: try_parse_aggregate strips table qualifiers
                        // before lookup, but the acc columns ARE qualified
                        // ("o.amt") — SUM(o.amt) resolved to no column and
                        // returned NULL.
                        let Expr::FunctionCall {
                            name,
                            args,
                            distinct,
                            ..
                        } = e
                        else {
                            return Ok(None);
                        };
                        let func = name.to_uppercase();
                        if *distinct
                            || !matches!(func.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX")
                        {
                            return Ok(None);
                        }
                        let pos = match args.first() {
                            None => None,                              // COUNT()
                            Some(Expr::Column(c)) if c == "*" => None, // COUNT(*)
                            Some(Expr::Column(c)) => match acc_resolve_in(&acc_cols, c) {
                                Some(p) => Some(p),
                                None => return Ok(None),
                            },
                            _ => return Ok(None),
                        };
                        aggs.push(Agg { func, pos });
                        out_names.push(
                            alias
                                .clone()
                                .unwrap_or_else(|| Self::expr_to_column_name(e)),
                        );
                        written_names.push(out_names.last().cloned().unwrap_or_default());
                    }
                    SelectColumn::Column(c) => {
                        let Some(p) = acc_resolve_in(&acc_cols, c) else {
                            return Ok(None);
                        };
                        let Some(gi) = group_pos.iter().position(|&g| g == p) else {
                            return Ok(None); // bare column must be a group key
                        };
                        key_out_pos.push((gi, out_names.len()));
                        // 结果列名不带表前缀 —— 与普通 JOIN 投影、向量化 JOIN
                        // 分组路径一致（此前这里是 `g.label`，而开启模式下
                        // 同一条查询的列名是 `label`）。
                        out_names.push(c.rsplit('.').next().unwrap_or(c).to_string());
                        written_names.push(c.clone());
                    }
                    _ => return Ok(None),
                }
            }
            if aggs.is_empty() {
                return Ok(None);
            }
            // 🔴 聚合累加器: 共享的值级累加器（agg::ValueAgg）—— 与单表物化
            // 聚合、向量化累加器同一套类型规则。此前这里只有 f64 一种状态:
            // SUM(int) 返回 Float（和超过 2^53 丢精度），MIN/MAX 对 TEXT /
            // DATE / TIMESTAMP 恒为 NULL。
            use super::agg::ValueAgg;

            #[derive(Clone)]
            struct GroupAcc {
                count: u64,
                aggs: Vec<ValueAgg>,
            }
            let k = aggs.len();
            let new_acc = |k: usize| GroupAcc {
                count: 0,
                aggs: vec![ValueAgg::new(); k],
            };
            let mut groups: HashMap<Vec<Value>, GroupAcc> = HashMap::with_capacity(256);
            let mut order_keys: Vec<Vec<Value>> = Vec::with_capacity(256);
            for row in &filtered {
                let key: Vec<Value> = group_pos
                    .iter()
                    .map(|&p| row.get(p).cloned().unwrap_or(Value::Null))
                    .collect();
                if !groups.contains_key(&key) {
                    order_keys.push(key.clone());
                    groups.insert(key.clone(), new_acc(k));
                }
                let acc = groups.get_mut(&key).expect("group just ensured");
                acc.count += 1;
                for (i, a) in aggs.iter().enumerate() {
                    if let Some(p) = a.pos {
                        if let Some(v) = row.get(p) {
                            acc.aggs[i].add(v);
                        }
                    }
                }
            }
            let finish = |g: &GroupAcc| -> Vec<Value> {
                aggs.iter()
                    .enumerate()
                    .map(|(i, a)| match a.func.as_str() {
                        "COUNT" => Value::Integer(if a.pos.is_none() {
                            g.count as i64
                        } else {
                            g.aggs[i].nn as i64
                        }),
                        "SUM" => g.aggs[i].sum_value(),
                        "AVG" => g.aggs[i].avg_value(),
                        "MIN" => g.aggs[i].min.clone().unwrap_or(Value::Null),
                        _ => g.aggs[i].max.clone().unwrap_or(Value::Null),
                    })
                    .collect()
            };
            let mut rows: Vec<Vec<Value>> = Vec::with_capacity(order_keys.len());
            // 🔑 SQL standard: an ungrouped aggregate over an EMPTY set
            // returns ONE row (COUNT → 0, SUM/AVG/MIN/MAX → NULL). An empty
            // join product used to return zero rows.
            if order_keys.is_empty() && group_pos.is_empty() {
                let vals = finish(&new_acc(k));
                let mut row = vec![Value::Null; out_names.len()];
                let mut vi = 0;
                for (oi, sc) in stmt.columns.iter().enumerate() {
                    if matches!(sc, SelectColumn::Expr(_, _)) {
                        row[oi] = vals[vi].clone();
                        vi += 1;
                    }
                }
                rows.push(row);
            }
            for key in order_keys {
                let acc = groups.remove(&key).unwrap_or_else(|| new_acc(k));
                let mut row = vec![Value::Null; out_names.len()];
                for (gi, oi) in &key_out_pos {
                    row[*oi] = key[*gi].clone();
                }
                let vals = finish(&acc);
                let mut vi = 0;
                for (oi, sc) in stmt.columns.iter().enumerate() {
                    if matches!(sc, SelectColumn::Expr(_, _)) {
                        row[oi] = vals[vi].clone();
                        vi += 1;
                    }
                }
                rows.push(row);
            }
            // ORDER BY on plain output columns or an aggregate that appears
            // in the SELECT list (matched by canonical name, e.g.
            // `ORDER BY COUNT(*) DESC`).
            if let Some(ref ob) = stmt.order_by {
                let mut specs: Vec<(usize, bool)> = Vec::new();
                for oe in ob {
                    // 🔴 0.18.8: an ordinal is the output column at that
                    // position (`… GROUP BY a.k ORDER BY 1 LIMIT 5`). It went
                    // by the name of the literal below, matched nothing, and
                    // the whole statement was left to the general path.
                    if let Expr::Literal(Value::Integer(n)) = &oe.expr {
                        match usize::try_from(*n).ok().and_then(|n| n.checked_sub(1)) {
                            Some(p) if p < out_names.len() => {
                                specs.push((p, oe.asc));
                                continue;
                            }
                            _ => return Ok(None),
                        }
                    }
                    let name = match &oe.expr {
                        Expr::Column(cn) => cn.clone(),
                        other => Self::expr_to_column_name(other),
                    };
                    let bare = name.rsplit('.').next().unwrap_or(&name);
                    // Match the output name, or the canonical name of the
                    // SELECT expression at that output position (the output
                    // may be aliased: `COUNT(*) AS n … ORDER BY COUNT(*)`).
                    // 🔑 限定名必须精确匹配; 裸名只允许唯一命中 (否则排序键
                    // 有歧义 → 回落通用路径)。bare-name 回退曾让
                    // `ORDER BY t.grp` 误匹配输出列 `i.grp` (differential fuzz)。
                    // 限定名先按 SELECT 列表里书写的名字匹配（输出列名不带
                    // 表前缀: `ORDER BY i.tier` 指回 `SELECT i.tier`），再按
                    // 输出名（别名）匹配。
                    let out_match = if name.contains('.') {
                        let by_name = |names: &[String]| {
                            names.iter().position(|n| n == &name) // cmp-gate-allow: 列名字符串匹配，非值语义
                        };
                        by_name(&written_names).or_else(|| by_name(&out_names))
                    } else {
                        let hits: Vec<usize> = out_names
                            .iter()
                            .enumerate()
                            .filter(|(_, n)| n.rsplit('.').next().unwrap_or(n) == bare)
                            .map(|(i, _)| i)
                            .collect();
                        if hits.len() == 1 {
                            Some(hits[0])
                        } else {
                            None
                        }
                    };
                    let Some(p) = out_match.or_else(|| {
                        stmt.columns.iter().position(|sc| match sc {
                            SelectColumn::Expr(e, _) => Self::expr_to_column_name(e) == name,
                            _ => false,
                        })
                    }) else {
                        return Ok(None);
                    };
                    specs.push((p, oe.asc));
                }
                if !specs.is_empty() {
                    rows.sort_by(|a, b| {
                        for &(i, asc) in &specs {
                            let c = order_by_cmp(&a[i], &b[i]);
                            let c = if asc { c } else { c.reverse() };
                            if c != std::cmp::Ordering::Equal {
                                return c;
                            }
                        }
                        std::cmp::Ordering::Equal
                    });
                }
            }
            Self::sort_grouped_rows_before_paging(stmt, &out_names, &mut rows);
            let offset = stmt.offset.unwrap_or(0);
            if offset > 0 {
                rows.drain(..offset.min(rows.len()));
            }
            if let Some(l) = stmt.limit {
                rows.truncate(l);
            }
            return Ok(Some(QueryResult::Select {
                columns: out_names,
                rows,
            }));
        }

        // ---- projection variant (no aggregates)
        let ((column_names, written_names), projected): (
            (Vec<String>, Vec<String>),
            Vec<Vec<Value>>,
        ) = if stmt.columns.len() == 1 && matches!(stmt.columns[0], SelectColumn::Star) {
            (
                (
                    acc_cols
                        .iter()
                        .map(|c| c.rsplit('.').next().unwrap_or(c).to_string())
                        .collect(),
                    acc_cols.clone(),
                ),
                filtered,
            )
        } else {
            let mut idxs: Vec<usize> = Vec::new();
            let mut names: Vec<String> = Vec::new();
            // 🔴 0.18.9: the names as written (`a.id`), aligned with `names`:
            // the output names are the bare column names — the convention of
            // every join path (`SELECT a.id, d.k FROM a JOIN b … JOIN c …`
            // named its columns `a.id, d.k` here, `id, k` on the two-table
            // and the general path) — and `ORDER BY a.id` finds its key by the
            // written name.
            let mut written: Vec<String> = Vec::new();
            let mut claimed: std::collections::HashSet<usize> = std::collections::HashSet::new();
            for sc in &stmt.columns {
                match sc {
                    SelectColumn::QualifiedStar(q) => {
                        return Err(MoteDBError::Query(format!(
                            "SELECT {}.* is not supported on this join path",
                            q
                        )));
                    }
                    SelectColumn::Star => {
                        for (i, n) in acc_cols.iter().enumerate() {
                            idxs.push(i);
                            names.push(n.rsplit('.').next().unwrap_or(n).to_string());
                            written.push(n.clone());
                        }
                    }
                    SelectColumn::Column(c) => {
                        let Some(p) = join_named_column(&acc_cols, &claimed, c) else {
                            return Ok(None);
                        };
                        claimed.insert(p);
                        idxs.push(p);
                        names.push(c.rsplit('.').next().unwrap_or(c).to_string());
                        written.push(c.clone());
                    }
                    SelectColumn::ColumnWithAlias(c, a) => {
                        let Some(p) = join_named_column(&acc_cols, &claimed, c) else {
                            return Ok(None);
                        };
                        claimed.insert(p);
                        idxs.push(p);
                        names.push(a.clone());
                        written.push(a.clone());
                    }
                    SelectColumn::Expr(_, _) => return Ok(None), // expressions → general path
                }
            }
            (
                (names, written),
                filtered
                    .into_iter()
                    .map(|r| idxs.iter().map(|&i| r[i].clone()).collect())
                    .collect(),
            )
        };

        // ORDER BY on projected output columns, then LIMIT/OFFSET.
        let mut rows = projected;
        if let Some(ref ob) = stmt.order_by {
            let mut specs: Vec<(usize, bool)> = Vec::new();
            for oe in ob {
                let Expr::Column(cn) = &oe.expr else {
                    return Ok(None);
                };
                // 🔑 限定名必须精确匹配输出列; 裸名只允许唯一命中。
                // 此前 bare-name 回退让 `ORDER BY b.id` 误匹配输出列
                // `a.id` (同为裸名 "id")，第二排序键实际排的是 a.id —
                // 方向丢失、次序不稳定 (differential fuzz 抓出)。
                let p = if cn.contains('.') {
                    written_names.iter().position(|n| n == cn)
                } else {
                    let hits: Vec<usize> = written_names
                        .iter()
                        .enumerate()
                        .filter(|(_, n)| n.rsplit('.').next().unwrap_or(n) == cn)
                        .map(|(i, _)| i)
                        .collect();
                    if hits.len() == 1 {
                        Some(hits[0])
                    } else {
                        None
                    }
                };
                let Some(p) = p else {
                    return Ok(None);
                };
                specs.push((p, oe.asc));
            }
            if !specs.is_empty() {
                rows.sort_by(|a, b| {
                    for &(i, asc) in &specs {
                        let c = order_by_cmp(&a[i], &b[i]);
                        let c = if asc { c } else { c.reverse() };
                        if c != std::cmp::Ordering::Equal {
                            return c;
                        }
                    }
                    std::cmp::Ordering::Equal
                });
            }
        }
        let offset = stmt.offset.unwrap_or(0);
        if offset > 0 {
            rows.drain(..offset.min(rows.len()));
        }
        if let Some(l) = stmt.limit {
            rows.truncate(l);
        }
        Ok(Some(QueryResult::Select {
            columns: column_names,
            rows,
        }))
    }

    /// INNER JOIN: only rows that match condition in both tables
    ///
    /// 🚀 Optimized with Hash Join for equi-joins

    /// 🔑 计算键 hash join: `ON <col> = <单表表达式>` (如 a.id = b.id - 1)。
    /// 无等值对时曾落 O(N×M) 嵌套循环逐候选建 SqlRow eval — 2K×20K 自 join
    /// 23.5 分钟 (热点扫描)。表达式侧逐行求值建 hash, 列侧探测。
    /// 仅处理单叶 Eq ON; 合取/其他形状由调用方既有路径负责。
    pub(super) fn try_expr_key_hash_join(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        on_condition: &Expr,
    ) -> Result<Option<Vec<(u64, SqlRow)>>> {
        use crate::sql::ast::BinaryOperator;
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = on_condition
        else {
            return Ok(None);
        };
        // 形态: (Column, expr) 或 (expr, Column)
        let (col_name, expr) = match (left.as_ref(), right.as_ref()) {
            (Expr::Column(c), e) if !matches!(e, Expr::Column(_)) => (c.clone(), e.clone()),
            (e, Expr::Column(c)) if !matches!(e, Expr::Column(_)) => (c.clone(), e.clone()),
            _ => return Ok(None),
        };
        // 表达式的列引用必须全部落在同一侧 (否则无法建单侧 hash)
        let mut refs: Vec<String> = Vec::new();
        if !Self::collect_column_names_strict(&expr, &mut refs) || refs.is_empty() {
            return Ok(None);
        }
        let lk = left_rows.first().map(|(_, r)| r.clone());
        let rk = right_rows.first().map(|(_, r)| r.clone());
        let all_in = |keys: &Option<SqlRow>| {
            keys.as_ref()
                .is_some_and(|k| refs.iter().all(|c| k.contains_key(c)))
        };
        let (expr_left, col_side_right) = if all_in(&lk) {
            // 表达式在左; 列须在右 (或列在左也行? 严格: 列在另一侧才省事)
            let col_in_right = rk.as_ref().is_some_and(|k| k.contains_key(&col_name));
            if col_in_right {
                (true, true)
            } else if rk
                .as_ref()
                .is_some_and(|k| refs.iter().all(|c| k.contains_key(c)))
            {
                (false, false) // 表达式在右, 列在左
            } else {
                return Ok(None);
            }
        } else if all_in(&rk) {
            let col_in_left = lk.as_ref().is_some_and(|k| k.contains_key(&col_name));
            if !col_in_left {
                return Ok(None);
            }
            (false, false)
        } else {
            return Ok(None);
        };
        let _ = expr_left;
        let _ = col_side_right;
        // 统一: expr_rows 建 hash, col_rows 探测
        let (expr_rows, col_rows, expr_is_left) = {
            let e_in_l = all_in(&lk);
            if e_in_l {
                (left_rows, right_rows, true)
            } else {
                (right_rows, left_rows, false)
            }
        };
        // 🔴 0.18.8: the key of every hash join, `join_hash_key` — this path
        // had a copy of its own: a BOOLEAN by itself, a FLOAT by its bits, and
        // an integer above 2^53 under bits that are a float's (a tiny negative
        // one), where it met whichever row held that float.
        let to_hk = |v: &Value| join_hash_key(v, JoinKeyRule::Plain);
        use std::collections::HashMap;
        let mut hash: HashMap<JoinHashKey, Vec<usize>> = HashMap::with_capacity(expr_rows.len());
        for (ri, (_, row)) in expr_rows.iter().enumerate() {
            if let Ok(v) = self.evaluator.eval(&expr, row) {
                if let Some(k) = to_hk(&v) {
                    hash.entry(k).or_default().push(ri);
                }
            }
        }
        let mut out: Vec<(u64, SqlRow)> = Vec::new();
        let mut next_id = 1u64;
        for (_, crow) in col_rows {
            let Some(cv) = crow.get(&col_name) else {
                continue;
            };
            if matches!(cv, Value::Null) {
                continue;
            }
            let Some(hits) = to_hk(cv).and_then(|k| hash.get(&k).cloned()) else {
                continue;
            };
            for ri in hits {
                let (erow_id, erow) = &expr_rows[ri];
                let combined = if expr_is_left {
                    self.combine_rows(erow, crow)
                } else {
                    self.combine_rows(crow, erow)
                };
                out.push((next_id, combined));
                next_id += 1;
                let _ = erow_id;
            }
        }
        Ok(Some(out))
    }

    /// 🔖 ASOF JOIN (v0.14): for each left row, the latest right row whose
    /// ts column is ≤ (or <, per ON direction) the left ts — per equality
    /// key. ON must be exactly `key = key AND right_ts <= left_ts` (one
    /// equality + one cross-side ts inequality; AND-chained). Residual
    /// predicates are unsupported v1 (clear error).
    /// `keep_unmatched_left` = LEFT ASOF: unmatched left rows are emitted
    /// with NULL right-side columns.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn asof_join(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        on_condition: &Expr,
        keep_unmatched_left: bool,
        left_alias: &str,
        right_alias: &str,
    ) -> Result<Vec<(u64, SqlRow)>> {
        Self::asof_join_impl(
            self,
            left_rows,
            right_rows,
            on_condition,
            keep_unmatched_left,
            left_alias,
            right_alias,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn asof_join_impl(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        on_condition: &Expr,
        keep_unmatched_left: bool,
        left_alias: &str,
        right_alias: &str,
    ) -> Result<Vec<(u64, SqlRow)>> {
        use crate::sql::ast::BinaryOperator;
        use std::collections::HashMap;

        // ── Decompose ON ──
        let mut leaves: Vec<Expr> = Vec::new();
        fn flatten_and(e: &Expr, out: &mut Vec<Expr>) {
            if let Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } = e
            {
                flatten_and(left, out);
                flatten_and(right, out);
            } else {
                out.push(e.clone());
            }
        }
        flatten_and(on_condition, &mut leaves);

        let mut equi: Option<(String, String)> = None;
        let mut ineq: Option<(BinaryOperator, String, String)> = None;
        for leaf in &leaves {
            if let Expr::BinaryOp { left, op, right } = leaf {
                let (Expr::Column(lc), Expr::Column(rc)) = (left.as_ref(), right.as_ref()) else {
                    return Err(StorageError::InvalidData(
                        "ASOF JOIN ON supports only column-to-column equality and one ts                          inequality"
                            .into(),
                    ));
                };
                match op {
                    BinaryOperator::Eq if equi.is_none() => {
                        equi = Some((lc.clone(), rc.clone()));
                        continue;
                    }
                    BinaryOperator::Le
                    | BinaryOperator::Lt
                    | BinaryOperator::Ge
                    | BinaryOperator::Gt
                        if ineq.is_none() =>
                    {
                        ineq = Some((op.clone(), lc.clone(), rc.clone()));
                        continue;
                    }
                    _ => {}
                }
            }
            return Err(StorageError::InvalidData(
                "ASOF JOIN ON supports exactly one key equality and one ts inequality".into(),
            ));
        }
        let Some((op, x, y)) = ineq else {
            return Err(StorageError::InvalidData(
                "ASOF JOIN requires ON <right_ts> <= <left_ts>".into(),
            ));
        };
        // No-equality form: a single global bucket (whole-table as-of).
        let (k_l, k_r): (Option<String>, Option<String>) = match equi {
            Some((l, r)) => (Some(l), Some(r)),
            None => (None, None),
        };

        // Normalize both pairs to (left-side key, right-side key) by sampling
        // row keys (same discipline as normalize_join_columns).
        let (k_l, k_r) = match (&k_l, &k_r) {
            (Some(l), Some(r)) => {
                let (a, b) = Self::normalize_join_columns(left_rows, right_rows, l, r);
                (Some(a), Some(b))
            }
            _ => (None, None),
        };
        let (x_norm, y_norm) = Self::normalize_join_columns(left_rows, right_rows, &x, &y);
        // After normalization: x_norm lives in LEFT rows, y_norm in RIGHT rows.
        // Required shape: right_ts <= left_ts  (or <  for strict).
        //   normalized op was Le/Ge over (x, y) syntactic — re-derive: the
        // normalized pair (x_norm, y_norm) corresponds to (left, right)
        // regardless of the original syntactic order ONLY if normalize
        // swapped consistently with the op. Simpler: figure out which
        // normalized column is the ts on each side by membership, then accept
        // when (op ∈ {Le, Lt} and x_norm is RIGHT ts) or (op ∈ {Ge, Gt} and
        // x_norm is LEFT ts).
        // Side resolution: prefer the table-alias qualifier (`j.ts` vs
        // `f.ts` — same bare name on both sides is common for ts columns);
        // fall back to row-key membership when a column is unqualified.
        // membership fallback (no Self inside the nested fn)
        fn row_has_col(row: &SqlRow, col: &str) -> bool {
            if row.contains_key(col) {
                return true;
            }
            let suffix = format!(".{col}");
            row.keys()
                .any(|k| !k.starts_with("__") && k.ends_with(&suffix))
        }
        let side = |col: &str| -> Option<bool> {
            let qual = col.split('.').next()?;
            if !left_alias.is_empty() && qual.eq_ignore_ascii_case(left_alias) {
                return Some(true);
            }
            if !right_alias.is_empty() && qual.eq_ignore_ascii_case(right_alias) {
                return Some(false);
            }
            left_rows.first().map(|(_, r)| row_has_col(r, col))
        };
        // 🔑 normalize_join_columns swaps the OPERANDS to (left, right)
        // orientation but does NOT mirror the operator (Eq is symmetric —
        // Le/Ge are not). Detect the swap via the original side of x and
        // flip the operator so the constraint stays equivalent:
        //   j.ts <= f.ts  →  f.ts >= j.ts.
        let x_orig_side = side(&x); // syntactic x (Some(left)/Some(right))
        let swapped = x_orig_side.is_some_and(|orig| {
            let now = if x_norm == x { orig } else { !orig };
            now != orig
        });
        let eff_op = match (&op, swapped) {
            (BinaryOperator::Le, true) => BinaryOperator::Ge,
            (BinaryOperator::Lt, true) => BinaryOperator::Gt,
            (BinaryOperator::Ge, true) => BinaryOperator::Le,
            (BinaryOperator::Gt, true) => BinaryOperator::Lt,
            (o, _) => o.clone(),
        };
        // Post-normalize, x_norm is the LEFT-side column, y_norm the RIGHT.
        // Only the canonical backward direction is supported (for each left
        // row, the latest right row at-or-before its ts). The forward form
        // (left_ts <= right_ts) is a different primitive — rejected v1.
        if !matches!(eff_op, BinaryOperator::Ge | BinaryOperator::Gt) {
            return Err(StorageError::InvalidData(
                "ASOF JOIN ts inequality must be right_ts <= left_ts".into(),
            ));
        }
        let (ts_left_col, ts_right_col, strict) =
            (x_norm, y_norm, matches!(eff_op, BinaryOperator::Gt));

        // ── ts extraction (micros) ──
        fn ts_micros(v: Option<&Value>) -> Result<i64> {
            match v {
                Some(Value::Timestamp(t)) => Ok(t.as_micros()),
                Some(Value::Integer(i)) => Ok(*i),
                Some(Value::Null) | None => Err(StorageError::InvalidData(
                    "ASOF JOIN ts columns must be non-NULL (filter NULLs before joining)".into(),
                )),
                _ => Err(StorageError::InvalidData(
                    "ASOF JOIN ts columns must be TIMESTAMP or INTEGER".into(),
                )),
            }
        }

        // ── Build right index: key → (ts, row) sorted by ts ──
        // 🔴 0.18.8: the key of every hash join, `join_hash_key` — this one
        // had a copy of its own, in which an INT key never met a FLOAT one and
        // a BOOLEAN met neither (`frames f ASOF JOIN joints j ON f.k = j.k`).
        let key_rule = match (&k_l, &k_r) {
            (Some(l), Some(r)) => self.join_key_rule(left_rows, l, right_rows, r),
            _ => JoinKeyRule::Plain,
        };
        let key_of = |v: &Value| join_hash_key(v, key_rule);
        // The key of every row and every probe of an ASOF JOIN without an
        // equality: one bucket, the whole right table.
        const GLOBAL: JoinHashKey = JoinHashKey::Integer(u64::MAX);
        let mut right_index: HashMap<Option<JoinHashKey>, Vec<(i64, usize)>> = HashMap::new();
        for (ri, (_, row)) in right_rows.iter().enumerate() {
            let k: JoinHashKey = match &k_r {
                Some(kr) => match row.get(kr.as_str()) {
                    Some(kv) if !matches!(kv, Value::Null) => match key_of(kv) {
                        Some(k) => k,
                        None => continue,
                    },
                    _ => continue, // NULL keys never match
                },
                None => GLOBAL, // global bucket
            };
            let Some(tv) = row.get(&ts_right_col) else {
                continue;
            };
            let Ok(ts) = ts_micros(Some(tv)) else {
                continue;
            };
            right_index.entry(Some(k)).or_default().push((ts, ri));
        }
        for v in right_index.values_mut() {
            v.sort_by_key(|(t, _)| *t);
        }

        // ── Probe ──
        let null_right_row: SqlRow = right_rows
            .first()
            .map(|(_, r)| r.keys().map(|k| (k.clone(), Value::Null)).collect())
            .unwrap_or_default();
        let mut result: Vec<(u64, SqlRow)> = Vec::with_capacity(left_rows.len());
        let mut next_id = 0u64;
        for (_lrid, lrow) in left_rows {
            let ts_l_val = lrow.get(ts_left_col.as_str());
            let matched = match (ts_l_val, k_l.as_ref()) {
                (Some(tv), k_l) => {
                    let k: Option<JoinHashKey> = match k_l {
                        Some(kl) => match lrow.get(kl.as_str()) {
                            Some(kv) if !matches!(kv, Value::Null) => key_of(kv),
                            _ => None,
                        },
                        None => Some(GLOBAL), // global bucket
                    };
                    let ts_l = ts_micros(Some(tv))?;
                    k.as_ref()
                        .and_then(|k| right_index.get(&Some(k.clone())))
                        .and_then(|list| {
                            // last entry with ts ≤ (< if strict) ts_l
                            let pos = if strict {
                                list.partition_point(|(t, _)| *t < ts_l)
                            } else {
                                list.partition_point(|(t, _)| *t <= ts_l)
                            };
                            pos.checked_sub(1).map(|p| &list[p])
                        })
                }
                _ => None,
            };
            match matched {
                Some((_rts, ri)) => {
                    let rrow = &right_rows[*ri].1;
                    result.push((next_id, self.combine_rows(lrow, rrow)));
                    next_id += 1;
                }
                None if keep_unmatched_left => {
                    result.push((next_id, self.combine_rows(lrow, &null_right_row)));
                    next_id += 1;
                }
                None => {}
            }
        }
        Ok(result)
    }

    pub(super) fn inner_join(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        on_condition: &Expr,
    ) -> Result<Vec<(u64, SqlRow)>> {
        // 🔑 ON 合取: 双侧单表残余预过滤后等值走 hash (同 left_join)。
        let (on_equi, on_residual) = Self::split_on_conjunction(on_condition);
        if self.extract_equi_join_columns(&on_equi).is_some() && !on_residual.is_empty() {
            // 内连接: 双侧残余都可预过滤
            let mut left_preds = Vec::new();
            let mut right_preds = Vec::new();
            let mut all_consumed = true;
            // SqlRow 的键即限定列名 — 用首行键集判定残余归属
            let lkeys = left_rows.first().map(|(_, r)| r.clone());
            let rkeys = right_rows.first().map(|(_, r)| r.clone());
            for r in &on_residual {
                if let Some((cn, op, v)) = Self::residual_single_table_pred(r) {
                    if lkeys.as_ref().is_some_and(|k| k.contains_key(&cn)) {
                        left_preds.push((cn, op, v));
                        continue;
                    }
                    if rkeys.as_ref().is_some_and(|k| k.contains_key(&cn)) {
                        right_preds.push((cn, op, v));
                        continue;
                    }
                }
                all_consumed = false;
                break;
            }
            if all_consumed {
                let lf: Vec<(u64, SqlRow)> = if left_preds.is_empty() {
                    left_rows.to_vec()
                } else {
                    left_rows
                        .iter()
                        .filter(|(_, row)| {
                            left_preds
                                .iter()
                                .all(|(k, op, lit)| apply_op_value(op, row.get(k), lit))
                        })
                        .cloned()
                        .collect()
                };
                let rf: Vec<(u64, SqlRow)> = if right_preds.is_empty() {
                    right_rows.to_vec()
                } else {
                    right_rows
                        .iter()
                        .filter(|(_, row)| {
                            right_preds
                                .iter()
                                .all(|(k, op, lit)| apply_op_value(op, row.get(k), lit))
                        })
                        .cloned()
                        .collect()
                };
                let (lc, rc) = self.extract_equi_join_columns(&on_equi).unwrap();
                if Self::equi_columns_span_sides(left_rows, right_rows, &lc, &rc) {
                    crate::trace_plan!(
                        "join",
                        "hash join {lc} = {rc} (single-side ON predicates pushed to each input)"
                    );
                    return self.hash_join_inner(&lf, &rf, &lc, &rc);
                }
            }
        }
        // 🔴 0.18.8: the other conjuncts name both sides (or are anything
        // else) — the equality still picks the candidate pairs
        // (`hash_join_on_condition`). Until now: the nested loop below.
        if !on_residual.is_empty() {
            if let Some((left_col, right_col)) = self.extract_equi_join_columns(&on_equi) {
                if Self::equi_columns_span_sides(left_rows, right_rows, &left_col, &right_col) {
                    crate::trace_plan!(
                        "join",
                        "hash join {left_col} = {right_col}, then ON on each matched pair"
                    );
                    return self.hash_join_on_condition(
                        left_rows,
                        right_rows,
                        &left_col,
                        &right_col,
                        on_condition,
                        false,
                        false,
                        &SqlRow::new(),
                        &SqlRow::new(),
                    );
                }
            }
        }
        // Try to detect equi-join (col1 = col2) for Hash Join optimization.
        // 🔑 仅当残余为空 (纯等值 ON) — 带未消耗残余时 hash 会丢掉残余条件
        // (自 join `t2.tag = t.tag` 全部误匹配, fuzz 抓出)。
        if on_residual.is_empty() {
            if let Some((left_col, right_col)) = self.extract_equi_join_columns(&on_equi) {
                // 🚀 Use Hash Join (O(N + M))
                if Self::equi_columns_span_sides(left_rows, right_rows, &left_col, &right_col) {
                    crate::trace_plan!("join", "hash join {left_col} = {right_col}");
                    return self.hash_join_inner(left_rows, right_rows, &left_col, &right_col);
                }
            }
            // 🔑 计算键 hash: `col = 单表表达式` (a.id = b.id - 1) — 此前
            // 嵌套循环 O(N×M) 逐候选建 SqlRow (2K×20K 自 join 23.5min)。
            if let Some(joined) = self.try_expr_key_hash_join(left_rows, right_rows, &on_equi)? {
                crate::trace_plan!(
                    "join",
                    "hash join on a computed key (col = single-side expression)"
                );
                return Ok(joined);
            }
        }

        // Fallback: Nested Loop Join (O(N × M))
        crate::trace_plan!("join", "inner nested loop join (no usable join key)");
        let mut result = Vec::new();
        let mut next_id = 1u64;

        for (_, left_row) in left_rows {
            for (_, right_row) in right_rows {
                // Combine rows
                let combined_row = self.combine_rows(left_row, right_row);

                // Evaluate JOIN condition
                if self
                    .evaluator
                    .eval(on_condition, &combined_row)
                    .and_then(|val| self.to_bool(&val))
                    .unwrap_or(false)
                {
                    result.push((next_id, combined_row));
                    next_id += 1;
                }
            }
        }

        Ok(result)
    }

    /// 🔴 0.18.8: how the two key columns of a general-path join compare
    /// (`semantics::JoinKeyRule`). There is no schema here; a column has one
    /// type, and the first value of each side that is not NULL says which.
    fn join_key_rule(
        &self,
        left_rows: &[(u64, SqlRow)],
        left_col: &str,
        right_rows: &[(u64, SqlRow)],
        right_col: &str,
    ) -> JoinKeyRule {
        // A column has one type: the first value that is not NULL says which.
        fn first<'r>(rows: &'r [(u64, SqlRow)], col: &str) -> Option<&'r Value> {
            rows.iter()
                .find_map(|(_, row)| row.get(col).filter(|v| !matches!(v, Value::Null)))
        }
        JoinKeyRule::of_values(first(left_rows, left_col), first(right_rows, right_col))
    }

    /// 🚀 Hash Join for equi-join (col1 = col2)
    /// Time complexity: O(N + M) instead of O(N × M)
    /// ⚡ P0 Optimization: Use typed HashKey instead of format!("{:?}")
    pub(super) fn hash_join_inner(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        left_col: &str,
        right_col: &str,
    ) -> Result<Vec<(u64, SqlRow)>> {
        use std::collections::HashMap;

        // 🚨 Normalize ON operand order: extract_equi_join_columns returns
        // (left_col, right_col) in SYNTACTIC order. But `ON b.k = a.id`
        // (reversed) would make left_col=b.k (which is actually in the RIGHT
        // table) and right_col=a.id (LEFT table). The build/probe below would
        // then key the hash on a column absent from right_rows → empty result.
        // Detect this by sampling the row keys and swap if needed.
        let (left_col, right_col) =
            Self::normalize_join_columns(left_rows, right_rows, left_col, right_col);
        let left_col = left_col.as_str();
        let right_col = right_col.as_str();

        // 🔴 0.18.8: the key function of every hash join — see `join_hash_key`.
        type HashKey = JoinHashKey;
        let key_rule = self.join_key_rule(left_rows, left_col, right_rows, right_col);
        let to_hash_key = |value: &Value| join_hash_key(value, key_rule);

        // Step 1: Build hash table on smaller table (right)
        // 🚀 预分配：假设负载因子 0.75
        let mut hash_table: HashMap<HashKey, Vec<&SqlRow>> =
            HashMap::with_capacity((right_rows.len() as f64 / 0.75) as usize);

        for (_, right_row) in right_rows {
            if let Some(key_val) = right_row.get(right_col) {
                // ⚡ Zero-allocation hash key (no format!)
                if let Some(key) = to_hash_key(key_val) {
                    hash_table.entry(key).or_default().push(right_row);
                }
            }
        }

        // Step 2: Probe with left table
        // 🚀 预分配：预估每行匹配 1 个
        let mut result = Vec::with_capacity(left_rows.len());
        let mut next_id = 1u64;

        for (_, left_row) in left_rows {
            if let Some(key_val) = left_row.get(left_col) {
                // ⚡ Zero-allocation hash key
                if let Some(key) = to_hash_key(key_val) {
                    // O(1) lookup in hash table
                    if let Some(matching_right_rows) = hash_table.get(&key) {
                        for right_row in matching_right_rows {
                            let combined_row = self.combine_rows(left_row, right_row);
                            result.push((next_id, combined_row));
                            next_id += 1;
                        }
                    }
                }
            }
        }

        Ok(result)
    }

    /// 🔴 0.18.8: a hash join for an `ON` that is an equality AND other
    /// conditions. Such an `ON` took the hash join only when every other
    /// conjunct was a `column op literal` of one side; one that names both
    /// sides (`ON a.id = b.id AND a.ts >= b.start`, `ON a.k = b.k AND a.v <>
    /// b.v`, `… AND a.w = b.v * 2`) sent every pair of rows through
    /// `combine_rows` and the evaluator — N × M, minutes for two 30K-row
    /// tables. The equality picks the candidate pairs here, with the keys of
    /// `hash_join_inner`, and the whole `ON` is evaluated on each candidate,
    /// as the nested loop evaluates it on every pair. A pair the equality
    /// rules out cannot make the condition true: the equality is one of its
    /// conjuncts.
    ///
    /// `keep_left` / `keep_right`: the unmatched rows of a LEFT / RIGHT /
    /// FULL join, NULL-extended from `null_left_row` / `null_right_row`. The
    /// output is in the order of the nested loop.
    fn hash_join_on_condition(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        left_col: &str,
        right_col: &str,
        on_condition: &Expr,
        keep_left: bool,
        keep_right: bool,
        null_left_row: &SqlRow,
        null_right_row: &SqlRow,
    ) -> Result<Vec<(u64, SqlRow)>> {
        use std::collections::HashMap;

        let (left_col, right_col) =
            Self::normalize_join_columns(left_rows, right_rows, left_col, right_col);
        let (left_col, right_col) = (left_col.as_str(), right_col.as_str());
        let key_rule = self.join_key_rule(left_rows, left_col, right_rows, right_col);
        let key_of = |row: &SqlRow, col: &str| {
            row.get(col)
                .and_then(|value| join_hash_key(value, key_rule))
        };
        let condition_holds = |row: &SqlRow| {
            self.evaluator
                .eval(on_condition, row)
                .and_then(|val| self.to_bool(&val))
                .unwrap_or(false)
        };

        let mut result = Vec::new();
        let mut next_id = 1u64;

        if keep_right && !keep_left {
            // RIGHT JOIN: each right row, then its left rows.
            let mut table: HashMap<JoinHashKey, Vec<&SqlRow>> =
                HashMap::with_capacity(left_rows.len());
            for (_, left_row) in left_rows {
                if let Some(key) = key_of(left_row, left_col) {
                    table.entry(key).or_default().push(left_row);
                }
            }
            for (_, right_row) in right_rows {
                let mut matched = false;
                if let Some(key) = key_of(right_row, right_col) {
                    if let Some(candidates) = table.get(&key) {
                        for left_row in candidates {
                            let combined = self.combine_rows(left_row, right_row);
                            if condition_holds(&combined) {
                                result.push((next_id, combined));
                                next_id += 1;
                                matched = true;
                            }
                        }
                    }
                }
                if !matched {
                    result.push((next_id, self.combine_rows(null_left_row, right_row)));
                    next_id += 1;
                }
            }
            return Ok(result);
        }

        let mut table: HashMap<JoinHashKey, Vec<usize>> = HashMap::with_capacity(right_rows.len());
        for (ri, (_, right_row)) in right_rows.iter().enumerate() {
            if let Some(key) = key_of(right_row, right_col) {
                table.entry(key).or_default().push(ri);
            }
        }
        let mut right_matched = vec![false; right_rows.len()];
        for (_, left_row) in left_rows {
            let mut matched = false;
            if let Some(key) = key_of(left_row, left_col) {
                if let Some(candidates) = table.get(&key) {
                    for &ri in candidates {
                        let combined = self.combine_rows(left_row, &right_rows[ri].1);
                        if condition_holds(&combined) {
                            result.push((next_id, combined));
                            next_id += 1;
                            matched = true;
                            right_matched[ri] = true;
                        }
                    }
                }
            }
            if !matched && keep_left {
                result.push((next_id, self.combine_rows(left_row, null_right_row)));
                next_id += 1;
            }
        }
        if keep_right {
            for (ri, (_, right_row)) in right_rows.iter().enumerate() {
                if !right_matched[ri] {
                    result.push((next_id, self.combine_rows(null_left_row, right_row)));
                    next_id += 1;
                }
            }
        }
        Ok(result)
    }

    /// Extract equi-join columns from ON condition
    /// Returns Some((left_col, right_col)) if condition is "col1 = col2", otherwise None
    pub(super) fn extract_equi_join_columns(&self, expr: &Expr) -> Option<(String, String)> {
        match expr {
            Expr::BinaryOp { left, op, right } if *op == BinaryOperator::Eq => {
                // Check if both sides are column references
                if let (Expr::Column(left_col), Expr::Column(right_col)) =
                    (left.as_ref(), right.as_ref())
                {
                    // 🔴 0.18.8: `ON a.k = a.k` names one column twice. Every
                    // hash path took it for an equi-join of the two sides —
                    // stripped to the bare name, it joined `a.k` with `b.k`
                    // (4 rows where the condition is true for 12).
                    if left_col.eq_ignore_ascii_case(right_col) {
                        return None;
                    }
                    return Some((left_col.clone(), right_col.clone()));
                }
            }
            _ => {}
        }
        None
    }

    /// Normalize equi-join column order to match the actual left/right row sets.
    ///
    /// `extract_equi_join_columns` returns columns in SYNTACTIC order (the order
    /// they appear in `ON a = b`). But callers pass `left_rows` / `right_rows`
    /// based on FROM-clause order. For `ON b.k = a.id` (reversed), the syntactic
    /// left_col (b.k) actually lives in the RIGHT table, so the hash build would
    /// key on a column absent from right_rows → empty result.
    ///
    /// This samples a row from each side and checks whether each column name
    /// appears as a key (directly or as a `.suffix`). If the columns are
    /// swapped relative to the row sets, swap them back.
    pub(super) fn normalize_join_columns(
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        left_col: &str,
        right_col: &str,
    ) -> (String, String) {
        // Check if a column name resolves against a row's keys.
        let row_has_col = |row: &SqlRow, col: &str| Self::row_has_col(row, col);
        let (left_sample, right_sample) = match (left_rows.first(), right_rows.first()) {
            (Some((_, l)), Some((_, r))) => (l, r),
            _ => return (left_col.to_string(), right_col.to_string()),
        };
        let left_in_left = row_has_col(left_sample, left_col);
        let right_in_right = row_has_col(right_sample, right_col);
        if left_in_left && right_in_right {
            // Already correctly oriented.
            (left_col.to_string(), right_col.to_string())
        } else {
            // Check the swapped orientation: is left_col in right, and right_col in left?
            let left_in_right = row_has_col(right_sample, left_col);
            let right_in_left = row_has_col(left_sample, right_col);
            if left_in_right && right_in_left {
                // Swap so build/probe line up with the actual row sets.
                (right_col.to_string(), left_col.to_string())
            } else {
                // Can't determine confidently — leave as-is (nested-loop fallback
                // in the caller will evaluate correctly).
                (left_col.to_string(), right_col.to_string())
            }
        }
    }

    /// Does a column name resolve against a row's keys? The exact key, or any
    /// key ending in ".<col>" (table-qualified).
    #[inline]
    fn row_has_col(row: &SqlRow, col: &str) -> bool {
        if row.contains_key(col) {
            return true;
        }
        let suffix = format!(".{}", col);
        row.keys()
            .any(|k| !k.starts_with("__") && k.ends_with(&suffix))
    }

    /// Do the two columns of an equi-join condition live on different sides —
    /// one in the left rows, the other in the right rows?
    ///
    /// 🔴 0.18.8: the hash paths keyed the right side on whatever the right
    /// operand named. When both operands named columns of the LEFT table
    /// (`ON a.k = a.id`, or `a.k` next to a column no table has), the right
    /// rows had no such key and the join came back empty. The callers fall
    /// back to the nested loop, which evaluates the condition as written.
    fn equi_columns_span_sides(
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        left_col: &str,
        right_col: &str,
    ) -> bool {
        let (Some((_, l)), Some((_, r))) = (left_rows.first(), right_rows.first()) else {
            return true;
        };
        let (l_in_left, l_in_right) = (
            Self::row_has_col(l, left_col),
            Self::row_has_col(r, left_col),
        );
        let (r_in_left, r_in_right) = (
            Self::row_has_col(l, right_col),
            Self::row_has_col(r, right_col),
        );
        (l_in_left && r_in_right && !l_in_right && !r_in_left)
            || (l_in_right && r_in_left && !l_in_left && !r_in_right)
    }

    /// LEFT JOIN: all rows from left, matched rows from right (NULL if no match)

    /// ON 合取拆分: (等值叶, 残余叶)。无合取或无等值叶 → (原式, []) 由调用方
    /// 自行判断 (extract_equi 失败 → 嵌套循环)。
    pub(super) fn split_on_conjunction(on: &Expr) -> (Expr, Vec<Expr>) {
        fn flatten_and(e: &Expr, out: &mut Vec<Expr>) {
            if let Expr::BinaryOp {
                left,
                op: crate::sql::ast::BinaryOperator::And,
                right,
            } = e
            {
                flatten_and(left, out);
                flatten_and(right, out);
            } else {
                out.push(e.clone());
            }
        }
        let mut leaves = Vec::new();
        flatten_and(on, &mut leaves);
        let mut equi: Option<Expr> = None;
        let mut residual: Vec<Expr> = Vec::new();
        for leaf in leaves {
            if equi.is_none() && QueryExecutor::static_extract_equi_ok(&leaf) {
                equi = Some(leaf);
            } else {
                residual.push(leaf);
            }
        }
        match equi {
            Some(e) => (e, residual),
            None => (on.clone(), Vec::new()),
        }
    }

    /// 🔴 0.18.8: the other conjuncts of an `ON` as one expression — `None`
    /// when the equality is all there is.
    pub(super) fn conjunction_of(leaves: &[Expr]) -> Option<Expr> {
        let mut leaves = leaves.iter();
        let first = leaves.next()?.clone();
        Some(leaves.fold(first, |acc, e| Expr::BinaryOp {
            left: Box::new(acc),
            op: BinaryOperator::And,
            right: Box::new(e.clone()),
        }))
    }

    /// 残余叶 → (`限定列` op literal), 不做 schema 判定 (调用方判归属)。
    pub(super) fn residual_single_table_pred(
        e: &Expr,
    ) -> Option<(String, crate::sql::ast::BinaryOperator, Value)> {
        use crate::sql::ast::BinaryOperator;
        if let Expr::BinaryOp { left, op, right } = e {
            let ok_op = matches!(
                op,
                BinaryOperator::Eq
                    | BinaryOperator::Ne
                    | BinaryOperator::Lt
                    | BinaryOperator::Gt
                    | BinaryOperator::Le
                    | BinaryOperator::Ge
            );
            if let (Expr::Column(cn), Expr::Literal(v), true) =
                (left.as_ref(), right.as_ref(), ok_op)
            {
                return Some((cn.clone(), op.clone(), v.clone()));
            }
        }
        None
    }

    pub(super) fn static_extract_equi_ok(e: &Expr) -> bool {
        // 轻量判定: BinaryOp{Column, cmp, Column}
        matches!(e, Expr::BinaryOp { left, op, right }
            if matches!(op,
                crate::sql::ast::BinaryOperator::Eq
                | crate::sql::ast::BinaryOperator::Ne)
            && matches!(left.as_ref(), Expr::Column(_))
            && matches!(right.as_ref(), Expr::Column(_)))
    }

    /// 残余叶是否为 `schema 列 op literal` 的单表谓词 (限定名)。
    pub(super) fn residual_single_table(
        e: &Expr,
        schema: &TableSchema,
    ) -> Option<(String, crate::sql::ast::BinaryOperator, Value)> {
        use crate::sql::ast::BinaryOperator;
        if let Expr::BinaryOp { left, op, right } = e {
            let ok_op = matches!(
                op,
                BinaryOperator::Eq
                    | BinaryOperator::Ne
                    | BinaryOperator::Lt
                    | BinaryOperator::Gt
                    | BinaryOperator::Le
                    | BinaryOperator::Ge
            );
            if let (Expr::Column(cn), Expr::Literal(v), true) =
                (left.as_ref(), right.as_ref(), ok_op)
            {
                if let Some(pos) = schema.columns.iter().position(|c| c.name == *cn) {
                    let v = Self::coerce_vector_literal_for_column(schema, pos, v.clone());
                    return Some((cn.clone(), op.clone(), v));
                }
            }
        }
        None
    }

    pub(super) fn left_join(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        on_condition: &Expr,
        right_schema: &crate::types::TableSchema,
    ) -> Result<Vec<(u64, SqlRow)>> {
        // Pre-compute NULL row for right side from schema
        let null_right_row: SqlRow = right_schema
            .columns
            .iter()
            .map(|col| (col.name.clone(), Value::Null))
            .collect();

        // 🔑 ON 合取: 拆等值叶 + 残余。右表单表残余 (`b.id <= N`) 预过滤
        // 右侧后等价消耗 — 等值对直接走 hash (此前带 AND 的 ON 整体落
        // 嵌套循环, LEFT JOIN 反连接 @100K 20min+ 跑不完)。跨表/表达式
        // 残余 → 保持嵌套循环逐候选 eval (正确性优先)。
        let (on_equi, on_residual) = Self::split_on_conjunction(on_condition);
        if self.extract_equi_join_columns(&on_equi).is_some() && !on_residual.is_empty() {
            let mut right_f: Vec<(u64, SqlRow)> = Vec::with_capacity(right_rows.len());
            let mut all_consumed = true;
            let mut right_preds: Vec<(String, crate::sql::ast::BinaryOperator, Value)> = Vec::new();
            for r in &on_residual {
                match Self::residual_single_table(r, right_schema) {
                    Some(p) => right_preds.push(p),
                    None => {
                        all_consumed = false;
                        break;
                    }
                }
            }
            if all_consumed && !right_preds.is_empty() {
                for (rid, row) in right_rows {
                    let keep = right_preds
                        .iter()
                        .all(|(k, op, lit)| apply_op_value(op, row.get(k), lit));
                    if keep {
                        right_f.push((*rid, row.clone()));
                    }
                }
                let (lc, rc) = self.extract_equi_join_columns(&on_equi).unwrap();
                if Self::equi_columns_span_sides(left_rows, right_rows, &lc, &rc) {
                    crate::trace_plan!(
                        "join",
                        "left hash join {lc} = {rc} (right-side ON predicates pushed down)"
                    );
                    return self.hash_join_left(left_rows, &right_f, &lc, &rc, &null_right_row);
                }
            }
        }
        // 🔴 0.18.8: a residual that names both sides — the equality picks the
        // candidate pairs, the whole `ON` is evaluated on each of them
        // (`hash_join_on_condition`). Until now: the nested loop below.
        if !on_residual.is_empty() {
            if let Some((left_col, right_col)) = self.extract_equi_join_columns(&on_equi) {
                if Self::equi_columns_span_sides(left_rows, right_rows, &left_col, &right_col) {
                    crate::trace_plan!(
                        "join",
                        "left hash join {left_col} = {right_col}, then ON on each matched pair"
                    );
                    return self.hash_join_on_condition(
                        left_rows,
                        right_rows,
                        &left_col,
                        &right_col,
                        on_condition,
                        true,
                        false,
                        &SqlRow::new(),
                        &null_right_row,
                    );
                }
            }
        }
        // Try hash join optimization for equi-join.
        // 🔑 仅当残余为空 (纯等值 ON) — 否则 hash 丢残余条件。
        if on_residual.is_empty() {
            if let Some((left_col, right_col)) = self.extract_equi_join_columns(&on_equi) {
                if Self::equi_columns_span_sides(left_rows, right_rows, &left_col, &right_col) {
                    crate::trace_plan!("join", "left hash join {left_col} = {right_col}");
                    return self.hash_join_left(
                        left_rows,
                        right_rows,
                        &left_col,
                        &right_col,
                        &null_right_row,
                    );
                }
            }
        }

        // Fallback: nested loop
        crate::trace_plan!("join", "left nested loop join (no usable join key)");
        let mut result = Vec::new();
        let mut next_id = 1u64;

        for (_, left_row) in left_rows {
            let mut matched = false;

            for (_, right_row) in right_rows {
                let combined_row = self.combine_rows(left_row, right_row);

                if self
                    .evaluator
                    .eval(on_condition, &combined_row)
                    .and_then(|val| self.to_bool(&val))
                    .unwrap_or(false)
                {
                    result.push((next_id, combined_row));
                    next_id += 1;
                    matched = true;
                }
            }

            if !matched {
                let combined_row = self.combine_rows(left_row, &null_right_row);
                result.push((next_id, combined_row));
                next_id += 1;
            }
        }

        Ok(result)
    }

    /// Hash Join for LEFT JOIN equi-join
    pub(super) fn hash_join_left(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        left_col: &str,
        right_col: &str,
        null_right_row: &SqlRow,
    ) -> Result<Vec<(u64, SqlRow)>> {
        use std::collections::HashMap;

        // 🚨 Normalize ON operand order (see hash_join_inner for rationale).
        let (left_col, right_col) =
            Self::normalize_join_columns(left_rows, right_rows, left_col, right_col);
        let left_col = left_col.as_str();
        let right_col = right_col.as_str();

        // 🔴 0.18.8: the key function of every hash join — see `join_hash_key`.
        type HashKey = JoinHashKey;
        let key_rule = self.join_key_rule(left_rows, left_col, right_rows, right_col);
        let to_hash_key = |value: &Value| join_hash_key(value, key_rule);

        // Build hash table on right
        let mut hash_table: HashMap<HashKey, Vec<&SqlRow>> =
            HashMap::with_capacity((right_rows.len() as f64 / 0.75) as usize);
        for (_, right_row) in right_rows {
            if let Some(key_val) = right_row.get(right_col) {
                if let Some(key) = to_hash_key(key_val) {
                    hash_table.entry(key).or_default().push(right_row);
                }
            }
        }

        let mut result = Vec::with_capacity(left_rows.len());
        let mut next_id = 1u64;

        for (_, left_row) in left_rows {
            let matched = if let Some(key_val) = left_row.get(left_col) {
                if let Some(key) = to_hash_key(key_val) {
                    if let Some(matching) = hash_table.get(&key) {
                        for right_row in matching {
                            result.push((next_id, self.combine_rows(left_row, right_row)));
                            next_id += 1;
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            };

            if !matched {
                result.push((next_id, self.combine_rows(left_row, null_right_row)));
                next_id += 1;
            }
        }

        Ok(result)
    }

    /// RIGHT JOIN: all rows from right, matched rows from left (NULL if no match)
    pub(super) fn right_join(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        on_condition: &Expr,
        left_schema: &crate::types::TableSchema,
    ) -> Result<Vec<(u64, SqlRow)>> {
        // Pre-compute NULL row for left side from schema
        let null_left_row: SqlRow = left_schema
            .columns
            .iter()
            .map(|col| (col.name.clone(), Value::Null))
            .collect();

        // 🔴 0.18.8: an `ON` of an equality AND other conditions took the
        // nested loop below — every pair of rows combined and evaluated.
        let (on_equi, on_residual) = Self::split_on_conjunction(on_condition);
        if !on_residual.is_empty() {
            if let Some((left_col, right_col)) = self.extract_equi_join_columns(&on_equi) {
                if Self::equi_columns_span_sides(left_rows, right_rows, &left_col, &right_col) {
                    crate::trace_plan!(
                        "join",
                        "right hash join {left_col} = {right_col}, then ON on each matched pair"
                    );
                    return self.hash_join_on_condition(
                        left_rows,
                        right_rows,
                        &left_col,
                        &right_col,
                        on_condition,
                        false,
                        true,
                        &null_left_row,
                        &SqlRow::new(),
                    );
                }
            }
        }

        // Try hash join optimization for equi-join
        if let Some((left_col, right_col)) = self.extract_equi_join_columns(on_condition) {
            if Self::equi_columns_span_sides(left_rows, right_rows, &left_col, &right_col) {
                crate::trace_plan!("join", "right hash join {left_col} = {right_col}");
                return self.hash_join_right(
                    left_rows,
                    right_rows,
                    &left_col,
                    &right_col,
                    &null_left_row,
                );
            }
        }

        // Fallback: nested loop
        crate::trace_plan!("join", "right nested loop join (no usable join key)");
        let mut result = Vec::new();
        let mut next_id = 1u64;

        for (_, right_row) in right_rows {
            let mut matched = false;

            for (_, left_row) in left_rows {
                let combined_row = self.combine_rows(left_row, right_row);

                if self
                    .evaluator
                    .eval(on_condition, &combined_row)
                    .and_then(|val| self.to_bool(&val))
                    .unwrap_or(false)
                {
                    result.push((next_id, combined_row));
                    next_id += 1;
                    matched = true;
                }
            }

            if !matched {
                let combined_row = self.combine_rows(&null_left_row, right_row);
                result.push((next_id, combined_row));
                next_id += 1;
            }
        }

        Ok(result)
    }

    /// Hash Join for RIGHT JOIN equi-join
    pub(super) fn hash_join_right(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        left_col: &str,
        right_col: &str,
        null_left_row: &SqlRow,
    ) -> Result<Vec<(u64, SqlRow)>> {
        use std::collections::HashMap;

        // 🚨 Normalize ON operand order (see hash_join_inner for rationale).
        let (left_col, right_col) =
            Self::normalize_join_columns(left_rows, right_rows, left_col, right_col);
        let left_col = left_col.as_str();
        let right_col = right_col.as_str();

        // 🔴 0.18.8: the key function of every hash join — see `join_hash_key`.
        type HashKey = JoinHashKey;
        let key_rule = self.join_key_rule(left_rows, left_col, right_rows, right_col);
        let to_hash_key = |value: &Value| join_hash_key(value, key_rule);

        // Build hash table on left
        let mut hash_table: HashMap<HashKey, Vec<&SqlRow>> =
            HashMap::with_capacity((left_rows.len() as f64 / 0.75) as usize);
        for (_, left_row) in left_rows {
            if let Some(key_val) = left_row.get(left_col) {
                if let Some(key) = to_hash_key(key_val) {
                    hash_table.entry(key).or_default().push(left_row);
                }
            }
        }

        let mut result = Vec::with_capacity(right_rows.len());
        let mut next_id = 1u64;

        for (_, right_row) in right_rows {
            let matched = if let Some(key_val) = right_row.get(right_col) {
                if let Some(key) = to_hash_key(key_val) {
                    if let Some(matching) = hash_table.get(&key) {
                        for left_row in matching {
                            result.push((next_id, self.combine_rows(left_row, right_row)));
                            next_id += 1;
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            };

            if !matched {
                result.push((next_id, self.combine_rows(null_left_row, right_row)));
                next_id += 1;
            }
        }

        Ok(result)
    }

    /// FULL OUTER JOIN: all rows from both tables (NULL where no match)
    pub(super) fn full_join(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        on_condition: &Expr,
        left_schema: &crate::types::TableSchema,
        right_schema: &crate::types::TableSchema,
    ) -> Result<Vec<(u64, SqlRow)>> {
        // Pre-compute NULL rows from schema
        let null_right_row: SqlRow = right_schema
            .columns
            .iter()
            .map(|col| (col.name.clone(), Value::Null))
            .collect();
        let null_left_row: SqlRow = left_schema
            .columns
            .iter()
            .map(|col| (col.name.clone(), Value::Null))
            .collect();

        // 🔴 0.18.8: an `ON` of an equality AND other conditions took the
        // nested loop below — every pair of rows combined and evaluated.
        let (on_equi, on_residual) = Self::split_on_conjunction(on_condition);
        if !on_residual.is_empty() {
            if let Some((left_col, right_col)) = self.extract_equi_join_columns(&on_equi) {
                if Self::equi_columns_span_sides(left_rows, right_rows, &left_col, &right_col) {
                    crate::trace_plan!(
                        "join",
                        "full hash join {left_col} = {right_col}, then ON on each matched pair"
                    );
                    return self.hash_join_on_condition(
                        left_rows,
                        right_rows,
                        &left_col,
                        &right_col,
                        on_condition,
                        true,
                        true,
                        &null_left_row,
                        &null_right_row,
                    );
                }
            }
        }

        // Try hash join optimization for equi-join
        if let Some((left_col, right_col)) = self.extract_equi_join_columns(on_condition) {
            if Self::equi_columns_span_sides(left_rows, right_rows, &left_col, &right_col) {
                crate::trace_plan!("join", "full hash join {left_col} = {right_col}");
                return self.hash_join_full(
                    left_rows,
                    right_rows,
                    &left_col,
                    &right_col,
                    &null_left_row,
                    &null_right_row,
                );
            }
        }

        // Fallback: nested loop
        crate::trace_plan!("join", "full nested loop join (no usable join key)");
        let mut result = Vec::new();
        let mut next_id = 1u64;
        let mut right_matched = vec![false; right_rows.len()];

        for (_, left_row) in left_rows {
            let mut left_matched = false;

            for (right_idx, (_, right_row)) in right_rows.iter().enumerate() {
                let combined_row = self.combine_rows(left_row, right_row);

                if self
                    .evaluator
                    .eval(on_condition, &combined_row)
                    .and_then(|val| self.to_bool(&val))
                    .unwrap_or(false)
                {
                    result.push((next_id, combined_row));
                    next_id += 1;
                    left_matched = true;
                    right_matched[right_idx] = true;
                }
            }

            if !left_matched {
                let combined_row = self.combine_rows(left_row, &null_right_row);
                result.push((next_id, combined_row));
                next_id += 1;
            }
        }

        for (right_idx, (_, right_row)) in right_rows.iter().enumerate() {
            if !right_matched[right_idx] {
                let combined_row = self.combine_rows(&null_left_row, right_row);
                result.push((next_id, combined_row));
                next_id += 1;
            }
        }

        Ok(result)
    }

    /// Hash Join for FULL OUTER JOIN equi-join
    pub(super) fn hash_join_full(
        &self,
        left_rows: &[(u64, SqlRow)],
        right_rows: &[(u64, SqlRow)],
        left_col: &str,
        right_col: &str,
        null_left_row: &SqlRow,
        null_right_row: &SqlRow,
    ) -> Result<Vec<(u64, SqlRow)>> {
        use std::collections::HashMap;

        // 🚨 Normalize ON operand order (see hash_join_inner for rationale).
        let (left_col, right_col) =
            Self::normalize_join_columns(left_rows, right_rows, left_col, right_col);
        let left_col = left_col.as_str();
        let right_col = right_col.as_str();

        // 🔴 0.18.8: the key function of every hash join — see `join_hash_key`.
        type HashKey = JoinHashKey;
        let key_rule = self.join_key_rule(left_rows, left_col, right_rows, right_col);
        let to_hash_key = |value: &Value| join_hash_key(value, key_rule);

        // Build hash table on right
        let mut hash_table: HashMap<HashKey, Vec<(usize, &SqlRow)>> =
            HashMap::with_capacity((right_rows.len() as f64 / 0.75) as usize);
        for (idx, (_, right_row)) in right_rows.iter().enumerate() {
            if let Some(key_val) = right_row.get(right_col) {
                if let Some(key) = to_hash_key(key_val) {
                    hash_table.entry(key).or_default().push((idx, right_row));
                }
            }
        }

        let mut result = Vec::with_capacity(left_rows.len() + right_rows.len());
        let mut next_id = 1u64;
        let mut right_matched = vec![false; right_rows.len()];

        // Probe with left
        for (_, left_row) in left_rows {
            let left_matched = if let Some(key_val) = left_row.get(left_col) {
                if let Some(key) = to_hash_key(key_val) {
                    if let Some(matching) = hash_table.get(&key) {
                        for &(idx, right_row) in matching {
                            result.push((next_id, self.combine_rows(left_row, right_row)));
                            next_id += 1;
                            right_matched[idx] = true;
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            };

            if !left_matched {
                result.push((next_id, self.combine_rows(left_row, null_right_row)));
                next_id += 1;
            }
        }

        // Add unmatched right rows
        for (idx, (_, right_row)) in right_rows.iter().enumerate() {
            if !right_matched[idx] {
                result.push((next_id, self.combine_rows(null_left_row, right_row)));
                next_id += 1;
            }
        }

        Ok(result)
    }

    /// Combine two SqlRows (for JOIN operations)
    /// ✅ 优化：使用 with_capacity 预分配，减少 reallocation
    pub(super) fn combine_rows(&self, left: &SqlRow, right: &SqlRow) -> SqlRow {
        // Merge two SqlRows into one. The left row's entries are cloned, the
        // right row's entries are also cloned (both sides may match multiple
        // partners in the join). Capacity pre-allocated to avoid rehashing.
        let mut combined = SqlRow::with_capacity(left.len() + right.len());
        combined.extend(left.iter().map(|(k, v)| (k.clone(), v.clone())));
        combined.extend(right.iter().map(|(k, v)| (k.clone(), v.clone())));
        combined
    }

    /// Materialize subqueries in an expression (convert to literal value lists)
    ///
    /// Example: WHERE id IN (SELECT user_id FROM orders)
    /// Becomes: WHERE id IN (1, 2, 3) [after executing subquery]
    /// Stream an IN subquery result directly into a HashSet.
    /// Skips Vec<Vec<Value>> and Vec<Expr::Literal> intermediates.
    /// Returns None if the subquery is too complex for this fast path.
    pub(super) fn stream_in_subquery_to_hashset(
        &self,
        subquery_stmt: &SelectStmt,
        _outer_col_name: &str,
    ) -> Option<(std::collections::HashSet<Value>, bool)> {
        use crate::sql::ast::TableRef;

        // Must be a simple single-table SELECT with no GROUP BY/ORDER BY/DISTINCT/HAVING
        if subquery_stmt.group_by.is_some()
            || subquery_stmt.order_by.is_some()
            || subquery_stmt.distinct
            || subquery_stmt.having.is_some()
            // 🔴 0.18.8: LIMIT / OFFSET / LATEST BY cut the subquery's result,
            // and this path read every matching row instead — `x NOT IN
            // (SELECT x FROM t … LIMIT 1)` answered with the whole column in
            // the set.
            || subquery_stmt.limit.is_some()
            || subquery_stmt.offset.is_some()
            || subquery_stmt.latest_by.is_some()
        {
            return None;
        }

        let table_name = match subquery_stmt.from.as_ref()? {
            TableRef::Table { name, .. } => name,
            _ => return None,
        };
        // 🔴 事务里对这张表有未提交写入: 这条路径直接扫存储，看不到本事务的
        // INSERT / UPDATE / DELETE（`WHERE id IN (SELECT id FROM u WHERE w > 5)`
        // 拿到的是事务开始前的集合）。让路给 execute_select_internal —— 它的
        // 扫描会叠加事务写入。
        if self.txn_has_uncommitted_writes(table_name) {
            return None;
        }

        // Get inner query's SELECT column — must be a single simple column
        let inner_col_name = match &subquery_stmt.columns[..] {
            [SelectColumn::Column(name)] => name.clone(),
            [SelectColumn::ColumnWithAlias(name, _)] => name.clone(),
            _ => return None,
        };

        let schema = self.db.get_table_schema(table_name).ok()?;
        let total_cols = schema.columns.len();
        let col_types = schema.col_types().to_vec();
        let fixed_count = crate::storage::row_format::compute_fixed_count(&col_types);

        // Resolve SELECT column position
        let bare_inner = if inner_col_name.contains('.') {
            inner_col_name.rsplit('.').next().unwrap_or(&inner_col_name)
        } else {
            &inner_col_name
        };
        let inner_col_pos = schema.get_column_position(bare_inner)?;

        // Compile WHERE (if present) for positional evaluation
        let compiled_where: Option<CompiledWhere> = subquery_stmt
            .where_clause
            .as_ref()
            .and_then(|clause| Self::compile_where(clause, &schema));
        // 🔑 WHERE 存在但编译失败 (嵌套子查询/表达式谓词等非
        // col-op-literal 形状) 时必须 decline — 继续执行会静默丢掉
        // WHERE, IN 集合变成全表 (test_bug_hunt_v76::test_nested_subquery:
        // v > (SELECT MIN(v) …) 的内层过滤被丢, 返回 {1,2,3} 而非 {2,3})。
        if subquery_stmt.where_clause.is_some() && compiled_where.is_none() {
            return None;
        }
        let mut where_positions = Vec::new();
        if let Some(ref cw) = compiled_where {
            cw.collect_positions(&mut where_positions);
        }
        let where_pos_to_idx: Vec<Option<usize>> = {
            let mut map = vec![None; total_cols];
            for (buf_idx, &schema_pos) in where_positions.iter().enumerate() {
                map[schema_pos] = Some(buf_idx);
            }
            map
        };

        // Scan and build HashSet directly.
        // IMPORTANT: columnar tables (USING COLUMN) store data in the columnar
        // SSTable, NOT in the LSM row store. The legacy raw scan path below would
        // return empty/obsolete data for columnar tables (bug: IN subquery on a
        // columnar table silently matched 0 rows). So we branch on storage type.
        let (set, has_null) = if self.db.is_columnar_table(table_name) {
            self.build_in_hashset_from_columnar(
                table_name,
                &col_types,
                inner_col_pos,
                compiled_where.as_ref(),
                &where_positions,
                &where_pos_to_idx,
            )?
        } else {
            let raw_iter = self.db.scan_table_raw_streaming(table_name).ok()?;
            let has_where = compiled_where.is_some();
            let cap = if has_where { 1024 } else { 16384 };
            let mut set = std::collections::HashSet::with_capacity(cap);
            let mut where_buf = Vec::with_capacity(where_positions.len().max(1));
            let mut has_null = false;

            for result in raw_iter {
                let (_row_id, raw_bytes) = match result {
                    Ok(r) => r,
                    Err(_) => continue,
                };

                // Phase 1: WHERE eval on partial decode
                if let Some(ref cw) = compiled_where {
                    let ctx = match crate::storage::row_format::RowParseContext::parse(
                        &raw_bytes,
                        &col_types,
                        fixed_count,
                    ) {
                        Some(c) => c,
                        None => continue,
                    };
                    if ctx
                        .decode_columns(&raw_bytes, &col_types, &where_positions, &mut where_buf)
                        .is_err()
                    {
                        continue;
                    }
                    if !cw.eval_at(&where_buf, &where_pos_to_idx).unwrap_or(false) {
                        continue;
                    }
                }

                // Phase 2: Decode the SELECT column and insert into HashSet
                let val =
                    crate::storage::row_format::get_column(&raw_bytes, &col_types, inner_col_pos)
                        .unwrap_or(Value::Null);
                if matches!(val, Value::Null) {
                    has_null = true;
                } else {
                    set.insert(val);
                }
            }
            (set, has_null)
        };

        if set.is_empty() && !has_null {
            // Empty set (no NULLs) means outer IN should match nothing
            return Some((set, false));
        }

        Some((set, has_null))
    }
}
