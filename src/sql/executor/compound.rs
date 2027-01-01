//! 复合聚合查询的拆分: 底层聚合交给各条快路径，表达式 / HAVING / ORDER BY /
//! LIMIT 在聚合结果（整表一行，或每组一行）上做。
//!
//! 🔴 `COALESCE(SUM(x), 0)`、`ROUND(AVG(x), 2)`、`SUM(a) + COUNT(*)`、
//! `SELECT k, SUM(a) * 2 … GROUP BY k` 这类"聚合外面还包着运算"的形状，值都是
//! 若干个底层聚合调用（`SUM(x)`、`COUNT(*)` …）的函数。此前它们整条走通用路径
//! —— 把全部输入行物化成 SqlRow 再逐组累加: 24 万行的表上 `SELECT SUM(a)` 是
//! 1.5ms，`SELECT SUM(a) + 1` 是 200 ~ 250ms，`GROUP BY k` 配 `SUM(a) * 2` 是
//! 363ms（配 `COUNT(*)` 是 6ms）。
//!
//! 现在把语句拆成两层:
//!
//! ```text
//! SELECT k, SUM(a) * 2 AS d FROM t WHERE … GROUP BY k HAVING SUM(a) * 2 > 10
//!   ORDER BY SUM(a) * 2 DESC, k LIMIT 3
//! ```
//! 内层（照常执行，走快路径）:
//! ```text
//! SELECT k, SUM(a) AS __mote_agg_0 FROM t WHERE … GROUP BY k
//! ```
//! 外层: 对内层的每一行，把 HAVING / SELECT / ORDER BY 里的聚合调用换成对
//! `__mote_agg_0` 的列引用之后求值，再排序、分页。
//!
//! 只在单表、无 DISTINCT / LATEST BY、表达式里没有子查询 / 窗口函数 / 索引类
//! 谓词时拆; 表达式树里留下任何"不是内层输出列"的东西就不拆，交回原有路径
//! （`QueryExecutor::execute_select_internal_unordered`）。
use super::*;

pub(super) struct AggregateSplit {
    /// 内层语句: 原样保留的 SELECT 项 + 底层聚合的隐藏列; 没有 HAVING / ORDER BY /
    /// LIMIT / OFFSET
    inner: SelectStmt,
    /// 每个 SELECT 项在内层结果行上的表达式
    select: Vec<Expr>,
    having: Option<Expr>,
    /// (表达式, 是否升序, NULLS FIRST / LAST)
    order: Vec<(Expr, bool, Option<bool>)>,
    offset: usize,
    limit: Option<usize>,
    out_cols: Vec<String>,
}

/// 表达式改写: 先对节点调用 `f`（返回 `Some` 即替换，不再下探）; 否则按原结构
/// 重建、子节点递归。只认复合节点（运算 / 函数 / CASE / IN / BETWEEN / LIKE /
/// IS NULL）; 子查询、窗口函数、索引类谓词等整块节点只交给 `f`，`f` 不处理时
/// 整棵树返回 `None`。
pub(super) fn rewrite_expr(expr: &Expr, f: &dyn Fn(&Expr) -> Option<Expr>) -> Option<Expr> {
    if let Some(e) = f(expr) {
        return Some(e);
    }
    let sub = |e: &Expr| rewrite_expr(e, f);
    Some(match expr {
        Expr::Column(_) | Expr::Literal(_) => expr.clone(),
        Expr::BinaryOp { left, op, right } => Expr::BinaryOp {
            left: Box::new(sub(left)?),
            op: op.clone(),
            right: Box::new(sub(right)?),
        },
        Expr::UnaryOp { op, expr } => Expr::UnaryOp {
            op: op.clone(),
            expr: Box::new(sub(expr)?),
        },
        Expr::FunctionCall {
            name,
            args,
            distinct,
        } => Expr::FunctionCall {
            name: name.clone(),
            args: args.iter().map(sub).collect::<Option<Vec<_>>>()?,
            distinct: *distinct,
        },
        Expr::Case { whens, else_expr } => Expr::Case {
            whens: whens
                .iter()
                .map(|(c, v)| Some((sub(c)?, sub(v)?)))
                .collect::<Option<Vec<_>>>()?,
            else_expr: match else_expr.as_deref() {
                Some(e) => Some(Box::new(sub(e)?)),
                None => None,
            },
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(sub(expr)?),
            negated: *negated,
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(sub(expr)?),
            low: Box::new(sub(low)?),
            high: Box::new(sub(high)?),
            negated: *negated,
        },
        Expr::In {
            expr,
            list,
            negated,
        } => Expr::In {
            expr: Box::new(sub(expr)?),
            list: list.iter().map(sub).collect::<Option<Vec<_>>>()?,
            negated: *negated,
        },
        Expr::InHashset {
            expr,
            set,
            negated,
            has_null,
        } => Expr::InHashset {
            expr: Box::new(sub(expr)?),
            set: set.clone(),
            negated: *negated,
            has_null: *has_null,
        },
        Expr::Like {
            expr,
            pattern,
            negated,
            escape,
        } => Expr::Like {
            expr: Box::new(sub(expr)?),
            pattern: Box::new(sub(pattern)?),
            negated: *negated,
            escape: *escape,
        },
        _ => return None,
    })
}

/// 单个聚合调用（`SUM(v)`、`COUNT(*)`、`COUNT(DISTINCT g)`、`FIRST(v, ts)`）。
fn is_aggregate_call(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::FunctionCall { name, args, .. }
            if QueryExecutor::is_aggregate_name(name)
                && !args.iter().any(QueryExecutor::is_aggregate_expr)
    )
}

/// 按先序访问这棵表达式树里的每个节点。回调返回 `false` 即整体 `Some(false)`;
/// 遇到子查询、窗口函数、索引类谓词这类不认识的节点 → `None`（不拆）。
fn visit_simple<'a>(expr: &'a Expr, on_node: &mut dyn FnMut(&'a Expr) -> bool) -> Option<bool> {
    if !on_node(expr) {
        return Some(false);
    }
    fn all<'a>(items: &[&'a Expr], on_node: &mut dyn FnMut(&'a Expr) -> bool) -> Option<bool> {
        for e in items {
            if !visit_simple(e, on_node)? {
                return Some(false);
            }
        }
        Some(true)
    }
    Some(match expr {
        Expr::Column(_) | Expr::Literal(_) => true,
        Expr::BinaryOp { left, right, .. } => all(&[left, right], on_node)?,
        Expr::UnaryOp { expr, .. } => all(&[expr], on_node)?,
        Expr::FunctionCall { args, .. } => {
            let items: Vec<&'a Expr> = args.iter().collect();
            all(&items, on_node)?
        }
        Expr::Case { whens, else_expr } => {
            for (c, v) in whens {
                if !all(&[c, v], on_node)? {
                    return Some(false);
                }
            }
            match else_expr {
                Some(e) => all(&[e], on_node)?,
                None => true,
            }
        }
        Expr::IsNull { expr, .. } => all(&[expr], on_node)?,
        Expr::Between {
            expr, low, high, ..
        } => all(&[expr, low, high], on_node)?,
        Expr::In { expr, list, .. } => {
            let mut items: Vec<&'a Expr> = Vec::with_capacity(list.len() + 1);
            items.push(expr);
            items.extend(list.iter());
            all(&items, on_node)?
        }
        Expr::InHashset { expr, .. } => all(&[expr], on_node)?,
        Expr::Like { expr, pattern, .. } => all(&[expr, pattern], on_node)?,
        _ => return None,
    })
}

/// 这棵树里出现的聚合调用（先序、按出现次序）。
fn collect_aggregate_calls<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) -> Option<()> {
    visit_simple(expr, &mut |e| {
        if is_aggregate_call(e) {
            out.push(e);
        }
        true
    })
    .map(|_| ())
}

impl QueryExecutor {
    /// 能拆就返回拆分方案; 不能拆返回 `None`（调用方照原语句执行）。
    pub(super) fn split_compound_aggregates(stmt: &SelectStmt) -> Option<AggregateSplit> {
        if stmt.distinct || stmt.latest_by.is_some() {
            return None;
        }
        if !matches!(stmt.from, Some(TableRef::Table { .. })) {
            return None;
        }
        // SELECT / HAVING / ORDER BY 里的全部表达式
        fn exprs(stmt: &SelectStmt) -> impl Iterator<Item = &Expr> {
            stmt.columns
                .iter()
                .filter_map(|c| match c {
                    SelectColumn::Expr(e, _) => Some(e),
                    _ => None,
                })
                .chain(stmt.having.as_ref())
                .chain(stmt.order_by.iter().flatten().map(|ob| &ob.expr))
        }
        if stmt.columns.iter().any(|c| matches!(c, SelectColumn::Star)) {
            return None;
        }
        // 有东西需要拆吗: SELECT / HAVING 里的复合聚合，或 ORDER BY 里对不上
        // SELECT 输出列的聚合表达式（对得上的，各条快路径自己会排）
        let compound = |e: &Expr| QueryExecutor::is_aggregate_expr(e) && !is_aggregate_call(e);
        let plain_aggs_in_select: Vec<String> = stmt
            .columns
            .iter()
            .filter_map(|c| match c {
                SelectColumn::Expr(e, _) if is_aggregate_call(e) => Some(format!("{e:?}")),
                _ => None,
            })
            .collect();
        let order_needs = stmt.order_by.iter().flatten().any(|ob| {
            QueryExecutor::is_aggregate_expr(&ob.expr)
                && !plain_aggs_in_select.contains(&format!("{:?}", ob.expr))
        });
        let having_needs = stmt.having.as_ref().is_some_and(&compound);
        let select_needs = stmt
            .columns
            .iter()
            .any(|c| matches!(c, SelectColumn::Expr(e, _) if compound(e)));
        if !(order_needs || having_needs || select_needs) {
            return None;
        }

        // 1. 底层聚合调用（按出现次序去重）
        let mut agg_calls: Vec<&Expr> = Vec::new();
        for e in exprs(stmt) {
            collect_aggregate_calls(e, &mut agg_calls)?;
        }
        // 以 Debug 串为结构键去重（与 SELECT / ORDER BY 各处的匹配同一做法）
        let mut uniq: Vec<&Expr> = Vec::with_capacity(agg_calls.len());
        for c in agg_calls {
            let key = format!("{c:?}");
            if !uniq.iter().any(|u| format!("{u:?}") == key) {
                uniq.push(c);
            }
        }
        let agg_calls = uniq;

        // 2. 内层 SELECT: 不含聚合的项与单个聚合调用的项原样保留（输出名不变，
        //    GROUP BY / 别名引用照旧成立）; 复合项换成一列列底层聚合
        let mut inner_columns: Vec<SelectColumn> = Vec::new();
        for c in &stmt.columns {
            match c {
                SelectColumn::Expr(e, _) if compound(e) => {}
                other => inner_columns.push(other.clone()),
            }
        }
        let mut call_cols: Vec<String> = Vec::with_capacity(agg_calls.len());
        for call in &agg_calls {
            let key = format!("{call:?}");
            let existing = inner_columns.iter().find(|c| match c {
                SelectColumn::Expr(e, _) if is_aggregate_call(e) => format!("{e:?}") == key,
                _ => false,
            });
            match existing {
                Some(c) => call_cols.push(QueryExecutor::default_select_column_name(
                    c,
                    inner_columns
                        .iter()
                        .position(|x| std::ptr::eq(x, c))
                        .unwrap_or(0),
                )),
                None => {
                    let name = format!("__mote_agg_{}", call_cols.len());
                    inner_columns.push(SelectColumn::Expr((*call).clone(), Some(name.clone())));
                    call_cols.push(name);
                }
            }
        }
        // 🔴 0.18.8: the inner statement keeps this one's GROUP BY, and an
        // unaliased expression that is one of its keys comes out of the inner
        // execution under its SQL text (`grouped_select_column_name`). These
        // names said `expr_<position>` for it, and the outer statement looked
        // the key up under a name the inner one never emitted: `SELECT g,
        // SUM(x) + 1, x % 2 FROM t GROUP BY g, x % 2` failed with `Column not
        // found: expr_1`. The output names follow suit — they are what the
        // paths without a compound aggregate give.
        let group_by: &[String] = stmt.group_by.as_deref().unwrap_or(&[]);
        let inner_names: Vec<String> = inner_columns
            .iter()
            .enumerate()
            .map(|(i, c)| QueryExecutor::grouped_select_column_name(c, i, group_by))
            .collect();
        // 🔴 0.18.9: two inner columns under one name — `SELECT COUNT(*) AS c,
        // SUM(h) AS c … HAVING …` — made every reference by that name find the
        // last of the two: both output columns came back with the second
        // one's value (`[455, '', 455']` for `[12, '', 455]`). The outer
        // expressions address the inner columns by name; the split needs each
        // name to say one column. Otherwise the row path answers.
        {
            let mut seen = std::collections::HashSet::new();
            if inner_names.iter().any(|n| !seen.insert(n.as_str())) {
                return None;
            }
        }
        fn bare(s: &str) -> &str {
            s.rsplit('.').next().unwrap_or(s)
        }
        // 原样保留的、不含聚合的表达式项: 与它们结构相同的引用直接指到它的输出列
        let kept_exprs: Vec<(String, String)> = inner_columns
            .iter()
            .zip(&inner_names)
            .filter_map(|(c, n)| match c {
                SelectColumn::Expr(e, _)
                    if !QueryExecutor::is_aggregate_expr(e) && !matches!(e, Expr::Column(_)) =>
                {
                    Some((format!("{e:?}"), n.clone()))
                }
                _ => None,
            })
            .collect();

        // 3. 把原语句里的表达式映射到内层输出列上
        let resolve = |e: &Expr| -> Option<Expr> {
            // 表达式的 Debug 串作结构键（字符串比较，非值语义）
            let e_key = format!("{e:?}");
            match e {
                Expr::Column(name) => {
                    let hits: Vec<&String> = inner_names
                        .iter()
                        .filter(|n| n.as_str() == name.as_str() || bare(n) == bare(name))
                        .collect();
                    match hits.as_slice() {
                        [one] => Some(Expr::Column((*one).clone())),
                        // 对不上 / 有歧义: 留给下面的校验去否决
                        _ => None,
                    }
                }
                _ if is_aggregate_call(e) => agg_calls
                    .iter()
                    .position(|c| format!("{c:?}") == e_key)
                    .map(|i| Expr::Column(call_cols[i].clone())),
                // 与某个原样保留的表达式项一模一样（`SELECT g % 3 … ORDER BY g % 3`）
                _ => kept_exprs
                    .iter()
                    .find(|(k, _)| k.as_str() == e_key.as_str())
                    .map(|(_, n)| Expr::Column(n.clone())),
            }
        };
        let map = |e: &Expr| rewrite_expr(e, &resolve);
        // SELECT 别名（`ORDER BY s DESC`、`HAVING s > 10`）先换成那一项的表达式
        // —— SQL 里 ORDER BY / HAVING 的名字先对输出列。替换进去的表达式不再
        // 展开别名（SELECT 项之间本来就引用不了别名），不会循环
        let alias_of = |name: &str| -> Option<Expr> {
            stmt.columns.iter().find_map(|c| match c {
                SelectColumn::Expr(e, Some(a)) if a == name => Some(e.clone()),
                SelectColumn::ColumnWithAlias(col, a) if a == name => {
                    Some(Expr::Column(col.clone()))
                }
                _ => None,
            })
        };
        let expand_aliases = |e: &Expr| {
            rewrite_expr(e, &|n| match n {
                Expr::Column(name) => alias_of(name),
                _ => None,
            })
            .unwrap_or_else(|| e.clone())
        };
        let mut select: Vec<Expr> = Vec::with_capacity(stmt.columns.len());
        for c in &stmt.columns {
            match c {
                SelectColumn::Column(name) | SelectColumn::ColumnWithAlias(name, _) => {
                    // 输出的是这一列本身（起了别名就按别名找）
                    select.push(match c {
                        SelectColumn::ColumnWithAlias(_, alias) => {
                            map(&Expr::Column(alias.clone()))
                        }
                        _ => map(&Expr::Column(name.clone())),
                    }?)
                }
                SelectColumn::Expr(e, _) => select.push(map(e)?),
                SelectColumn::QualifiedStar(_) => return None,
                SelectColumn::Star => return None,
            }
        }
        let having = match &stmt.having {
            Some(h) => Some(map(&expand_aliases(h))?),
            None => None,
        };
        let mut order: Vec<(Expr, bool, Option<bool>)> = Vec::new();
        for ob in stmt.order_by.iter().flatten() {
            let e = match &ob.expr {
                // 序号指原语句的 SELECT 项
                Expr::Literal(Value::Integer(n)) if *n >= 1 => select.get(*n as usize - 1)?.clone(),
                other => map(&expand_aliases(other))?,
            };
            order.push((e, ob.asc, ob.nulls_first));
        }

        // 4. 校验: 映射后的树里只能剩内层输出列 —— 留下别的列名、或任何聚合
        //    调用，都说明这个形状拆不了
        let ok = |e: &Expr| {
            visit_simple(e, &mut |n| match n {
                Expr::Column(name) => inner_names.iter().any(|c| c == name),
                other => !QueryExecutor::is_aggregate_expr(other),
            }) == Some(true)
        };
        if !select.iter().all(&ok)
            || having.as_ref().is_some_and(|h| !ok(h))
            || !order.iter().all(|(e, _, _)| ok(e))
        {
            return None;
        }

        let mut inner = stmt.clone();
        inner.columns = inner_columns;
        inner.having = None;
        inner.order_by = None;
        inner.limit = None;
        inner.offset = None;
        inner.limit_param = None;
        inner.offset_param = None;
        let out_cols: Vec<String> = stmt
            .columns
            .iter()
            .enumerate()
            .map(|(idx, c)| QueryExecutor::grouped_select_column_name(c, idx, group_by))
            .collect();
        Some(AggregateSplit {
            inner,
            select,
            having,
            order,
            offset: stmt.offset.unwrap_or(0),
            limit: stmt.limit,
            out_cols,
        })
    }

    /// 执行拆分: 内层照常执行（快路径），外层在它的结果行上求值。
    pub(super) fn execute_aggregate_split(&self, split: &AggregateSplit) -> Result<QueryResult> {
        // 内层走流式入口（各条聚合 / 分组快路径都在那里; `SELECT SUM(a)` 在 24 万行
        // 上是 0.1ms，通用路径要十几毫秒），并且带默认分组序: 没有 ORDER BY 时分组
        // 结果按分组键升序，外层稳定排序的并列项才有确定的次序。内层没有 ORDER BY /
        // LIMIT / 复合聚合，不会再次进入拆分。
        let (inner_cols, rows) = match self
            .execute_select_streaming_ref(&split.inner)?
            .materialize()?
        {
            QueryResult::Select { columns, rows } => (columns, rows),
            other => return Ok(other),
        };
        // 外层表达式的求值环境: 内层输出列名 → 位置
        let schema = TableSchema::new(
            "aggregate_source".to_string(),
            inner_cols
                .iter()
                .enumerate()
                .map(|(i, n)| crate::types::ColumnDef::new(n.clone(), ColumnType::Text, i))
                .collect(),
        );
        // (排序键, 输出行)
        let mut keyed: Vec<(Vec<Value>, Vec<Value>)> = Vec::with_capacity(rows.len());
        for row in rows {
            if let Some(h) = &split.having {
                let v = self.eval_projected_expr(h, &row, &schema)?;
                if Self::truth3(&v) != Some(true) {
                    continue;
                }
            }
            let mut out = Vec::with_capacity(split.select.len());
            for e in &split.select {
                out.push(self.eval_projected_expr(e, &row, &schema)?);
            }
            let mut keys = Vec::with_capacity(split.order.len());
            for (e, _, _) in &split.order {
                keys.push(self.eval_projected_expr(e, &row, &schema)?);
            }
            keyed.push((keys, out));
        }
        if !split.order.is_empty() {
            // 与通用路径同一套次序: 显式 NULLS FIRST / LAST，否则升序 NULL 在前、
            // 降序 NULL 在后; 值按 order_by_cmp 比
            let specs: Vec<(bool, Option<bool>)> = split
                .order
                .iter()
                .map(|(_, asc, nulls_first)| (*asc, *nulls_first))
                .collect();
            keyed.sort_by(|a, b| {
                for (i, &(asc, nulls_first)) in specs.iter().enumerate() {
                    let c = order_key_cmp(&a.0[i], &b.0[i], asc, nulls_first);
                    if c != Ordering::Equal {
                        return c;
                    }
                }
                Ordering::Equal
            });
        }
        let rows: Vec<Vec<Value>> = keyed
            .into_iter()
            .map(|(_, out)| out)
            .skip(split.offset)
            .take(split.limit.unwrap_or(usize::MAX))
            .collect();
        Ok(QueryResult::Select {
            columns: split.out_cols.clone(),
            rows,
        })
    }
}
