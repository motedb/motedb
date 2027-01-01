/// Expression evaluator - evaluates expressions against rows
use super::ast::{BinaryOperator, Expr, UnaryOperator};
use crate::database::MoteDB;
use crate::error::{MoteDBError, Result};
use crate::types::{SqlRow, Value};
use parking_lot::RwLock as PlRwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

/// ⚡ Compiled LIKE pattern for fast matching
#[derive(Debug, Clone)]
enum CompiledPattern {
    /// Exact match: "abc" (no wildcards)
    Exact(String),
    /// Prefix match: "abc%"
    Prefix(String),
    /// Suffix match: "%abc"
    Suffix(String),
    /// Contains match: "%abc%"
    Contains(String),
    /// Complex pattern with multiple wildcards
    Complex(Vec<PatternSegment>),
}

#[derive(Debug, Clone)]
enum PatternSegment {
    Literal(String),
    AnyChar,  // _
    AnyChars, // %
}

impl CompiledPattern {
    /// Compile LIKE pattern into optimized form
    fn compile(pattern: &str) -> Self {
        // Fast path: no wildcards
        if !pattern.contains('%') && !pattern.contains('_') {
            return CompiledPattern::Exact(pattern.to_string());
        }

        // Fast path: prefix match "abc%"
        if pattern.ends_with('%')
            && !pattern[..pattern.len() - 1].contains('%')
            && !pattern.contains('_')
        {
            return CompiledPattern::Prefix(pattern[..pattern.len() - 1].to_string());
        }

        // Fast path: suffix match "%abc"
        if pattern.starts_with('%') && !pattern[1..].contains('%') && !pattern.contains('_') {
            return CompiledPattern::Suffix(pattern[1..].to_string());
        }

        // Fast path: contains match "%abc%"
        if pattern.starts_with('%')
            && pattern.ends_with('%')
            && pattern.len() > 2
            && !pattern[1..pattern.len() - 1].contains('%')
            && !pattern.contains('_')
        {
            return CompiledPattern::Contains(pattern[1..pattern.len() - 1].to_string());
        }

        // Complex pattern: parse into segments
        let mut segments = Vec::new();
        let mut current_literal = String::new();

        for ch in pattern.chars() {
            match ch {
                '%' => {
                    if !current_literal.is_empty() {
                        segments.push(PatternSegment::Literal(current_literal.clone()));
                        current_literal.clear();
                    }
                    segments.push(PatternSegment::AnyChars);
                }
                '_' => {
                    if !current_literal.is_empty() {
                        segments.push(PatternSegment::Literal(current_literal.clone()));
                        current_literal.clear();
                    }
                    segments.push(PatternSegment::AnyChar);
                }
                c => {
                    current_literal.push(c);
                }
            }
        }

        if !current_literal.is_empty() {
            segments.push(PatternSegment::Literal(current_literal));
        }

        CompiledPattern::Complex(segments)
    }

    /// Fast matching against compiled pattern
    #[inline]
    fn matches(&self, text: &str) -> bool {
        match self {
            CompiledPattern::Exact(pattern) => text == pattern,
            CompiledPattern::Prefix(prefix) => text.starts_with(prefix),
            CompiledPattern::Suffix(suffix) => text.ends_with(suffix),
            CompiledPattern::Contains(substring) => text.contains(substring),
            CompiledPattern::Complex(segments) => Self::match_complex(text, segments),
        }
    }

    /// Match complex pattern with segments using DP (O(n*m) instead of exponential)
    fn match_complex(text: &str, segments: &[PatternSegment]) -> bool {
        let t: Vec<char> = text.chars().collect();
        let n = t.len();
        let m = segments.len();

        // dp[ti][si] = can we match text[ti..] against segments[si..]
        let mut dp = vec![vec![false; m + 1]; n + 1];
        dp[n][m] = true; // both empty → match

        // Fill base case: text consumed but segments remain (only % can match empty)
        for si in (0..m).rev() {
            if matches!(segments[si], PatternSegment::AnyChars) && dp[n][si + 1] {
                dp[n][si] = true;
            }
        }

        // Fill from bottom-right
        for ti in (0..n).rev() {
            for si in (0..m).rev() {
                match &segments[si] {
                    PatternSegment::AnyChars => {
                        // Match 0 chars (skip %) or 1+ chars (consume char, keep %)
                        dp[ti][si] = dp[ti][si + 1] || dp[ti + 1][si];
                    }
                    PatternSegment::AnyChar => {
                        // Match exactly one character
                        dp[ti][si] = dp[ti + 1][si + 1];
                    }
                    PatternSegment::Literal(literal) => {
                        let chars: Vec<char> = literal.chars().collect();
                        let len = chars.len();
                        if ti + len <= n {
                            let mut matches = true;
                            for (i, &c) in chars.iter().enumerate() {
                                if t[ti + i] != c {
                                    matches = false;
                                    break;
                                }
                            }
                            if matches {
                                dp[ti][si] = dp[ti + len][si + 1];
                            }
                        }
                    }
                }
            }
        }

        dp[0][0]
    }
}

pub struct ExprEvaluator {
    /// ⚡ Pattern cache: pattern string -> compiled pattern
    /// RwLock for concurrent read access (common case).
    /// 🚀 用 parking_lot::RwLock（无 poison，读路径更短），替代 std::sync::RwLock。
    /// LIKE 扫描每行调 read()，parking_lot 省 ~15-40ns/call。
    pattern_cache: Arc<PlRwLock<HashMap<String, CompiledPattern>>>,
    /// Store the last AUTO_INCREMENT value inserted (AtomicI64, i64::MIN = None)
    pub(crate) last_insert_id: AtomicI64,
}

// 🔑 M5 雷#1: 绑定参数改为 thread-local。原实现是 executor 上的共享
// RwLock<Vec<Value>> — 多线程共用一个 Database 时, bind→execute→clear
// 窗口互相踩踏: 线程 A 的查询拿到线程 B 的参数 (静默错行), 或执行时参数
// 已被 B 清空 ("Parameter ?1 not bound")。文档化并发模型与 CURRENT_TXN_ID
// 相同: bind 与 execute 在同一线程 (execute_prepared 同步串起两者),
// TLS 让并发线程天然隔离; rayon 工作线程看不到主线程参数 → 安全失败
// 而非错数据。
thread_local! {
    static TLS_PARAMS: std::cell::RefCell<Vec<Value>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

impl ExprEvaluator {
    pub fn new() -> Self {
        Self {
            pattern_cache: Arc::new(PlRwLock::new(HashMap::new())),
            last_insert_id: AtomicI64::new(i64::MIN),
        }
    }

    /// Convert days since Unix epoch to (year, month, day).
    /// Uses the civil calendar algorithm (correct for all dates).
    /// 🔑 Extract microseconds from a Value, accepting both Timestamp and
    /// Integer (treating Integer as epoch microseconds). Timestamp columns
    /// are stored as i64 micros and may read back as Integer, so date functions
    /// must coerce. Returns None for non-numeric types.
    fn value_to_micros(val: &Value) -> Option<i64> {
        match val {
            Value::Timestamp(ts) => Some(ts.as_micros()),
            // 🔴 round-21: DATE values carry no time-of-day — midnight UTC of
            // that day. YEAR/MONTH/DAY on a DATE column used to fall through
            // to None → TypeError, which projection paths masked to NULL.
            Value::Date(d) => Some(d.days() as i64 * 86_400_000_000),
            Value::Integer(i) => Some(*i),
            _ => None,
        }
    }

    /// 🔴 0.18.8: the whole days / whole seconds of a timestamp, rounded DOWN.
    /// `/` truncates toward zero; for a time before the epoch (a negative count of
    /// microseconds) that cut a second off every timestamp with a fraction, and the
    /// date functions answered for the second after it (see `tests/test_dates_before_1970.rs`).
    fn micros_to_days(micros: i64) -> i64 {
        micros.div_euclid(86_400_000_000)
    }

    fn micros_to_secs(micros: i64) -> i64 {
        micros.div_euclid(1_000_000)
    }

    fn days_to_date(days_since_epoch: i64) -> (i64, i64, i64) {
        // Shift from Unix epoch (1970-01-01) to Gregorian epoch (0000-03-01)
        // The algorithm works with a year starting on March 1 to simplify leap year handling.
        let z = days_since_epoch + 719468; // days from 0000-03-01 to 1970-01-01
        let era = if z >= 0 {
            z / 146097
        } else {
            (z - 146096) / 146097
        };
        let doe = z - era * 146097; // day of era [0, 146096]
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // year of era [0, 399]
        let y = yoe + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // day of year [0, 365]
        let mp = (5 * doy + 2) / 153; // month index [0, 11] (March=0)
        let d = doy - (153 * mp + 2) / 5 + 1; // day [1, 31]
        let m = if mp < 10 { mp + 3 } else { mp - 9 }; // month [1, 12]
        let y = if m <= 2 { y + 1 } else { y };
        (y, m, d)
    }

    pub fn with_db(_db: Arc<MoteDB>) -> Self {
        Self {
            pattern_cache: Arc::new(PlRwLock::new(HashMap::new())),
            last_insert_id: AtomicI64::new(i64::MIN),
        }
    }

    /// Set bind parameters for a parameterized query (thread-local —
    /// 见 TLS_PARAMS 注释: 共享槽在并发 bind→execute→clear 下互相踩踏)。
    pub fn set_params(&self, params: Vec<Value>) {
        TLS_PARAMS.with(|p| *p.borrow_mut() = params);
    }

    pub fn get_params(&self) -> Vec<Value> {
        TLS_PARAMS.with(|p| p.borrow().clone())
    }

    /// Clear bind parameters after execution.
    pub fn clear_params(&self) {
        TLS_PARAMS.with(|p| p.borrow_mut().clear());
    }

    /// Evaluate an expression against a row.
    /// 🚀 #[inline]：eval 是最热的递归函数，内联简单分支（Column/Literal）
    /// 减少调用开销。编译器会权衡大函数只内联热分支。
    #[inline]
    pub fn eval(&self, expr: &Expr, row: &SqlRow) -> Result<Value> {
        match expr {
            Expr::Column(name) => {
                // 🔧 FIX: Intelligent column name matching
                // Try 1: Direct match (e.g., "id" or "table.id")
                if let Some(val) = row.get(name) {
                    return Ok(val.clone());
                }

                // Try 2: Match with table prefix (e.g., "id" matches "test.id")
                // 🚀 suffix 提到循环外，避免每个 key 一次 format! 堆分配。
                let suffix = format!(".{}", name);
                let mut prefix_matches: Vec<&str> = Vec::new();
                for key in row.keys() {
                    if key.starts_with("__") {
                        continue;
                    }
                    if key.ends_with(&suffix) {
                        prefix_matches.push(key.as_str());
                    }
                }
                if prefix_matches.len() == 1 {
                    return Ok(row[prefix_matches[0]].clone());
                } else if prefix_matches.len() > 1 {
                    // 命中的键按名字排序: 行是 HashMap，迭代顺序每次不同，报错信息
                    // 不该跟着变。
                    prefix_matches.sort_unstable();
                    return Err(MoteDBError::ColumnNotFound(format!(
                        "Ambiguous column '{}' matches: {}",
                        name,
                        prefix_matches.join(", ")
                    )));
                }

                // Try 3: Strip a table qualifier from the requested name
                // (e.g. "t.v") and match the bare column name ("v") against
                // row keys that may be stored unqualified. Collect matches to
                // detect ambiguity.
                if let Some(bare) = name.rsplit('.').next() {
                    if bare != name {
                        let mut matches: Vec<&str> = Vec::new();
                        for key in row.keys() {
                            // Match against either the bare key or the
                            // qualifier-stripped tail of a qualified key.
                            let key_tail = key.rsplit('.').next().unwrap_or(key);
                            if key_tail == bare {
                                matches.push(key.as_str());
                            }
                        }
                        if matches.len() == 1 {
                            return Ok(row[matches[0]].clone());
                        } else if matches.len() > 1 {
                            matches.sort_unstable();
                            return Err(MoteDBError::ColumnNotFound(format!(
                                "Ambiguous column '{}' matches: {}",
                                name,
                                matches.join(", ")
                            )));
                        }
                    }
                }

                // Try 4: Case-insensitive match (for robustness).
                // Collect all matches to detect ambiguity — picking the first
                // match silently could return the wrong column on collision.
                // 🚀 用 eq_ignore_ascii_case（零分配），替代 key.to_lowercase() == name_lower（每 key 一次分配）。
                let mut matches: Vec<&str> = Vec::new();
                for key in row.keys() {
                    if key.eq_ignore_ascii_case(name) {
                        matches.push(key.as_str());
                    }
                }
                if matches.len() == 1 {
                    return Ok(row[matches[0]].clone());
                } else if matches.len() > 1 {
                    matches.sort_unstable();
                    return Err(MoteDBError::ColumnNotFound(format!(
                        "Ambiguous column '{}' matches: {}",
                        name,
                        matches.join(", ")
                    )));
                }

                Err(MoteDBError::ColumnNotFound(name.clone()))
            }

            Expr::Literal(val) => Ok(val.clone()),

            Expr::Parameter(idx) => {
                let params = TLS_PARAMS.with(|p| p.borrow().clone());
                if *idx == 0 {
                    return Err(MoteDBError::InvalidArgument(
                        "Unnamed ? parameter not resolved (internal error)".to_string(),
                    ));
                }
                let resolved_idx = idx - 1; // ?1 → index 0, ?2 → index 1
                params.get(resolved_idx).cloned().ok_or_else(|| {
                    MoteDBError::InvalidArgument(format!(
                        "Parameter ?{} not bound ({} parameters provided)",
                        idx,
                        params.len()
                    ))
                })
            }

            Expr::BinaryOp { left, op, right } => {
                let left_val = self.eval(left, row)?;
                let right_val = self.eval(right, row)?;
                self.eval_binary_op(op, left_val, right_val)
            }

            Expr::UnaryOp { op, expr } => {
                let val = self.eval(expr, row)?;
                self.eval_unary_op(op, val)
            }

            Expr::FunctionCall {
                name,
                args,
                distinct,
            } => self.eval_function(name, args, *distinct, row),

            Expr::In {
                expr,
                list,
                negated,
            } => {
                let val = self.eval(expr, row)?;
                // 🔴 0.18.8: an empty list holds nothing a value could be equal
                // to, so `x IN ()` is FALSE and `x NOT IN ()` TRUE — for a NULL
                // `x` too. The NULL test below answered NULL for it, and a WHERE
                // on NOT IN dropped the NULL rows.
                if list.is_empty() {
                    return Ok(Value::Bool(*negated));
                }

                // 🔑 SQL three-valued logic: NULL IN (...) → UNKNOWN (NULL),
                // not FALSE. WHERE filtering treats NULL as "not matched"
                // (is_truthy(Null) == false), so projections now correctly
                // yield NULL while WHERE behavior is unchanged.
                if matches!(val, Value::Null) {
                    return Ok(Value::Null);
                }

                // Fast path: when all items are literals, use O(1) hash comparison
                let all_literals = list.iter().all(|e| matches!(e, Expr::Literal(_)));
                if all_literals {
                    // 🔑 Track NULL presence for three-valued logic: if not found
                    // but a NULL is in the list, result is UNKNOWN (NULL).
                    let mut has_null = false;
                    let found = list.iter().any(|item| {
                        if let Expr::Literal(v) = item {
                            if matches!(v, Value::Null) {
                                has_null = true;
                            }
                            crate::sql::semantics::equal(&val, v).is_true()
                        } else {
                            false
                        }
                    });
                    // 🔑 Three-valued logic: if found → TRUE/FALSE per negated.
                    // If not found and a NULL is in the list → UNKNOWN (NULL).
                    if found {
                        return Ok(Value::Bool(!*negated));
                    }
                    if has_null {
                        return Ok(Value::Null);
                    }
                    return Ok(Value::Bool(*negated));
                }

                let mut found = false;
                let mut has_null = false;

                for item in list {
                    let item_val = self.eval(item, row)?;
                    if matches!(item_val, Value::Null) {
                        has_null = true;
                        continue;
                    }
                    if crate::sql::semantics::equal(&val, &item_val).is_true() {
                        found = true;
                        break;
                    }
                }
                // 🔑 Three-valued logic (see literal path above).
                if found {
                    Ok(Value::Bool(!*negated))
                } else if has_null {
                    Ok(Value::Null)
                } else {
                    Ok(Value::Bool(*negated))
                }
            }

            Expr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let val = self.eval(expr, row)?;
                let low_val = self.eval(low, row)?;
                let high_val = self.eval(high, row)?;

                // 🔀 L2（PR-4）: 归一偏序（Bool↔数值 TRUE=1 等）。
                //
                // 🔴 0.18.8: `x BETWEEN lo AND hi` is `x >= lo AND x <= hi`,
                // three-valued on both sides. A NULL operand made the whole
                // thing UNKNOWN; `WHERE x NOT BETWEEN 5 AND NULL` then returned
                // no row, where a row with `x < 5` is FALSE on the first side,
                // FALSE AND UNKNOWN is FALSE, and NOT FALSE keeps the row.
                use crate::sql::semantics::{compare, Cmp3, OrdOp};
                let in_range = match (
                    compare(&val, &low_val, OrdOp::Ge),
                    compare(&val, &high_val, OrdOp::Le),
                ) {
                    (Cmp3::False, _) | (_, Cmp3::False) => Cmp3::False,
                    (Cmp3::True, Cmp3::True) => Cmp3::True,
                    _ => Cmp3::Unknown,
                };
                Ok(match in_range {
                    Cmp3::True => Value::Bool(!*negated),
                    Cmp3::False => Value::Bool(*negated),
                    Cmp3::Unknown => Value::Null,
                })
            }

            Expr::Like {
                expr,
                pattern,
                negated,
                escape,
            } => {
                let val = self.eval(expr, row)?;
                let pattern_val = self.eval(pattern, row)?;

                // 🔑 SQL three-valued logic: LIKE with a NULL operand → UNKNOWN
                // (NULL). WHERE filtering treats NULL as "not matched".
                if matches!(val, Value::Null) || matches!(pattern_val, Value::Null) {
                    return Ok(Value::Null);
                }

                let matches = if let (Value::Text(s), Value::Text(p)) = (val, pattern_val) {
                    self.like_match_cached(&s, &p, *escape)
                } else {
                    false
                };

                Ok(Value::Bool(if *negated { !matches } else { matches }))
            }

            Expr::IsNull { expr, negated } => {
                let val = self.eval(expr, row)?;
                let is_null = matches!(val, Value::Null);
                Ok(Value::Bool(if *negated { !is_null } else { is_null }))
            }

            Expr::Case { whens, else_expr } => {
                for (cond, result) in whens {
                    let cond_val = self.eval(cond, row)?;
                    // SQL standard: condition must be TRUE. SQLite also treats
                    // non-zero numbers as TRUE (truthy). NULL → not matched.
                    let matched = match &cond_val {
                        Value::Bool(b) => *b,
                        Value::Integer(i) => *i != 0,
                        Value::Float(f) => *f != 0.0,
                        _ => false,
                    };
                    if matched {
                        return self.eval(result, row);
                    }
                }
                if let Some(else_e) = else_expr {
                    self.eval(else_e, row)
                } else {
                    Ok(Value::Null)
                }
            }

            Expr::Exists(_) => {
                // Correlated/EXISTS execution is done by the executor
                // (eval_correlated_expr); the bare evaluator has no subquery
                // engine. Reaching here means an unsupported context.
                if std::env::var_os("MOTE_TRACE").is_some() {
                    eprintln!("{}", std::backtrace::Backtrace::force_capture());
                }
                Err(MoteDBError::Query(
                    "EXISTS evaluation must be done by executor".into(),
                ))
            }
            Expr::Subquery(_) => {
                // Subqueries are handled at executor level, not here
                Err(MoteDBError::Query(
                    "Subquery evaluation must be done by executor".into(),
                ))
            }

            Expr::Match {
                column,
                query,
                phrase,
            } => {
                // 🔑 Row-local evaluation (round-13): the index-backed WHERE
                // path is executor-routed, but a projected
                // `SELECT MATCH(col, q) AS m` evaluates HERE — the old arm
                // returned Err, which the projection materialized as NULL
                // for every row (even matching ones). Semantics match the
                // established index path (tests/test_text_ts_search_semantics):
                // space-separated terms AND together, an explicit OR token
                // unions groups, quoted phrases match verbatim.
                // 🔴 列名按 `Expr::Column` 的规则解析（精确键 → 唯一的 `.列名` 后缀）:
                // JOIN 合并行与事务叠加行集的键带表前缀，此前只认精确键 ——
                // `… FROM d JOIN g … WHERE MATCH(body, …)` 取不到值，恒为 false。
                // 取不到（含歧义）照旧是不匹配。
                let cell = match self.eval(&Expr::Column(column.clone()), row) {
                    Ok(Value::Text(t)) => Some(t.as_str().to_string()),
                    _ => None,
                };
                Ok(Value::Bool(match_local_match(
                    cell.as_deref(),
                    query,
                    *phrase,
                )))
            }

            Expr::KnnSearch { .. } => {
                // KNN_SEARCH is handled at executor level (requires index access)
                Err(MoteDBError::Query(
                    "KNN_SEARCH must be evaluated by executor".into(),
                ))
            }

            Expr::KnnDistance { .. } => {
                // KNN_DISTANCE is handled at executor level (requires row vector data)
                Err(MoteDBError::Query(
                    "KNN_DISTANCE must be evaluated by executor".into(),
                ))
            }

            // 3D spatial expressions are computed from the row's geometry so
            // every path — SELECT-list projection, ORDER BY keys, WHERE — gets a
            // value. They used to error here ("must be evaluated by executor")
            // and the projection paths swallowed that as NULL: `SELECT id,
            // ST_DISTANCE_3D(pt, …) FROM t` returned NULL distances, and an
            // un-indexed `ORDER BY ST_DISTANCE_3D(…) LIMIT k` sorted on NULL —
            // i.e. returned arbitrary rows.
            Expr::StWithin3D {
                column,
                min_x,
                min_y,
                min_z,
                max_x,
                max_y,
                max_z,
            } => {
                if row.get("__spatial_within__").is_some() {
                    return Ok(Value::Bool(true));
                }
                let v = self.eval(&Expr::Column(column.clone()), row)?;
                Ok(Value::Bool(point3d_of(&v).is_some_and(|p| {
                    p.x >= *min_x
                        && p.x <= *max_x
                        && p.y >= *min_y
                        && p.y <= *max_y
                        && p.z >= *min_z
                        && p.z <= *max_z
                })))
            }
            Expr::StDistance3D { column, x, y, z } => {
                let v = self.eval(&Expr::Column(column.clone()), row)?;
                Ok(match point3d_of(&v) {
                    Some(p) => Value::Float(euclid3(&p, *x, *y, *z)),
                    None => Value::Null,
                })
            }
            Expr::StKnn3D { .. } => Err(MoteDBError::Query(
                "ST_KNN_3D must be evaluated by executor".into(),
            )),
            Expr::StRadius3D {
                column,
                x,
                y,
                z,
                radius,
            } => {
                if row.get("__spatial_knn__").is_some() {
                    return Ok(Value::Bool(true));
                }
                let v = self.eval(&Expr::Column(column.clone()), row)?;
                Ok(Value::Bool(
                    point3d_of(&v).is_some_and(|p| euclid3(&p, *x, *y, *z) <= *radius),
                ))
            }

            Expr::InHashset {
                expr,
                set,
                negated,
                has_null,
            } => {
                // 🚀 Pre-built HashSet from subquery materialization: O(1) per row.
                let val = self.eval(expr, row)?;
                // 🔴 0.18.8: an empty set is FALSE for IN and TRUE for NOT IN,
                // a NULL operand included (see `Expr::In`).
                if set.is_empty() && !*has_null {
                    return Ok(Value::Bool(*negated));
                }
                // 🔑 Three-valued logic, matching Expr::In: NULL IN anything →
                // UNKNOWN (NULL). WHERE filtering treats NULL as "not matched".
                if matches!(val, Value::Null) {
                    return Ok(Value::Null);
                }
                // 🔑 Use coerced equality so a BOOLEAN column matches an
                // integer-valued subquery set (TRUE IN (1)) the same way `=`
                // would. HashSet.contains uses raw Value::eq which doesn't
                // coerce Bool↔Int, so we fall back to a coerced scan.
                let found = if matches!(val, Value::Bool(_)) {
                    set.iter()
                        .any(|s| crate::sql::semantics::equal(&val, s).is_true())
                } else {
                    // Fast path: only Bool values need coercion (Integer/Float/
                    // Text already hash/eq consistently across the set type).
                    set.contains(&val)
                };
                // 🔑 Three-valued logic:
                //   - found     → IN=TRUE, NOT IN=FALSE
                //   - not found, no NULL in set → IN=FALSE, NOT IN=TRUE
                //   - not found, NULL in set    → UNKNOWN (NULL) for both
                if found {
                    Ok(Value::Bool(!*negated))
                } else if *has_null {
                    Ok(Value::Null)
                } else {
                    Ok(Value::Bool(*negated))
                }
            }

            Expr::WindowFunction { .. } => {
                // Window functions are handled at executor level (require partition data)
                Err(MoteDBError::Query(
                    "Window functions must be evaluated by executor".into(),
                ))
            }
        }
    }

    /// Coerce a pair of values for Bool/numeric equality, mirroring the
    /// coercion in `eval_binary_op`. Used by IN / InHashset so that
    /// `b IN (1)` matches a BOOLEAN column the same way `b = 1` does.
    /// 🔀 L2 委托（0.18 §A1 PR-2）: 归一唯一定义在 `semantics::coerce_pair`。
    pub(crate) fn coerce_bool_numeric(left: Value, right: Value) -> (Value, Value) {
        let (a, b) = crate::sql::semantics::coerce_pair(&left, &right);
        (a.into_owned(), b.into_owned())
    }

    /// Parse a bracketed-vector TEXT operand when the other operand is a
    /// Vector (`emb = '[1.0, 2.0]'`, `'[…]' <> emb`, `emb <-> '[…]'`), so the
    /// operators compare two Vectors. Non-vector text is left alone.
    /// 🔀 L2 委托（0.18 §A1 PR-2）。
    pub(crate) fn coerce_vector_text(left: Value, right: Value) -> (Value, Value) {
        let (a, b) = crate::sql::semantics::coerce_pair(&left, &right);
        (a.into_owned(), b.into_owned())
    }

    /// Equality with the same Bool/numeric coercion as `=`. Returns true when
    /// the two values are equal after coercion. Used by IN-list matching so
    /// `TRUE IN (1)` and `b IN (1)` (BOOLEAN column) behave like `=`.
    pub fn eval_binary_op(&self, op: &BinaryOperator, left: Value, right: Value) -> Result<Value> {
        // 🔑 Bool/Int coercion for comparisons and arithmetic: in SQL, TRUE=1
        // and FALSE=0. When one side is Bool and the other is Integer/Float,
        // coerce Bool to Integer so `1 = TRUE`, `TRUE + 0`, etc. work.
        let (left, right) = Self::coerce_bool_numeric(left, right);
        // 🔴 `emb = '[1.0, 2.0]'`: the bracketed-vector spelling arrives as
        // TEXT (no vector literal token). Parse it when the other side is a
        // Vector so every operator below sees two Vectors — bare partial_cmp
        // made `=` never match and `<>` match everything (DELETE ... WHERE
        // emb = '[…]' deleted nothing while UPDATE, on another evaluator,
        // worked).
        let (left, right) = Self::coerce_vector_text(left, right);

        // SQL three-valued logic: NULL comparison → UNKNOWN → NULL (not
        // Bool(false)).  WHERE/HAVING filtering treats NULL predicate results as
        // "not matched" at every call site (e.g. `Ok(_) => {}` skips), so this
        // is safe and gives correct projection results: `SELECT NULL = NULL`
        // yields NULL, not FALSE.
        let either_null = matches!(&left, Value::Null) || matches!(&right, Value::Null);
        if either_null {
            match op {
                // Comparison: NULL → UNKNOWN (NULL), per SQL standard
                BinaryOperator::Eq
                | BinaryOperator::Ne
                | BinaryOperator::Lt
                | BinaryOperator::Gt
                | BinaryOperator::Le
                | BinaryOperator::Ge => {
                    return Ok(Value::Null);
                }
                // AND: FALSE AND anything = FALSE; TRUE AND NULL = NULL
                BinaryOperator::And => {
                    let lb = match &left {
                        Value::Null => None,
                        v => Some(self.to_bool(v)?),
                    };
                    let rb = match &right {
                        Value::Null => None,
                        v => Some(self.to_bool(v)?),
                    };
                    // FALSE short-circuit (SQL three-valued logic)
                    if lb == Some(false) || rb == Some(false) {
                        return Ok(Value::Bool(false));
                    }
                    // Both definitively true
                    if lb == Some(true) && rb == Some(true) {
                        return Ok(Value::Bool(true));
                    }
                    // One or both NULL with no FALSE → unknown
                    return Ok(Value::Null);
                }
                // OR: TRUE OR anything = TRUE; FALSE OR NULL = NULL
                BinaryOperator::Or => {
                    let lb = match &left {
                        Value::Null => None,
                        v => Some(self.to_bool(v)?),
                    };
                    let rb = match &right {
                        Value::Null => None,
                        v => Some(self.to_bool(v)?),
                    };
                    // TRUE short-circuit
                    if lb == Some(true) || rb == Some(true) {
                        return Ok(Value::Bool(true));
                    }
                    // Both definitively false
                    if lb == Some(false) && rb == Some(false) {
                        return Ok(Value::Bool(false));
                    }
                    // One or both NULL with no TRUE → unknown
                    return Ok(Value::Null);
                }
                // Arithmetic/distance/concat: NULL propagates
                BinaryOperator::Add
                | BinaryOperator::Sub
                | BinaryOperator::Mul
                | BinaryOperator::Div
                | BinaryOperator::Mod
                | BinaryOperator::Concat
                | BinaryOperator::L2Distance
                | BinaryOperator::CosineDistance
                | BinaryOperator::DotProduct => {
                    return Ok(Value::Null);
                }
            }
        }

        // 🔀 L2 统一（0.18 §A1 PR-2）: 六比较走 sql::semantics::eval_cmp。
        // 行为对齐说明见该函数文档——Eq/Ne 从偏序路线切到相等路线
        // （NaN 向量的 `=` 现为按位判真；不可比对 Eq 仍为 False、Ne
        // 仍为 True，与 0.17 发布行为一致），Lt..Ge 不可比从 False
        // 变为 NULL（三值语义，WHERE 过滤视角等价）。
        if let Some(ord) = crate::sql::semantics::OrdOp::from_binary(op) {
            return Ok(match crate::sql::semantics::eval_cmp(&left, &right, ord) {
                crate::sql::semantics::Cmp3::True => Value::Bool(true),
                crate::sql::semantics::Cmp3::False => Value::Bool(false),
                crate::sql::semantics::Cmp3::Unknown => Value::Null,
            });
        }

        match op {
            BinaryOperator::And => {
                let left_bool = self.to_bool(&left)?;
                let right_bool = self.to_bool(&right)?;
                Ok(Value::Bool(left_bool && right_bool))
            }

            BinaryOperator::Or => {
                let left_bool = self.to_bool(&left)?;
                let right_bool = self.to_bool(&right)?;
                Ok(Value::Bool(left_bool || right_bool))
            }

            BinaryOperator::Add => self.add_values(left, right),
            BinaryOperator::Sub => self.sub_values(left, right),
            BinaryOperator::Mul => self.mul_values(left, right),
            BinaryOperator::Div => self.div_values(left, right),
            BinaryOperator::Mod => self.mod_values(left, right),

            // 🔑 String concatenation: NULL propagates (NULL || x = NULL, like
            // most databases; SQLite returns NULL too).
            BinaryOperator::Concat => {
                if matches!(&left, Value::Null) || matches!(&right, Value::Null) {
                    return Ok(Value::Null);
                }
                let l = match &left {
                    Value::Text(t) => t.to_string(),
                    Value::Integer(i) => i.to_string(),
                    Value::Float(f) => f.to_string(),
                    Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
                    _ => {
                        return Err(MoteDBError::TypeError(format!(
                            "Cannot concatenate {:?} with ||",
                            left
                        )))
                    }
                };
                let r = match &right {
                    Value::Text(t) => t.to_string(),
                    Value::Integer(i) => i.to_string(),
                    Value::Float(f) => f.to_string(),
                    Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
                    _ => {
                        return Err(MoteDBError::TypeError(format!(
                            "Cannot concatenate {:?} with ||",
                            right
                        )))
                    }
                };
                Ok(Value::text(format!("{}{}", l, r)))
            }

            // E-SQL Vector Distance Operators
            BinaryOperator::L2Distance => self.l2_distance(left, right),
            BinaryOperator::CosineDistance => self.cosine_distance(left, right),
            BinaryOperator::DotProduct => self.dot_product(left, right),
            // 六比较已在上方 eval_cmp 提前返回
            _ => unreachable!("comparison ops handled by semantics::eval_cmp"),
        }
    }

    fn eval_unary_op(&self, op: &UnaryOperator, val: Value) -> Result<Value> {
        match op {
            UnaryOperator::Not => {
                // SQL three-valued logic: NOT UNKNOWN → UNKNOWN (NULL), not TRUE.
                if matches!(val, Value::Null) {
                    return Ok(Value::Null);
                }
                let b = self.to_bool(&val)?;
                Ok(Value::Bool(!b))
            }
            UnaryOperator::Minus => {
                match val {
                    // 🔴 -NULL = NULL（SQL 的 NULL 传播）。此前落到下面的报错:
                    // `-SUM(v)` 在 SUM 为 NULL 的组上整条查询报
                    // "Cannot negate non-numeric value"，而位置求值器
                    // （eval_expr_on_row）对同一个输入返回 NULL。
                    Value::Null => Ok(Value::Null),
                    Value::Integer(i) => {
                        match i.checked_neg() {
                            Some(n) => Ok(Value::Integer(n)),
                            None => Ok(Value::Float(-(i as f64))), // i64::MIN → float
                        }
                    }
                    Value::Float(f) => Ok(Value::Float(-f)),
                    _ => Err(MoteDBError::TypeError(
                        "Cannot negate non-numeric value".to_string(),
                    )),
                }
            }
            UnaryOperator::Plus => Ok(val),
        }
    }

    fn eval_function(
        &self,
        name: &str,
        args: &[Expr],
        distinct: bool,
        row: &SqlRow,
    ) -> Result<Value> {
        // Note: distinct parameter is only used for aggregate functions like COUNT(DISTINCT)
        // It's ignored for non-aggregate functions

        let name_lower = name.to_lowercase();
        // 🚨 SQL NULL propagation: scalar functions (string, math, etc.) return
        // NULL when any argument evaluates to NULL — EXCEPT the conditional
        // functions that explicitly handle NULL (coalesce/ifnull/nullif/if),
        // concat (which also propagates but is handled below for clarity), and
        // aggregate functions (count/sum/avg/min/max/stddev/variance, which
        // skip NULLs per-row at the executor level). Apply this up front so we
        // don't have to add a Null arm to every match in the big dispatch.
        const NULL_PROPAGATING: &[&str] = &[
            "lower",
            "upper",
            "length",
            "len",
            "substr",
            "substring",
            "trim",
            "ltrim",
            "rtrim",
            "replace",
            "reverse",
            "leftstr",
            "str_left",
            "rightstr",
            "str_right",
            "repeat",
            "abs",
            "round",
            "floor",
            "ceil",
            "ceiling",
            "power",
            "pow",
            "sqrt",
            "exp",
            "ln",
            "log",
            "log10",
            "mod",
            "sign",
            "cast",
            "year",
            "month",
            "day",
            "hour",
            "minute",
            "second",
            "day_of_week",
            "to_micros",
            "date_add",
            "date_diff",
            "time_bucket",
        ];
        if NULL_PROPAGATING.contains(&name_lower.as_str()) {
            // Pre-evaluate args; if any is NULL, short-circuit to NULL.
            for arg in args {
                if matches!(self.eval(arg, row)?, Value::Null) {
                    return Ok(Value::Null);
                }
            }
        }

        match name_lower.as_str() {
            // 🆕 LAST_INSERT_ID() - returns the last AUTO_INCREMENT value
            "last_insert_id" => {
                if !args.is_empty() {
                    return Err(MoteDBError::InvalidArgument(
                        "last_insert_id() takes no arguments".to_string(),
                    ));
                }
                let v = self.last_insert_id.load(Ordering::Relaxed);
                Ok(Value::Integer(if v == i64::MIN { 0 } else { v }))
            }

            // Aggregate functions: look up pre-computed value in row (for HAVING)
            "count" | "sum" | "avg" | "min" | "max" | "stddev" | "variance" | "group_concat" => {
                // Build the column name that matches how the executor stored it.
                // 🔑 Must match expr_to_column_name's format exactly. For
                // expression args (e.g. q * p in SUM(q * p)), use the same
                // format as expr_to_column_name: "q Mul p", not Debug format.
                let key =
                    crate::sql::executor::QueryExecutor::function_call_name(name, distinct, args);
                if let Some(val) = row.get(&key) {
                    Ok(val.clone())
                } else {
                    Err(MoteDBError::NotImplemented(format!(
                        "Aggregate function {} not yet implemented",
                        name
                    )))
                }
            }

            // String functions
            "lower" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "lower() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                if let Value::Text(s) = val {
                    Ok(Value::text(s.to_lowercase()))
                } else {
                    Err(MoteDBError::TypeError(
                        "lower() requires text argument".to_string(),
                    ))
                }
            }

            "upper" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "upper() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                if let Value::Text(s) = val {
                    Ok(Value::text(s.to_uppercase()))
                } else {
                    Err(MoteDBError::TypeError(
                        "upper() requires text argument".to_string(),
                    ))
                }
            }

            "length" | "len" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "length() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match val {
                    Value::Text(s) => Ok(Value::Integer(s.chars().count() as i64)),
                    // 🔖 BLOB: byte length (SQLite semantics — LENGTH(X''..)
                    // counts bytes, not chars).
                    Value::Blob(b) => Ok(Value::Integer(b.len() as i64)),
                    _ => Err(MoteDBError::TypeError(
                        "length() requires text or blob argument".to_string(),
                    )),
                }
            }

            // 🆕 String manipulation functions
            "concat" => {
                // CONCAT(str1, str2, ...) - concatenate strings.
                // 🔑 NULL 参数被跳过而非传播 — SQLite concat() 与 PostgreSQL
                // CONCAT 的语义 (differential fuzz 对 SQLite: CONCAT(NULL,'!')
                // = '!' 而非 NULL)。要 NULL 传播用 `||`; CONCAT_WS/COALESCE
                // 不变。全 NULL 参数 → 空串 (同 SQLite/PG)。
                let mut result = String::with_capacity(args.len() * 20);
                for arg in args {
                    let val = self.eval(arg, row)?;
                    match val {
                        Value::Text(s) => result.push_str(&s),
                        Value::Integer(i) => {
                            use std::fmt::Write;
                            let _ = write!(result, "{}", i);
                        }
                        Value::Float(f) => {
                            use std::fmt::Write;
                            let _ = write!(result, "{}", f);
                        }
                        // 🔑 Bool → "1"/"0" to match the `||` operator and
                        // value_to_concat_string (GROUP_CONCAT). Previously
                        // CONCAT used "true"/"false", inconsistent with `||`.
                        Value::Bool(b) => result.push_str(if b { "1" } else { "0" }),
                        Value::Null => continue, // 跳过 NULL 参数
                        _ => {
                            use std::fmt::Write;
                            let _ = write!(result, "{:?}", val);
                        }
                    };
                }
                Ok(Value::text(result))
            }

            "substr" | "substring" => {
                // SUBSTR(text, start [, length])
                if args.len() < 2 || args.len() > 3 {
                    return Err(MoteDBError::InvalidArgument(
                        "substr() takes 2 or 3 arguments (text, start, [length])".to_string(),
                    ));
                }
                let text = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "substr() first argument must be text".to_string(),
                        ))
                    }
                };
                let char_count = text.chars().count();
                let start = match self.eval(&args[1], row)? {
                    // SQL standard: position is 1-indexed; 0 is treated as 1
                    Value::Integer(i) if i >= 0 => (i.max(1) as usize) - 1,
                    // Negative position counts from end of string.
                    // SQLite: if abs(start) >= length, start from position 1
                    // (the whole string). Otherwise start at (length - abs(start)).
                    Value::Integer(i) if i < 0 => {
                        let from_end = (-i) as usize;
                        char_count.saturating_sub(from_end)
                    }
                    _ => return Ok(Value::text(String::new())),
                };

                let result = if args.len() == 3 {
                    let length = match self.eval(&args[2], row)? {
                        Value::Integer(i) => i.max(0) as usize,
                        _ => {
                            return Err(MoteDBError::TypeError(
                                "substr() length must be integer".to_string(),
                            ))
                        }
                    };
                    text.chars().skip(start).take(length).collect()
                } else {
                    text.chars().skip(start).collect()
                };
                Ok(Value::text(result))
            }

            "trim" => {
                // TRIM(text) - remove leading and trailing whitespace
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "trim() takes 1 argument".to_string(),
                    ));
                }
                let text = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "trim() requires text argument".to_string(),
                        ))
                    }
                };
                // ✅ 优化：如果没有前后空格，直接返回原字符串（Arc clone，零分配）
                if text.trim() == text.as_str() {
                    return Ok(Value::Text(text.clone()));
                }
                // 否则才创建新字符串
                Ok(Value::text(text.trim().to_string()))
            }

            "ltrim" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "ltrim() takes 1 argument".to_string(),
                    ));
                }
                let text = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "ltrim() requires text argument".to_string(),
                        ))
                    }
                };
                // ✅ 优化：如果没有前导空格，直接返回（Arc clone，零分配）
                if text.trim_start() == text.as_str() {
                    return Ok(Value::Text(text.clone()));
                }
                Ok(Value::text(text.trim_start().to_string()))
            }

            "rtrim" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "rtrim() takes 1 argument".to_string(),
                    ));
                }
                let text = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "rtrim() requires text argument".to_string(),
                        ))
                    }
                };
                // ✅ 优化：如果没有尾随空格，直接返回（Arc clone，零分配）
                if text.trim_end() == text.as_str() {
                    return Ok(Value::Text(text.clone()));
                }
                Ok(Value::text(text.trim_end().to_string()))
            }

            "instr" => {
                // 🔑 INSTR(haystack, needle) — needle 首次出现的 1-based
                // 位置, 未命中 0, 任一为 NULL → NULL (SQLite 语义)。
                // 此前未实现: 列上下文静默返回 NULL、字面量上下文报
                // Unknown function (differential fuzz)。
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "instr() takes 2 arguments (haystack, needle)".to_string(),
                    ));
                }
                let hay = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    Value::Null => return Ok(Value::Null),
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "instr() first argument must be text".to_string(),
                        ))
                    }
                };
                let needle = match self.eval(&args[1], row)? {
                    Value::Text(s) => s,
                    Value::Null => return Ok(Value::Null),
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "instr() second argument must be text".to_string(),
                        ))
                    }
                };
                if needle.is_empty() {
                    return Ok(Value::Integer(1)); // SQLite: 空串命中位置 1
                }
                Ok(Value::Integer(match hay.find(needle.as_str()) {
                    Some(byte_pos) => hay[..byte_pos].chars().count() as i64 + 1,
                    None => 0,
                }))
            }
            "replace" => {
                // REPLACE(text, from, to) - replace all occurrences
                if args.len() != 3 {
                    return Err(MoteDBError::InvalidArgument(
                        "replace() takes 3 arguments (text, from, to)".to_string(),
                    ));
                }
                let text = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "replace() first argument must be text".to_string(),
                        ))
                    }
                };
                let from = match self.eval(&args[1], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "replace() second argument must be text".to_string(),
                        ))
                    }
                };
                let to = match self.eval(&args[2], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "replace() third argument must be text".to_string(),
                        ))
                    }
                };
                // 🔴 0.18.9: an empty `from` leaves the text as it is — as
                // PostgreSQL, MySQL and SQLite answer it. The string was
                // rebuilt with `to` between every two characters (and at both
                // ends): `REPLACE('ppl', '', 'x')` gave 'xpxpxlx'.
                if from.is_empty() {
                    return Ok(Value::Text(text));
                }
                Ok(Value::text(text.replace(from.as_str(), to.as_str())))
            }

            "reverse" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "reverse() takes 1 argument".to_string(),
                    ));
                }
                let text = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "reverse() requires text argument".to_string(),
                        ))
                    }
                };
                Ok(Value::text(text.chars().rev().collect()))
            }

            "leftstr" | "str_left" => {
                // LEFTSTR(text, length) - get leftmost N characters
                // Renamed to avoid SQL keyword conflict with LEFT JOIN
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "leftstr() takes 2 arguments".to_string(),
                    ));
                }
                let text = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "leftstr() first argument must be text".to_string(),
                        ))
                    }
                };
                let length = match self.eval(&args[1], row)? {
                    Value::Integer(i) => i.max(0) as usize,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "leftstr() second argument must be integer".to_string(),
                        ))
                    }
                };
                Ok(Value::text(text.chars().take(length).collect()))
            }

            "rightstr" | "str_right" => {
                // RIGHTSTR(text, length) - get rightmost N characters
                // Renamed to avoid SQL keyword conflict with RIGHT JOIN
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "rightstr() takes 2 arguments".to_string(),
                    ));
                }
                let text = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "rightstr() first argument must be text".to_string(),
                        ))
                    }
                };
                let length = match self.eval(&args[1], row)? {
                    Value::Integer(i) => i.max(0) as usize,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "rightstr() second argument must be integer".to_string(),
                        ))
                    }
                };
                let char_vec: Vec<char> = text.chars().collect();
                let start_idx = char_vec.len().saturating_sub(length);
                Ok(Value::text(char_vec[start_idx..].iter().collect()))
            }

            "repeat" => {
                // REPEAT(text, n) - repeat text N times
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "repeat() takes 2 arguments".to_string(),
                    ));
                }
                let text = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "repeat() first argument must be text".to_string(),
                        ))
                    }
                };
                let count = match self.eval(&args[1], row)? {
                    Value::Integer(i) => {
                        if i > 1_000_000 {
                            return Err(MoteDBError::InvalidArgument(
                                "repeat() count exceeds maximum (1,000,000)".to_string(),
                            ));
                        }
                        i.max(0) as usize
                    }
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "repeat() second argument must be integer".to_string(),
                        ))
                    }
                };
                Ok(Value::text(text.repeat(count)))
            }

            // Math functions
            "abs" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "abs() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match val {
                    Value::Integer(i) => match i.checked_abs() {
                        Some(n) => Ok(Value::Integer(n)),
                        None => Ok(Value::Float(-(i as f64))), // i64::MIN → float
                    },
                    Value::Float(f) => Ok(Value::Float(f.abs())),
                    _ => Err(MoteDBError::TypeError(
                        "abs() requires numeric argument".to_string(),
                    )),
                }
            }

            "round" => {
                // ROUND(number [, decimals])
                if args.is_empty() || args.len() > 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "round() takes 1 or 2 arguments".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                let decimals = if args.len() == 2 {
                    match self.eval(&args[1], row)? {
                        Value::Integer(i) => i as i32,
                        _ => {
                            return Err(MoteDBError::TypeError(
                                "round() decimals must be integer".to_string(),
                            ))
                        }
                    }
                } else {
                    0
                };

                match val {
                    Value::Float(f) => {
                        // 🔑 对 f64 的真实二进制值做精确十进制 half-away-from-zero
                        // 舍入 (与 SQLite/MySQL 一致)。旧的 (f*10^d).round()/10^d
                        // 被乘法自身的浮点误差污染: 48.05*10 恰好落到 480.5 →
                        // 48.1, 而 48.05 的 f64 真值是 48.04999… → 应为 48.0
                        // (differential fuzz 对 SQLite 抓出)。
                        let rounded = round_f64_half_away(f, decimals);
                        // 🔴 0.18.9: no negative zero — `ROUND(-0.4)` printed
                        // as -0 (SQLite answers 0).
                        Ok(Value::Float(if rounded == 0.0 { 0.0 } else { rounded }))
                    }
                    Value::Integer(i) => {
                        // 🔑 Bug fix: decimals was ignored for Integer input.
                        // ROUND(15, -1) = 20, ROUND(15, 2) = 15, ROUND(14, -1) = 10.
                        // Standard half-away-from-zero rounding, matching the float path.
                        if decimals >= 0 {
                            Ok(Value::Integer(i))
                        } else {
                            // Round to the nearest 10^|decimals|.
                            let factor = 10_i64.pow((-decimals) as u32);
                            // Round half away from zero:
                            let half = factor / 2;
                            let rounded = if i >= 0 {
                                ((i + half) / factor) * factor
                            } else {
                                -(((-i) + half) / factor) * factor
                            };
                            Ok(Value::Integer(rounded))
                        }
                    }
                    _ => Err(MoteDBError::TypeError(
                        "round() requires numeric argument".to_string(),
                    )),
                }
            }

            "floor" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "floor() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match val {
                    Value::Float(f) => {
                        let floored = f.floor();
                        if floored >= i64::MIN as f64 && floored <= i64::MAX as f64 {
                            Ok(Value::Integer(floored as i64))
                        } else {
                            Ok(Value::Float(floored))
                        }
                    }
                    Value::Integer(i) => Ok(Value::Integer(i)),
                    _ => Err(MoteDBError::TypeError(
                        "floor() requires numeric argument".to_string(),
                    )),
                }
            }

            "ceil" | "ceiling" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "ceil() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match val {
                    Value::Float(f) => {
                        let ceiled = f.ceil();
                        if ceiled >= i64::MIN as f64 && ceiled <= i64::MAX as f64 {
                            Ok(Value::Integer(ceiled as i64))
                        } else {
                            Ok(Value::Float(ceiled))
                        }
                    }
                    Value::Integer(i) => Ok(Value::Integer(i)),
                    _ => Err(MoteDBError::TypeError(
                        "ceil() requires numeric argument".to_string(),
                    )),
                }
            }

            "power" | "pow" => {
                // POWER(base, exponent)
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "power() takes 2 arguments".to_string(),
                    ));
                }
                let base = self.to_float(&self.eval(&args[0], row)?)?;
                let exp = self.to_float(&self.eval(&args[1], row)?)?;
                Ok(Value::Float(base.powf(exp)))
            }

            "sqrt" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "sqrt() takes 1 argument".to_string(),
                    ));
                }
                let val = self.to_float(&self.eval(&args[0], row)?)?;
                // 🔑 负数不在定义域里 → NULL（SQLite / MySQL 的规则），不是报错。
                // 此前这里报 InvalidArgument，而投影 / 派生表 / WHERE 各条路径把
                // 这个错误吞成 NULL 或 NaN，`SELECT SQRT(-4)` 却报错 —— 同一个
                // 函数四种结果。NULL 让 `WHERE SQRT(x) > 0` 过滤而不是整条查询失败。
                if val < 0.0 {
                    return Ok(Value::Null);
                }
                Ok(Value::Float(val.sqrt()))
            }

            "exp" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "exp() takes 1 argument".to_string(),
                    ));
                }
                let val = self.to_float(&self.eval(&args[0], row)?)?;
                Ok(Value::Float(val.exp()))
            }

            "ln" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "ln() takes 1 argument".to_string(),
                    ));
                }
                let val = self.to_float(&self.eval(&args[0], row)?)?;
                // 非正数不在定义域里 → NULL（同 sqrt）
                if val <= 0.0 {
                    return Ok(Value::Null);
                }
                Ok(Value::Float(val.ln()))
            }

            "log" | "log10" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "log() takes 1 argument".to_string(),
                    ));
                }
                let val = self.to_float(&self.eval(&args[0], row)?)?;
                // 非正数不在定义域里 → NULL（同 sqrt）
                if val <= 0.0 {
                    return Ok(Value::Null);
                }
                Ok(Value::Float(val.log10()))
            }

            "mod" => {
                // MOD(dividend, divisor)
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "mod() takes 2 arguments".to_string(),
                    ));
                }
                let dividend = self.eval(&args[0], row)?;
                let divisor = self.eval(&args[1], row)?;
                match (&dividend, &divisor) {
                    (Value::Integer(a), Value::Integer(b)) => {
                        if *b == 0 {
                            return Err(MoteDBError::InvalidArgument(
                                "Division by zero in mod()".to_string(),
                            ));
                        }
                        // checked_rem guards against i64::MIN % -1 overflow
                        Ok(match a.checked_rem(*b) {
                            Some(n) => Value::Integer(n),
                            None => Value::Integer(0), // x % -1 == 0 for any x
                        })
                    }
                    _ => {
                        let a = self.to_float(&dividend)?;
                        let b = self.to_float(&divisor)?;
                        if b == 0.0 {
                            return Err(MoteDBError::InvalidArgument(
                                "Division by zero in mod()".to_string(),
                            ));
                        }
                        Ok(Value::Float(a % b))
                    }
                }
            }

            "sign" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "sign() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match val {
                    Value::Integer(i) => Ok(Value::Integer(i.signum())),
                    Value::Float(f) => Ok(Value::Integer(if f > 0.0 {
                        1
                    } else if f < 0.0 {
                        -1
                    } else {
                        0
                    })),
                    _ => Err(MoteDBError::TypeError(
                        "sign() requires numeric argument".to_string(),
                    )),
                }
            }

            "random" | "rand" => {
                if !args.is_empty() {
                    return Err(MoteDBError::InvalidArgument(
                        "random() takes no arguments".to_string(),
                    ));
                }
                use std::collections::hash_map::RandomState;
                use std::hash::{BuildHasher, Hasher};
                let s = RandomState::new();
                let mut hasher = s.build_hasher();
                hasher.write_u64(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_else(|_| std::time::Duration::from_secs(0))
                        .as_nanos() as u64,
                );
                let hash = hasher.finish();
                // Convert to [0, 1) range
                Ok(Value::Float((hash as f64) / (u64::MAX as f64)))
            }

            // 🆕 Conditional functions
            "if" => {
                // IF(condition, true_value, false_value)
                if args.len() != 3 {
                    return Err(MoteDBError::InvalidArgument(
                        "if() takes 3 arguments (condition, true_value, false_value)".to_string(),
                    ));
                }
                let condition = self.eval(&args[0], row)?;
                if self.to_bool(&condition)? {
                    self.eval(&args[1], row)
                } else {
                    self.eval(&args[2], row)
                }
            }

            // 🔖 traj_sim(traj, demo) — DTW distance between two flattened
            // trajectories (64-sample × dim). `demo` may be any sample count
            // divisible by dim; it is resampled to 64 to match. NULL → NULL.
            "traj_sim" => {
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "traj_sim() takes (trajectory, demo)".to_string(),
                    ));
                }
                let a = self.eval(&args[0], row)?;
                let b = self.eval(&args[1], row)?;
                traj_sim_values(a, b)
            }
            // 🔖 snippet(text, query[, width=64]) — FTS5-style excerpt:
            // char-window around the first query-term hit, every term in the
            // window wrapped in <b></b>, "…" markers on truncation.
            "snippet" => {
                if args.len() < 2 || args.len() > 3 {
                    return Err(MoteDBError::InvalidArgument(
                        "snippet() takes (text, query[, width])".to_string(),
                    ));
                }
                let text_v = self.eval(&args[0], row)?;
                let query_v = self.eval(&args[1], row)?;
                let width = if args.len() == 3 {
                    match self.eval(&args[2], row)? {
                        Value::Integer(w) if w > 0 => w as usize,
                        _ => {
                            return Err(MoteDBError::InvalidArgument(
                                "snippet width must be a positive integer".to_string(),
                            ))
                        }
                    }
                } else {
                    64
                };
                let (Value::Text(text), Value::Text(query)) = (text_v, query_v) else {
                    return Err(MoteDBError::TypeError(
                        "snippet() requires text arguments".to_string(),
                    ));
                };
                let text = text.as_str();
                let terms: Vec<String> = query
                    .split_whitespace()
                    .map(|t| t.to_lowercase())
                    .filter(|t| !t.is_empty())
                    .collect();
                if terms.is_empty() || text.is_empty() {
                    return Ok(Value::text(head_window(text, width)));
                }
                let chars: Vec<char> = text.chars().collect();
                let lower: Vec<char> = chars
                    .iter()
                    .map(|c| c.to_lowercase().next().unwrap_or(*c))
                    .collect();
                // First char index matching the start of ANY term.
                let mut hit_char: Option<usize> = None;
                for start in 0..lower.len() {
                    for t in &terms {
                        let tc: Vec<char> = t.chars().collect();
                        if lower[start..].starts_with(&tc[..]) {
                            hit_char = Some(start);
                            break;
                        }
                    }
                    if hit_char.is_some() {
                        break;
                    }
                }
                let Some(hc) = hit_char else {
                    return Ok(Value::text(head_window(text, width)));
                };
                let lead = width / 4;
                let start_char = hc.saturating_sub(lead);
                let end_char = (start_char + width).min(chars.len());
                // Highlight terms within the window (char-wise, case-insensitive).
                let mut hl = String::new();
                let mut i = start_char;
                while i < end_char {
                    let mut matched: Option<usize> = None; // term char length
                    for t in &terms {
                        let tc: Vec<char> = t.chars().collect();
                        if i + tc.len() <= end_char && lower[i..i + tc.len()] == tc[..] {
                            let better = match matched {
                                Some(m) => tc.len() > m,
                                None => true,
                            };
                            if better {
                                matched = Some(tc.len());
                            }
                        }
                    }
                    match matched {
                        Some(m) => {
                            hl.push_str("<b>");
                            hl.extend(&chars[i..i + m]);
                            hl.push_str("</b>");
                            i += m;
                        }
                        None => {
                            hl.push(chars[i]);
                            i += 1;
                        }
                    }
                }
                let mut out = String::new();
                if start_char > 0 {
                    out.push('…');
                }
                out.push_str(&hl);
                if end_char < chars.len() {
                    out.push('…');
                }
                Ok(Value::text(out))
            }
            "coalesce" => {
                // COALESCE(val1, val2, ...) - return first non-NULL value
                if args.is_empty() {
                    return Err(MoteDBError::InvalidArgument(
                        "coalesce() requires at least 1 argument".to_string(),
                    ));
                }
                for arg in args {
                    let val = self.eval(arg, row)?;
                    if !matches!(val, Value::Null) {
                        return Ok(val);
                    }
                }
                Ok(Value::Null)
            }

            "ifnull" | "nvl" => {
                // IFNULL(value, default) - return default if value is NULL
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "ifnull() takes 2 arguments (value, default)".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                if matches!(val, Value::Null) {
                    self.eval(&args[1], row)
                } else {
                    Ok(val)
                }
            }

            "nullif" => {
                // NULLIF(val1, val2) - return NULL if val1 == val2, otherwise val1
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "nullif() takes 2 arguments".to_string(),
                    ));
                }
                let val1 = self.eval(&args[0], row)?;
                let val2 = self.eval(&args[1], row)?;
                if val1 == val2 {
                    Ok(Value::Null)
                } else {
                    Ok(val1)
                }
            }

            // E-SQL Spatial Functions
            // 🔑 ST_POINT(x, y[, z]) — 构造几何点。此前只在 parser 的
            // 特定上下文可用, 通用求值器不认识 → `loc <-> ST_POINT(...)`
            // 的 ORDER BY 键求值报 "Unknown function" (differential fuzz)。
            "st_point" => {
                if args.len() < 2 || args.len() > 3 {
                    return Err(MoteDBError::InvalidArgument(
                        "ST_POINT() takes 2 or 3 arguments".to_string(),
                    ));
                }
                let x = match self.eval(&args[0], row)? {
                    Value::Float(f) => f,
                    Value::Integer(i) => i as f64,
                    Value::Null => return Ok(Value::Null),
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "ST_POINT() coordinates must be numeric".to_string(),
                        ))
                    }
                };
                let y = match self.eval(&args[1], row)? {
                    Value::Float(f) => f,
                    Value::Integer(i) => i as f64,
                    Value::Null => return Ok(Value::Null),
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "ST_POINT() coordinates must be numeric".to_string(),
                        ))
                    }
                };
                if args.len() == 3 {
                    let z = match self.eval(&args[2], row)? {
                        Value::Float(f) => f,
                        Value::Integer(i) => i as f64,
                        Value::Null => return Ok(Value::Null),
                        _ => {
                            return Err(MoteDBError::TypeError(
                                "ST_POINT() coordinates must be numeric".to_string(),
                            ))
                        }
                    };
                    return Ok(Value::Spatial(Box::new(crate::types::Geometry::Point3D(
                        crate::types::Point3D::new(x, y, z),
                    ))));
                }
                Ok(Value::Spatial(Box::new(crate::types::Geometry::Point(
                    crate::types::Point::new(x, y),
                ))))
            }
            "st_distance" => {
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "ST_Distance() takes 2 arguments".to_string(),
                    ));
                }
                let p1 = self.eval(&args[0], row)?;
                let p2 = self.eval(&args[1], row)?;
                self.st_distance(p1, p2)
            }

            "within_radius" => {
                if args.len() != 3 {
                    return Err(MoteDBError::InvalidArgument(
                        "WITHIN_RADIUS() takes 3 arguments (point, center, radius)".to_string(),
                    ));
                }
                let point = self.eval(&args[0], row)?;
                let center = self.eval(&args[1], row)?;
                let radius = self.eval(&args[2], row)?;
                self.within_radius(point, center, radius)
            }

            "st_ontopof" => {
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "ST_OnTopOf() takes 2 arguments".to_string(),
                    ));
                }
                let p1 = self.eval(&args[0], row)?;
                let p2 = self.eval(&args[1], row)?;
                self.st_ontopof(p1, p2)
            }

            // E-SQL Text Functions
            "match" => {
                // MATCH(column, query_text)
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "MATCH() takes 2 arguments (column, query_text)".to_string(),
                    ));
                }

                // Get column name (must be a column reference, not expression)
                let column_name = match &args[0] {
                    Expr::Column(name) => name.clone(),
                    _ => {
                        return Err(MoteDBError::InvalidArgument(
                            "MATCH() first argument must be a column name".to_string(),
                        ))
                    }
                };

                // Get query text
                let query_text = match self.eval(&args[1], row)? {
                    Value::Text(s) => s,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "MATCH() query must be text".to_string(),
                        ))
                    }
                };

                // Get column value
                let column_value = row
                    .get(&column_name)
                    .ok_or_else(|| MoteDBError::ColumnNotFound(column_name.clone()))?;

                // Simple text matching: check if all query terms appear in column
                // (This is a simplified version; real implementation should use BM25 from text_fts index)
                let matches = match column_value {
                    Value::Text(text) => {
                        let text_lower = text.to_lowercase();
                        let query_lower = query_text.to_lowercase();

                        // Split query into terms
                        let terms: Vec<&str> = query_lower.split_whitespace().collect();

                        // Check if all terms appear in text
                        terms.iter().all(|term| text_lower.contains(term))
                    }
                    _ => false,
                };

                Ok(Value::Bool(matches))
            }

            "fts_match" | "fts_search" => Err(MoteDBError::NotImplemented(
                "Full-text search functions not yet implemented".to_string(),
            )),

            // Timestamp functions
            "now" => {
                // NOW() - current timestamp
                if !args.is_empty() {
                    return Err(MoteDBError::InvalidArgument(
                        "NOW() takes no arguments".to_string(),
                    ));
                }
                use crate::types::Timestamp;
                let ts = Timestamp::now();
                Ok(Value::Timestamp(ts))
            }

            "timestamp_micros" => {
                // TIMESTAMP_MICROS(value) - convert integer to timestamp
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "TIMESTAMP_MICROS() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match val {
                    Value::Integer(micros) => {
                        use crate::types::Timestamp;
                        Ok(Value::Timestamp(Timestamp::from_micros(micros)))
                    }
                    _ => Err(MoteDBError::TypeError(
                        "TIMESTAMP_MICROS() requires integer argument".to_string(),
                    )),
                }
            }

            "timestamp_millis" => {
                // TIMESTAMP_MILLIS(value) - convert integer milliseconds to timestamp
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "TIMESTAMP_MILLIS() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match val {
                    Value::Integer(millis) => {
                        use crate::types::Timestamp;
                        Ok(Value::Timestamp(Timestamp::from_millis(millis)))
                    }
                    _ => Err(MoteDBError::TypeError(
                        "TIMESTAMP_MILLIS() requires integer argument".to_string(),
                    )),
                }
            }

            "timestamp_secs" => {
                // TIMESTAMP_SECS(value) - convert integer seconds to timestamp
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "TIMESTAMP_SECS() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match val {
                    Value::Integer(secs) => {
                        use crate::types::Timestamp;
                        Ok(Value::Timestamp(Timestamp::from_secs(secs)))
                    }
                    _ => Err(MoteDBError::TypeError(
                        "TIMESTAMP_SECS() requires integer argument".to_string(),
                    )),
                }
            }

            "to_micros" => {
                // TO_MICROS(timestamp) - extract microseconds from timestamp
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "TO_MICROS() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match val {
                    Value::Timestamp(ts) => Ok(Value::Integer(ts.as_micros())),
                    _ => Err(MoteDBError::TypeError(
                        "TO_MICROS() requires timestamp argument".to_string(),
                    )),
                }
            }

            // 🆕 P1 Date/Time extraction functions
            "year" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "YEAR() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match Self::value_to_micros(&val) {
                    Some(micros) => {
                        let (y, _, _) = Self::days_to_date(Self::micros_to_days(micros));
                        Ok(Value::Integer(y))
                    }
                    None => Err(MoteDBError::TypeError(
                        "YEAR() requires timestamp argument".to_string(),
                    )),
                }
            }

            "month" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "MONTH() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match Self::value_to_micros(&val) {
                    Some(micros) => {
                        let (_, m, _) = Self::days_to_date(Self::micros_to_days(micros));
                        Ok(Value::Integer(m))
                    }
                    None => Err(MoteDBError::TypeError(
                        "MONTH() requires timestamp argument".to_string(),
                    )),
                }
            }

            "day" | "day_of_month" => {
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "DAY() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match Self::value_to_micros(&val) {
                    Some(micros) => {
                        let (_, _, d) = Self::days_to_date(Self::micros_to_days(micros));
                        Ok(Value::Integer(d))
                    }
                    None => Err(MoteDBError::TypeError(
                        "DAY() requires timestamp argument".to_string(),
                    )),
                }
            }

            "hour" => {
                // HOUR(timestamp) - extract hour (0-23)
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "HOUR() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match Self::value_to_micros(&val) {
                    Some(micros) => {
                        let secs = Self::micros_to_secs(micros);
                        // 🔑 Use rem_euclid so pre-epoch (negative) timestamps
                        // yield the correct wall-clock hour (0-23). Rust's `%`
                        // truncates toward zero, giving negative remainders for
                        // negative inputs (e.g. -1 sec → hour -1/3600 == 0 but
                        // SECOND would be -1). DAY_OF_WEEK already does this.
                        let day_secs = secs.rem_euclid(86400);
                        let hour = day_secs / 3600;
                        Ok(Value::Integer(hour))
                    }
                    None => Err(MoteDBError::TypeError(
                        "HOUR() requires timestamp argument".to_string(),
                    )),
                }
            }

            "minute" => {
                // MINUTE(timestamp) - extract minute (0-59)
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "MINUTE() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match Self::value_to_micros(&val) {
                    Some(micros) => {
                        let secs = Self::micros_to_secs(micros);
                        // 🔑 rem_euclid for pre-epoch correctness (see HOUR).
                        let day_secs = secs.rem_euclid(86400);
                        let minute = (day_secs % 3600) / 60;
                        Ok(Value::Integer(minute))
                    }
                    None => Err(MoteDBError::TypeError(
                        "MINUTE() requires timestamp argument".to_string(),
                    )),
                }
            }

            "second" => {
                // SECOND(timestamp) - extract second (0-59)
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "SECOND() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match Self::value_to_micros(&val) {
                    Some(micros) => {
                        let secs = Self::micros_to_secs(micros);
                        // 🔑 rem_euclid for pre-epoch correctness (see HOUR).
                        let second = secs.rem_euclid(60);
                        Ok(Value::Integer(second))
                    }
                    None => Err(MoteDBError::TypeError(
                        "SECOND() requires timestamp argument".to_string(),
                    )),
                }
            }

            "date_add" | "dateadd" => {
                // DATE_ADD(timestamp, interval_seconds) - add seconds to timestamp
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "DATE_ADD() takes 2 arguments (timestamp, seconds)".to_string(),
                    ));
                }
                let ts = match self.eval(&args[0], row)? {
                    Value::Timestamp(ts) => ts,
                    Value::Integer(i) => crate::types::Timestamp::from_micros(i),
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "DATE_ADD() first argument must be timestamp".to_string(),
                        ))
                    }
                };
                let seconds = match self.eval(&args[1], row)? {
                    Value::Integer(i) => i,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "DATE_ADD() second argument must be integer".to_string(),
                        ))
                    }
                };

                use crate::types::Timestamp;
                let delta_micros = seconds
                    .checked_mul(1_000_000)
                    .and_then(|d| ts.as_micros().checked_add(d))
                    .ok_or_else(|| {
                        MoteDBError::InvalidArgument("DATE_ADD() argument overflow".to_string())
                    })?;
                Ok(Value::Timestamp(Timestamp::from_micros(delta_micros)))
            }

            "date_diff" | "datediff" => {
                // DATE_DIFF(a, b) — signed difference in SECONDS (a − b).
                // 🔴 round-21: accepts DATE (midnight) and ISO text literals
                // in addition to TIMESTAMP/INTEGER micros — previously a
                // DATE column argument TypeError'd, which projection paths
                // masked to NULL.
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "DATE_DIFF() takes 2 arguments (timestamp1, timestamp2)".to_string(),
                    ));
                }
                let to_micros = |v: Value| -> Result<i64> {
                    match &v {
                        Value::Timestamp(_) | Value::Date(_) | Value::Integer(_) => {
                            Self::value_to_micros(&v).ok_or_else(|| {
                                MoteDBError::TypeError(
                                    "DATE_DIFF() argument must be a timestamp or date".to_string(),
                                )
                            })
                        }
                        Value::Text(s) => crate::types::Timestamp::parse_iso(s)
                            .map(|t| t.as_micros())
                            .ok_or_else(|| {
                                MoteDBError::TypeError(format!(
                                    "DATE_DIFF() cannot parse date literal '{s}'"
                                ))
                            }),
                        _ => Err(MoteDBError::TypeError(
                            "DATE_DIFF() argument must be a timestamp or date".to_string(),
                        )),
                    }
                };
                let m1 = to_micros(self.eval(&args[0], row)?)?;
                let m2 = to_micros(self.eval(&args[1], row)?)?;
                let diff_seconds = m1.checked_sub(m2).ok_or_else(|| {
                    MoteDBError::InvalidArgument(
                        "DATE_DIFF() timestamp difference overflow".to_string(),
                    )
                })? / 1_000_000;
                Ok(Value::Integer(diff_seconds))
            }

            "time_bucket" => {
                // TIME_BUCKET(interval_string, timestamp) - floor timestamp to bucket boundary
                // Example: TIME_BUCKET('5m', ts) → floors ts to nearest 5-minute boundary
                //          TIME_BUCKET('1h', ts) → floors ts to nearest 1-hour boundary
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "TIME_BUCKET() takes 2 arguments (interval, timestamp)".to_string(),
                    ));
                }

                // Parse interval string
                let interval_str = match self.eval(&args[0], row)? {
                    Value::Text(s) => s,
                    _ => return Err(MoteDBError::TypeError(
                        "TIME_BUCKET() first argument must be a text interval like '5m', '1h', '1d'".to_string()
                    )),
                };

                let bucket_micros = parse_interval_to_micros(&interval_str)?;

                let ts = match self.eval(&args[1], row)? {
                    Value::Timestamp(ts) => ts,
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "TIME_BUCKET() second argument must be timestamp".to_string(),
                        ))
                    }
                };

                // 🔴 0.18.8: floor, not truncate — before the epoch the two differ
                // (see `micros_to_days`).
                let floored = ts.as_micros().div_euclid(bucket_micros) * bucket_micros;
                use crate::types::Timestamp;
                Ok(Value::Timestamp(Timestamp::from_micros(floored)))
            }

            "day_of_week" | "dow" => {
                // DAY_OF_WEEK(timestamp) - extract day of week (1=Monday, 7=Sunday)
                if args.len() != 1 {
                    return Err(MoteDBError::InvalidArgument(
                        "DAY_OF_WEEK() takes 1 argument".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                match Self::value_to_micros(&val) {
                    Some(micros) => {
                        let days = Self::micros_to_days(micros);
                        // Unix epoch (1970-01-01) was Thursday (day 4)
                        // Calculate day of week: (days + 4) % 7, then map to 1-7
                        let dow = ((days + 3).rem_euclid(7)) + 1; // rem_euclid handles negative days
                        Ok(Value::Integer(dow))
                    }
                    None => Err(MoteDBError::TypeError(
                        "DAY_OF_WEEK() requires timestamp argument".to_string(),
                    )),
                }
            }

            // 🆕 Type conversion function
            "cast" => {
                // CAST(value AS type) - NOTE: In SQL this is special syntax, but we handle as function
                // Usage: CAST(column, 'INTEGER') or CAST(column, 'TEXT')
                if args.len() != 2 {
                    return Err(MoteDBError::InvalidArgument(
                        "CAST() takes 2 arguments (value, target_type)".to_string(),
                    ));
                }
                let val = self.eval(&args[0], row)?;
                // SQL: CAST(NULL AS <any_type>) → NULL
                if matches!(val, Value::Null) {
                    return Ok(Value::Null);
                }
                let target_type = match self.eval(&args[1], row)? {
                    Value::Text(s) => s.to_uppercase(),
                    _ => {
                        return Err(MoteDBError::TypeError(
                            "CAST() target type must be text".to_string(),
                        ))
                    }
                };

                match target_type.as_str() {
                    "INTEGER" | "INT" => {
                        match val {
                            Value::Integer(i) => Ok(Value::Integer(i)),
                            Value::Float(f) => {
                                // Check for overflow. f64 cannot exactly represent most i64
                                // values near ±2^63, so a pre-cast range check using f64 bounds
                                // is unreliable: i64::MAX (9223372036854775807) rounds up to
                                // 9223372036854776000.0 in f64, which exceeds 2^63, causing
                                // false-positive overflow errors. Instead, use Rust's saturating
                                // `as i64` cast (since Rust 1.45, out-of-range floats clamp to
                                // i64::MAX/MIN rather than being UB), then verify the result
                                // round-trips back to the same f64 — if it doesn't, the float
                                // was genuinely out of integer range (or NaN/inf).
                                if !f.is_finite() {
                                    return Err(MoteDBError::TypeError(format!(
                                        "{} cannot be cast to INTEGER",
                                        f
                                    )));
                                }
                                let i = f as i64;
                                if i as f64 != f.trunc() {
                                    return Err(MoteDBError::TypeError(format!(
                                        "Float {} overflows INTEGER range",
                                        f
                                    )));
                                }
                                Ok(Value::Integer(i))
                            }
                            Value::Text(s) => s.parse::<i64>().map(Value::Integer).map_err(|_| {
                                MoteDBError::TypeError("Cannot parse integer".to_string())
                            }),
                            Value::Bool(b) => Ok(Value::Integer(if b { 1 } else { 0 })),
                            Value::Timestamp(ts) => Ok(Value::Integer(ts.as_micros())),
                            _ => Err(MoteDBError::TypeError(format!(
                                "Cannot cast {:?} to INTEGER",
                                val
                            ))),
                        }
                    }
                    "FLOAT" | "REAL" | "DOUBLE" => match val {
                        Value::Float(f) => Ok(Value::Float(f)),
                        Value::Integer(i) => Ok(Value::Float(i as f64)),
                        Value::Text(s) => s
                            .parse::<f64>()
                            .map(Value::Float)
                            .map_err(|_| MoteDBError::TypeError("Cannot parse float".to_string())),
                        _ => Err(MoteDBError::TypeError(format!(
                            "Cannot cast {:?} to FLOAT",
                            val
                        ))),
                    },
                    "TEXT" | "VARCHAR" | "STRING" => {
                        // 🔴 round-21: the old catch-all was `format!("{:?}")`
                        // — CAST(date AS TEXT) leaked Rust Debug output like
                        // "Date(Date { days: 19753 })". Each type now renders
                        // in its SQL textual form.
                        let text = match val {
                            Value::Text(s) => s.as_str().to_string(),
                            Value::Integer(i) => i.to_string(),
                            Value::Float(f) => f.to_string(),
                            Value::Bool(b) => b.to_string(),
                            Value::Date(d) => d.to_iso(),
                            Value::Timestamp(ts) => ts.to_iso(),
                            // SQLite semantics: blob bytes interpreted as
                            // (possibly lossy) UTF-8 text.
                            Value::Blob(b) => String::from_utf8_lossy(b.as_slice()).into_owned(),
                            Value::Vector(v) => {
                                // SQL literal form: [1, 2, 3]
                                let parts: Vec<String> =
                                    v.0.iter().map(|x| format!("{x}")).collect();
                                format!("[{}]", parts.join(", "))
                            }
                            Value::Null => return Ok(Value::Null),
                            _ => format!("{:?}", val),
                        };
                        Ok(Value::text(text))
                    }
                    "BOOLEAN" | "BOOL" => {
                        let b = self.to_bool(&val)?;
                        Ok(Value::Bool(b))
                    }
                    "TIMESTAMP" => match val {
                        Value::Timestamp(ts) => Ok(Value::Timestamp(ts)),
                        Value::Integer(micros) => {
                            use crate::types::Timestamp;
                            Ok(Value::Timestamp(Timestamp::from_micros(micros)))
                        }
                        _ => Err(MoteDBError::TypeError(format!(
                            "Cannot cast {:?} to TIMESTAMP",
                            val
                        ))),
                    },
                    _ => Err(MoteDBError::TypeError(format!(
                        "Unknown target type: {}",
                        target_type
                    ))),
                }
            }

            _ => Err(MoteDBError::UnknownFunction(name.to_string())),
        }
    }

    // Helper functions

    fn to_bool(&self, val: &Value) -> Result<bool> {
        match val {
            Value::Bool(b) => Ok(*b),
            Value::Integer(i) => Ok(*i != 0),
            Value::Float(f) => Ok(*f != 0.0 && !f.is_nan()), // 🔧 Support Float: non-zero and non-NaN is true
            Value::Null => Ok(false),
            _ => Err(MoteDBError::TypeError(
                "Cannot convert to boolean".to_string(),
            )),
        }
    }

    fn to_float(&self, val: &Value) -> Result<f64> {
        match val {
            Value::Float(f) => Ok(*f),
            Value::Integer(i) => Ok(*i as f64),
            _ => Err(MoteDBError::TypeError(
                "Cannot convert to float".to_string(),
            )),
        }
    }

    /// A timestamp-ish operand for `± INTEGER(µs)`: an actual Timestamp, an
    /// ISO text spelling, or a DATE (midnight UTC). Round-26 added the
    /// (Timestamp, INTEGER) arms; B-03 is the literal-side shape —
    /// `WHERE ts >= '2026-01-01 00:00:00' + 60000` — where the TEXT literal
    /// TypeError'd and the WHERE filter swallowed it as "no match".
    fn timestamp_operand(v: &Value) -> Option<crate::types::Timestamp> {
        match v {
            Value::Timestamp(t) => Some(*t),
            Value::Text(s) => crate::types::Timestamp::parse_iso(s.as_str()),
            Value::Date(d) => Some(crate::types::Timestamp::from_micros(
                d.days() as i64 * 86_400_000_000,
            )),
            _ => None,
        }
    }

    fn add_values(&self, left: Value, right: Value) -> Result<Value> {
        match (left, right) {
            // 🔴 round-26: TIMESTAMP ± INTEGER(µs) — the engine's documented
            // convention (INTEGER = micros since epoch). The missing arms
            // TypeError'd, which WHERE filter paths swallowed as "no match"
            // — `WHERE at + 60000000 > x` silently returned empty.
            (Value::Timestamp(t), Value::Integer(us)) => match t.as_micros().checked_add(us) {
                Some(m) => Ok(Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                None => Err(MoteDBError::TypeError("timestamp addition overflow".into())),
            },
            (Value::Integer(us), Value::Timestamp(t)) => match t.as_micros().checked_add(us) {
                Some(m) => Ok(Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                None => Err(MoteDBError::TypeError("timestamp addition overflow".into())),
            },
            // B-03: same, with the timestamp spelled as an ISO text literal
            // ('2026-01-01 00:00:00' + 60000) or a DATE. A TEXT that does not
            // parse stays a TypeError (string + number stays meaningless).
            (Value::Text(s), Value::Integer(us)) => {
                match Self::timestamp_operand(&Value::Text(s))
                    .and_then(|t| t.as_micros().checked_add(us))
                {
                    Some(m) => Ok(Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                    None => Err(MoteDBError::TypeError(
                        "cannot add integer to this text (ISO timestamp expected)".into(),
                    )),
                }
            }
            (Value::Integer(us), Value::Text(s)) => {
                match Self::timestamp_operand(&Value::Text(s))
                    .and_then(|t| t.as_micros().checked_add(us))
                {
                    Some(m) => Ok(Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                    None => Err(MoteDBError::TypeError(
                        "cannot add this text to an integer (ISO timestamp expected)".into(),
                    )),
                }
            }
            (Value::Date(d), Value::Integer(us)) => {
                match Self::timestamp_operand(&Value::Date(d))
                    .and_then(|t| t.as_micros().checked_add(us))
                {
                    Some(m) => Ok(Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                    None => Err(MoteDBError::TypeError("timestamp addition overflow".into())),
                }
            }
            // + is commutative: the timestamp may sit on either side.
            (Value::Integer(us), Value::Date(d)) => {
                match Self::timestamp_operand(&Value::Date(d))
                    .and_then(|t| t.as_micros().checked_add(us))
                {
                    Some(m) => Ok(Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                    None => Err(MoteDBError::TypeError("timestamp addition overflow".into())),
                }
            }
            (Value::Integer(l), Value::Integer(r)) => match l.checked_add(r) {
                Some(n) => Ok(Value::Integer(n)),
                None => Ok(Value::Float(l as f64 + r as f64)),
            },
            (Value::Float(l), Value::Float(r)) => Ok(Value::Float(l + r)),
            (Value::Integer(l), Value::Float(r)) => Ok(Value::Float(l as f64 + r)),
            (Value::Float(l), Value::Integer(r)) => Ok(Value::Float(l + r as f64)),
            (Value::Text(l), Value::Text(r)) => Ok(Value::text(format!("{}{}", l, r))),
            _ => Err(MoteDBError::TypeError("Cannot add these types".to_string())),
        }
    }

    fn sub_values(&self, left: Value, right: Value) -> Result<Value> {
        match (left, right) {
            (Value::Integer(l), Value::Integer(r)) => match l.checked_sub(r) {
                Some(n) => Ok(Value::Integer(n)),
                None => Ok(Value::Float(l as f64 - r as f64)),
            },
            // 🔴 round-26: TIMESTAMP - INTEGER(µs) — see add_values.
            (Value::Timestamp(t), Value::Integer(us)) => match t.as_micros().checked_sub(us) {
                Some(m) => Ok(Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                None => Err(MoteDBError::TypeError(
                    "timestamp subtraction overflow".into(),
                )),
            },
            // B-03: TEXT/DATE spelling of the timestamp operand.
            (Value::Text(s), Value::Integer(us)) => {
                match Self::timestamp_operand(&Value::Text(s))
                    .and_then(|t| t.as_micros().checked_sub(us))
                {
                    Some(m) => Ok(Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                    None => Err(MoteDBError::TypeError(
                        "cannot subtract an integer from this text (ISO timestamp expected)".into(),
                    )),
                }
            }
            (Value::Date(d), Value::Integer(us)) => {
                match Self::timestamp_operand(&Value::Date(d))
                    .and_then(|t| t.as_micros().checked_sub(us))
                {
                    Some(m) => Ok(Value::Timestamp(crate::types::Timestamp::from_micros(m))),
                    None => Err(MoteDBError::TypeError(
                        "timestamp subtraction overflow".into(),
                    )),
                }
            }
            (Value::Float(l), Value::Float(r)) => Ok(Value::Float(l - r)),
            (Value::Integer(l), Value::Float(r)) => Ok(Value::Float(l as f64 - r)),
            (Value::Float(l), Value::Integer(r)) => Ok(Value::Float(l - r as f64)),
            _ => Err(MoteDBError::TypeError(
                "Cannot subtract these types".to_string(),
            )),
        }
    }

    fn mul_values(&self, left: Value, right: Value) -> Result<Value> {
        match (left, right) {
            (Value::Integer(l), Value::Integer(r)) => match l.checked_mul(r) {
                Some(n) => Ok(Value::Integer(n)),
                None => Ok(Value::Float(l as f64 * r as f64)),
            },
            (Value::Float(l), Value::Float(r)) => Ok(Value::Float(l * r)),
            (Value::Integer(l), Value::Float(r)) => Ok(Value::Float(l as f64 * r)),
            (Value::Float(l), Value::Integer(r)) => Ok(Value::Float(l * r as f64)),
            _ => Err(MoteDBError::TypeError(
                "Cannot multiply these types".to_string(),
            )),
        }
    }

    fn div_values(&self, left: Value, right: Value) -> Result<Value> {
        match (left, right) {
            (Value::Integer(l), Value::Integer(r)) => {
                if r == 0 {
                    return Err(MoteDBError::DivisionByZero);
                }
                match l.checked_div(r) {
                    Some(n) => Ok(Value::Integer(n)),
                    None => Ok(Value::Float(l as f64 / r as f64)), // i64::MIN / -1
                }
            }
            (Value::Float(l), Value::Float(r)) => {
                if r == 0.0 {
                    return Err(MoteDBError::DivisionByZero);
                }
                Ok(Value::Float(l / r))
            }
            (Value::Integer(l), Value::Float(r)) => {
                if r == 0.0 {
                    return Err(MoteDBError::DivisionByZero);
                }
                Ok(Value::Float(l as f64 / r))
            }
            (Value::Float(l), Value::Integer(r)) => {
                if r == 0 {
                    return Err(MoteDBError::DivisionByZero);
                }
                Ok(Value::Float(l / r as f64))
            }
            _ => Err(MoteDBError::TypeError(
                "Cannot divide these types".to_string(),
            )),
        }
    }

    /// `%`. Integers: the truncated remainder (`-7 % 5` is `-2`). A float on
    /// either side: the remainder with the sign of the dividend, as
    /// PostgreSQL's `mod` and MySQL's `%` give it (`5.5 % 2` is `1.5`,
    /// `-5.5 % 2` is `-1.5`). A zero divisor — float or integer — is
    /// `DivisionByZero`, as for `/`.
    ///
    /// 🔴 0.18.9: a float operand used to be a type error ("Modulo only works
    /// on integers") — which the positional projection paths swallowed, so
    /// `SELECT f % 2` answered NULL while `SELECT ROUND(f % 2, 1)` failed,
    /// and `GROUP BY f % 2` put every row into one group.
    fn mod_values(&self, left: Value, right: Value) -> Result<Value> {
        Self::modulo(left, right)
    }

    /// `%` — the one definition of it, for the row evaluator and the
    /// positional paths of the executor alike.
    pub(crate) fn modulo(left: Value, right: Value) -> Result<Value> {
        match (left, right) {
            (Value::Integer(l), Value::Integer(r)) => {
                if r == 0 {
                    return Err(MoteDBError::DivisionByZero);
                }
                // checked_rem guards against i64::MIN % -1 overflow
                Ok(match l.checked_rem(r) {
                    Some(n) => Value::Integer(n),
                    None => Value::Integer(0), // x % -1 == 0 for any x
                })
            }
            (Value::Integer(l), Value::Float(r)) => {
                if r == 0.0 {
                    return Err(MoteDBError::DivisionByZero);
                }
                Ok(Value::Float((l as f64) % r))
            }
            (Value::Float(l), Value::Integer(r)) => {
                if r == 0 {
                    return Err(MoteDBError::DivisionByZero);
                }
                Ok(Value::Float(l % r as f64))
            }
            (Value::Float(l), Value::Float(r)) => {
                if r == 0.0 {
                    return Err(MoteDBError::DivisionByZero);
                }
                Ok(Value::Float(l % r))
            }
            _ => Err(MoteDBError::TypeError(
                "Modulo requires numeric operands".to_string(),
            )),
        }
    }

    /// ⚡ LIKE pattern matching with compilation cache (5-10x faster)
    /// Caches compiled patterns for repeated use
    #[inline]
    fn like_match_cached(&self, text: &str, pattern: &str, escape: Option<char>) -> bool {
        // 🔖 ESCAPE'd patterns bypass the compile cache (the key would need
        // the escape char folded in; escaped patterns are rare).
        if escape.is_some() {
            return crate::sql::executor::like_match_esc(text, pattern, escape);
        }
        // Fast path: check read-only cache first.
        // 🚀 parking_lot::RwLock read 直接返回 guard（无 poison 检查）。
        {
            let cache = self.pattern_cache.read();
            if let Some(compiled) = cache.get(pattern) {
                return compiled.matches(text);
            }
        }

        // Slow path: compile and cache pattern
        let compiled = CompiledPattern::compile(pattern);
        let result = compiled.matches(text);

        // Insert into cache (write lock)
        {
            let mut cache = self.pattern_cache.write();
            // Limit cache size to prevent memory bloat
            if cache.len() < 1000 {
                cache.insert(pattern.to_string(), compiled);
            }
        }

        result
    }

    // E-SQL Vector Distance Functions

    /// L2 Distance (Euclidean): <->
    fn l2_distance(&self, left: Value, right: Value) -> Result<Value> {
        // 🔑 GEOMETRY 点之间的欧氏距离: `loc <-> ST_POINT(x, y)`。
        // Spatial 操作数不走向量切片 (differential fuzz: 此前直接报
        // "Left operand is not a vector")。
        if matches!(left, Value::Spatial(_)) || matches!(right, Value::Spatial(_)) {
            let p1 = point3d_of(&left)
                .ok_or_else(|| MoteDBError::TypeError("not a point geometry".into()))?;
            let p2 = point3d_of(&right)
                .ok_or_else(|| MoteDBError::TypeError("not a point geometry".into()))?;
            let (dx, dy, dz) = (p1.x - p2.x, p1.y - p2.y, p1.z - p2.z);
            return Ok(Value::Float((dx * dx + dy * dy + dz * dz).sqrt()));
        }
        let (v1, v2) = self.extract_vector_slices(&left, &right)?;

        if v1.len() != v2.len() {
            return Err(MoteDBError::TypeError(format!(
                "Vector dimension mismatch: {} vs {}",
                v1.len(),
                v2.len()
            )));
        }

        // 🚀 SIMD 加速（AVX2/SSE/NEON），替代标量循环（4-8x 提速）
        let dist = crate::distance::euclidean_distance(v1, v2);
        Ok(Value::Float(dist as f64))
    }

    /// Cosine Distance: <=>
    /// Returns 1 - cosine_similarity, range [0, 2]
    fn cosine_distance(&self, left: Value, right: Value) -> Result<Value> {
        let (v1, v2) = self.extract_vector_slices(&left, &right)?;

        if v1.len() != v2.len() {
            return Err(MoteDBError::TypeError(format!(
                "Vector dimension mismatch: {} vs {}",
                v1.len(),
                v2.len()
            )));
        }

        // 🚀 SIMD 加速。零向量行为：cosine_distance 内部 cosine_similarity 对零
        // 向量返回 0.0 相似度 → distance = 1.0（与旧标量实现一致）。
        let dist = crate::distance::cosine_distance(v1, v2);
        Ok(Value::Float(dist as f64))
    }

    /// Dot Product (Inner Product): <#>
    fn dot_product(&self, left: Value, right: Value) -> Result<Value> {
        let (v1, v2) = self.extract_vector_slices(&left, &right)?;

        if v1.len() != v2.len() {
            return Err(MoteDBError::TypeError(format!(
                "Vector dimension mismatch: {} vs {}",
                v1.len(),
                v2.len()
            )));
        }

        // 🚀 SIMD 加速（AVX2 FMA / NEON vfmaq）
        let dot = crate::distance::dot_product(v1, v2);
        Ok(Value::Float(dot as f64))
    }

    /// Extract vector slices from Value types (zero-copy: borrows from Value,
    /// no to_vec clone). Vector 路径借 ArcVec 内部 &[f32]，Tensor 路径借
    /// Tensor::as_f32() 的 &[f32]。
    fn extract_vector_slices<'a>(
        &self,
        left: &'a Value,
        right: &'a Value,
    ) -> Result<(&'a [f32], &'a [f32])> {
        let v1 = match left {
            Value::Vector(v) => v.as_slice(),
            Value::Tensor(t) => t.as_f32(),
            _ => {
                return Err(MoteDBError::TypeError(format!(
                    "Left operand is not a vector: {:?}",
                    left
                )))
            }
        };

        let v2 = match right {
            Value::Vector(v) => v.as_slice(),
            Value::Tensor(t) => t.as_f32(),
            _ => {
                return Err(MoteDBError::TypeError(format!(
                    "Right operand is not a vector: {:?}",
                    right
                )))
            }
        };

        Ok((v1, v2))
    }

    // E-SQL Spatial Functions

    /// ST_Distance: Compute 3D Euclidean distance between two spatial points
    fn st_distance(&self, p1: Value, p2: Value) -> Result<Value> {
        use crate::types::Geometry;

        let (x1, y1, z1) = match p1 {
            Value::Spatial(g) => match &*g {
                Geometry::Point(p) => (p.x, p.y, 0.0),
                Geometry::Point3D(p) => (p.x, p.y, p.z),
                _ => {
                    return Err(MoteDBError::TypeError(
                        "ST_Distance requires spatial point arguments".to_string(),
                    ))
                }
            },
            _ => {
                return Err(MoteDBError::TypeError(
                    "ST_Distance requires spatial point arguments".to_string(),
                ))
            }
        };

        let (x2, y2, z2) = match p2 {
            Value::Spatial(g) => match &*g {
                Geometry::Point(p) => (p.x, p.y, 0.0),
                Geometry::Point3D(p) => (p.x, p.y, p.z),
                _ => {
                    return Err(MoteDBError::TypeError(
                        "ST_Distance requires spatial point arguments".to_string(),
                    ))
                }
            },
            _ => {
                return Err(MoteDBError::TypeError(
                    "ST_Distance requires spatial point arguments".to_string(),
                ))
            }
        };

        let dist = ((x1 - x2).powi(2) + (y1 - y2).powi(2) + (z1 - z2).powi(2)).sqrt();
        Ok(Value::Float(dist))
    }

    /// WITHIN_RADIUS: Check if a point is within radius of a center point
    fn within_radius(&self, point: Value, center: Value, radius: Value) -> Result<Value> {
        use crate::types::Geometry;

        let (px, py) = match point {
            Value::Spatial(g) => match &*g {
                Geometry::Point(p) => (p.x, p.y),
                Geometry::Point3D(p) => (p.x, p.y),
                _ => {
                    return Err(MoteDBError::TypeError(
                        "WITHIN_RADIUS requires spatial point for first argument".to_string(),
                    ))
                }
            },
            _ => {
                return Err(MoteDBError::TypeError(
                    "WITHIN_RADIUS requires spatial point for first argument".to_string(),
                ))
            }
        };

        let (cx, cy) = match center {
            Value::Spatial(g) => match &*g {
                Geometry::Point(p) => (p.x, p.y),
                Geometry::Point3D(p) => (p.x, p.y),
                _ => {
                    return Err(MoteDBError::TypeError(
                        "WITHIN_RADIUS requires spatial point for center".to_string(),
                    ))
                }
            },
            _ => {
                return Err(MoteDBError::TypeError(
                    "WITHIN_RADIUS requires spatial point for center".to_string(),
                ))
            }
        };

        let r = match radius {
            Value::Float(r) => r,
            Value::Integer(i) => i as f64,
            _ => {
                return Err(MoteDBError::TypeError(
                    "WITHIN_RADIUS requires numeric radius".to_string(),
                ))
            }
        };

        let dist = ((px - cx).powi(2) + (py - cy).powi(2)).sqrt();
        Ok(Value::Bool(dist <= r))
    }

    /// ST_OnTopOf: Check if point p1 is on top of point p2 (p1.y > p2.y)
    fn st_ontopof(&self, p1: Value, p2: Value) -> Result<Value> {
        use crate::types::Geometry;

        let point1 = match p1 {
            Value::Spatial(g) => match &*g {
                Geometry::Point(p) => *p,
                _ => {
                    return Err(MoteDBError::TypeError(
                        "ST_OnTopOf requires spatial point arguments".to_string(),
                    ))
                }
            },
            _ => {
                return Err(MoteDBError::TypeError(
                    "ST_OnTopOf requires spatial point arguments".to_string(),
                ))
            }
        };

        let point2 = match p2 {
            Value::Spatial(g) => match &*g {
                Geometry::Point(p) => *p,
                _ => {
                    return Err(MoteDBError::TypeError(
                        "ST_OnTopOf requires spatial point arguments".to_string(),
                    ))
                }
            },
            _ => {
                return Err(MoteDBError::TypeError(
                    "ST_OnTopOf requires spatial point arguments".to_string(),
                ))
            }
        };

        // In 2D, "on top of" means higher Y coordinate
        // Also check if X coordinates are close (within same vertical region)
        let same_region = (point1.x - point2.x).abs() < 1.0; // Within 1 unit horizontally
        let above = point1.y > point2.y;

        Ok(Value::Bool(same_region && above))
    }
}

/// Parse interval string like '5m', '1h', '30s', '1d' to microseconds.
fn parse_interval_to_micros(interval: &str) -> crate::Result<i64> {
    let interval = interval.trim();
    if interval.is_empty() {
        return Err(crate::MoteDBError::InvalidArgument(
            "Empty interval string".to_string(),
        ));
    }

    // Split into numeric part and unit
    let (num_str, unit) = if let Some(pos) = interval.find(|c: char| !c.is_ascii_digit()) {
        (&interval[..pos], &interval[pos..])
    } else {
        (interval, "s")
    };

    let num: i64 = num_str.parse().map_err(|_| {
        crate::MoteDBError::InvalidArgument(format!("Invalid interval number: '{}'", num_str))
    })?;

    if num <= 0 {
        return Err(crate::MoteDBError::InvalidArgument(
            "Interval must be positive".to_string(),
        ));
    }

    let micros = match unit {
        "s" | "sec" | "second" | "seconds" => num.checked_mul(1_000_000),
        "m" | "min" | "minute" | "minutes" => {
            num.checked_mul(60).and_then(|v| v.checked_mul(1_000_000))
        }
        "h" | "hr" | "hour" | "hours" => {
            num.checked_mul(3600).and_then(|v| v.checked_mul(1_000_000))
        }
        "d" | "day" | "days" => num
            .checked_mul(86400)
            .and_then(|v| v.checked_mul(1_000_000)),
        _ => {
            return Err(crate::MoteDBError::InvalidArgument(format!(
                "Unknown interval unit: '{}'. Use s/m/h/d",
                unit
            )))
        }
    };

    let micros = micros.ok_or_else(|| {
        crate::MoteDBError::InvalidArgument(format!("Interval value overflow: {}", interval))
    })?;

    Ok(micros)
}

impl Default for ExprEvaluator {
    fn default() -> Self {
        Self::new()
    }
}

/// The point a GEOMETRY value denotes for 3D spatial functions: a 3D point
/// as is, a 2D point with z = 0, anything else (NULL, polygons, …) None.
pub(crate) fn point3d_of(v: &Value) -> Option<crate::types::Point3D> {
    use crate::types::Geometry;
    match v {
        Value::Spatial(g) => match &**g {
            Geometry::Point3D(p) => Some(*p),
            Geometry::Point(p) => Some(crate::types::Point3D::new(p.x, p.y, 0.0)),
            _ => None,
        },
        _ => None,
    }
}

/// Euclidean distance from `p` to (x, y, z).
pub(crate) fn euclid3(p: &crate::types::Point3D, x: f64, y: f64, z: f64) -> f64 {
    let (dx, dy, dz) = (p.x - x, p.y - y, p.z - z);
    (dx * dx + dy * dy + dz * dz).sqrt()
}

/// 🔑 ROUND(x, d): 对 f64 的真实二进制值做精确十进制 half-away-from-zero
/// 舍入。f64 的十进制展开有限 (≤17 位有效数字)，用 `{:.*}` 打出足够多位的
/// 精确展开后在字符串上舍入，避开 `(f*10^d).round()` 的乘法浮点误差
/// (48.05 → f64 真值 48.0499… → 48.0，与 SQLite/MySQL 一致)。
pub(crate) fn round_f64_half_away(v: f64, decimals: i32) -> f64 {
    if !v.is_finite() {
        return v;
    }
    if decimals < 0 {
        // 负数位: 先舍到 10^|d| 的倍数 (对二进制真值精确)，再乘回。
        let factor = 10_f64.powi(-decimals);
        return round_f64_half_away(v / factor, 0) * factor;
    }
    let decimals = decimals.min(15) as usize;
    // 展开到 decimals+16 位 — 超过 f64 精度，展开是精确的
    let s = format!("{:.*}", decimals + 16, v);
    let (neg, rest) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.as_str()),
    };
    let (int_part, frac) = match rest.split_once('.') {
        Some((a, b)) => (a, b),
        None => return v,
    };
    if frac.len() <= decimals {
        return v; // 已经精确，无需舍入
    }
    let round_up = frac.as_bytes()[decimals] >= b'5'; // half → away from zero
    let kept = &frac[..decimals];
    let (ri, rf) = if round_up {
        let mut digits = format!("{}{}", int_part, kept).into_bytes();
        let mut i = digits.len();
        loop {
            if i == 0 {
                digits.insert(0, b'1');
                break;
            }
            i -= 1;
            if digits[i] == b'9' {
                digits[i] = b'0';
            } else {
                digits[i] += 1;
                break;
            }
        }
        let all = String::from_utf8(digits).expect("ascii");
        let split = all.len() - decimals;
        let a = all[..split].to_string();
        let b = all[split..].to_string();
        (a, b)
    } else {
        (int_part.to_string(), kept.to_string())
    };
    let out = if decimals > 0 {
        format!("{}.{}", ri, rf)
    } else {
        ri
    };
    let mag = out.parse::<f64>().unwrap_or(v);
    if neg {
        -mag
    } else {
        mag
    }
}

/// Head window used by snippet() when no term matches.
fn head_window(text: &str, width: usize) -> String {
    if text.chars().count() <= width {
        return text.to_string();
    }
    let mut out: String = text.chars().take(width).collect();
    out.push('…');
    out
}

/// O(n·m·dim) DTW with rolling rows (n = m = 64, dim ≤ ~16 in practice).
pub(crate) fn traj_sim_values(a: Value, b: Value) -> Result<Value> {
    let (Value::Vector(av), Value::Vector(bv)) = (&a, &b) else {
        if matches!(a, Value::Null) || matches!(b, Value::Null) {
            return Ok(Value::Null);
        }
        return Err(MoteDBError::TypeError(
            "traj_sim() requires vector arguments (use the EPISODES traj_ columns)".to_string(),
        ));
    };
    if av.is_empty() || av.len() % crate::sql::executor::TRAJ_SAMPLES != 0 {
        return Err(MoteDBError::InvalidArgument(
            "trajectory must be a flattened 64-sample vector (EPISODES traj_ column)".to_string(),
        ));
    }
    let dim = av.len() / crate::sql::executor::TRAJ_SAMPLES;
    if bv.is_empty() || bv.len() % dim != 0 {
        return Err(MoteDBError::InvalidArgument(format!(
            "demo trajectory length {} is not a multiple of the trajectory dim {}",
            bv.len(),
            dim
        )));
    }
    // Resample the demo to 64 samples (its own sample count = len/dim).
    let p_samples = bv.len() / dim;
    let p64 = if p_samples == crate::sql::executor::TRAJ_SAMPLES {
        bv.to_vec()
    } else {
        resample_flat(
            bv.as_slice(),
            p_samples,
            crate::sql::executor::TRAJ_SAMPLES,
            dim,
        )
    };
    Ok(Value::Float(
        dtw_multi(av.as_slice(), &p64, crate::sql::executor::TRAJ_SAMPLES, dim) as f64,
    ))
}

/// Resample a flattened samples×dim series to `to` samples (per-dim linear
/// interpolation over the sample index).
fn resample_flat(v: &[f32], from: usize, to: usize, dim: usize) -> Vec<f32> {
    let denom = (to as f32 - 1.0).max(1.0);
    let mut out = Vec::with_capacity(to * dim);
    for j in 0..to {
        let pos = j as f32 * (from as f32 - 1.0) / denom;
        let i0 = (pos as usize).min(from - 1);
        let i1 = (i0 + 1).min(from - 1);
        let f = pos - i0 as f32;
        for d in 0..dim {
            let a = v[i0 * dim + d];
            let b = v[i1 * dim + d];
            out.push(a + (b - a) * f);
        }
    }
    out
}

/// O(n·m·dim) DTW with rolling rows (n = m = 64, dim ≤ ~16 in practice).
fn dtw_multi(a: &[f32], b: &[f32], samples: usize, dim: usize) -> f32 {
    let m = samples;
    let mut prev = vec![f32::INFINITY; m + 1];
    let mut cur = vec![f32::INFINITY; m + 1];
    prev[0] = 0.0;
    for i in 0..samples {
        cur[0] = f32::INFINITY;
        for j in 0..m {
            let mut d = 0f32;
            for k in 0..dim {
                let diff = a[i * dim + k] - b[j * dim + k];
                d += diff * diff;
            }
            let d = d.sqrt();
            cur[j + 1] = d + prev[j].min(prev[j + 1]).min(cur[j]);
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[m]
}

/// 🔑 Row-local MATCH semantics (round-13), shared by the evaluator and the
/// executor's positional evaluator. Mirrors the index path: whitespace
/// tokens AND together; a case-insensitive `OR` token splits alternatives
/// (any alternative fully present matches); quoted phrases match verbatim;
/// non-text cells never match.
pub(crate) fn match_local_match(cell: Option<&str>, query: &str, phrase: bool) -> bool {
    use crate::index::tokenizers::Tokenizer as _;
    let Some(hay) = cell else { return false };
    if phrase {
        return hay.contains(query);
    }
    // 🔴 round-23: the SAME AutoTokenizer policy the FTS index uses
    // (CJK → Jieba, else whitespace). The old hardcoded WhitespaceTokenizer
    // made a Chinese sentence one token — MATCH('训练') never matched
    // '深度学习模型训练', on both the indexed and row-local paths.
    let tok = crate::index::tokenizers::AutoTokenizer;
    let q: Vec<String> = tok.tokenize(query).iter().map(|t| t.text.clone()).collect();
    if q.is_empty() {
        return false;
    }
    let hay_tokens: Vec<String> = tok.tokenize(hay).iter().map(|t| t.text.clone()).collect();
    // Split alternatives on the OR operator, then AND within each.
    let mut groups: Vec<Vec<String>> = vec![Vec::new()];
    for t in q {
        if t.eq_ignore_ascii_case("or") {
            groups.push(Vec::new());
        } else {
            groups.last_mut().unwrap().push(t);
        }
    }
    groups
        .iter()
        .any(|g| !g.is_empty() && g.iter().all(|term| hay_tokens.contains(term)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::ast::{BinaryOperator, Expr, UnaryOperator};
    use crate::types::Value;

    fn eval(expr: &Expr, row: &SqlRow) -> Result<Value> {
        ExprEvaluator::new().eval(expr, row)
    }

    fn row(vals: &[(&str, Value)]) -> SqlRow {
        let mut m = SqlRow::new();
        for (k, v) in vals {
            m.insert(k.to_string(), v.clone());
        }
        m
    }

    fn lit_int(v: i64) -> Expr {
        Expr::Literal(Value::Integer(v))
    }

    fn lit_float(v: f64) -> Expr {
        Expr::Literal(Value::Float(v))
    }

    fn lit_text(v: &str) -> Expr {
        Expr::Literal(Value::Text(crate::types::ArcString::from(v)))
    }

    fn lit_null() -> Expr {
        Expr::Literal(Value::Null)
    }

    fn col(name: &str) -> Expr {
        Expr::Column(name.to_string())
    }

    // ━━━ Literals ━━━

    #[test]
    fn test_eval_literal_int() {
        assert_eq!(eval(&lit_int(42), &row(&[])).unwrap(), Value::Integer(42));
    }

    #[test]
    fn test_eval_literal_null() {
        assert_eq!(eval(&lit_null(), &row(&[])).unwrap(), Value::Null);
    }

    // ━━━ Column reference ━━━

    #[test]
    fn test_eval_column() {
        let r = row(&[
            ("id", Value::Integer(1)),
            ("name", Value::Text("alice".into())),
        ]);
        assert_eq!(eval(&col("id"), &r).unwrap(), Value::Integer(1));
        assert_eq!(eval(&col("name"), &r).unwrap(), Value::Text("alice".into()));
    }

    // ━━━ Arithmetic ━━━

    #[test]
    fn test_eval_arithmetic() {
        let r = row(&[]);
        let add = Expr::BinaryOp {
            left: Box::new(lit_int(3)),
            op: BinaryOperator::Add,
            right: Box::new(lit_int(4)),
        };
        assert_eq!(eval(&add, &r).unwrap(), Value::Integer(7));

        let sub = Expr::BinaryOp {
            left: Box::new(lit_int(10)),
            op: BinaryOperator::Sub,
            right: Box::new(lit_int(3)),
        };
        assert_eq!(eval(&sub, &r).unwrap(), Value::Integer(7));

        let mul = Expr::BinaryOp {
            left: Box::new(lit_int(6)),
            op: BinaryOperator::Mul,
            right: Box::new(lit_int(7)),
        };
        assert_eq!(eval(&mul, &r).unwrap(), Value::Integer(42));

        let div = Expr::BinaryOp {
            left: Box::new(lit_float(10.0)),
            op: BinaryOperator::Div,
            right: Box::new(lit_float(4.0)),
        };
        assert_eq!(eval(&div, &r).unwrap(), Value::Float(2.5));
    }

    // ━━━ Comparison ━━━

    #[test]
    fn test_eval_comparison() {
        let r = row(&[]);
        let eq = Expr::BinaryOp {
            left: Box::new(lit_int(1)),
            op: BinaryOperator::Eq,
            right: Box::new(lit_int(1)),
        };
        assert_eq!(eval(&eq, &r).unwrap(), Value::Bool(true));

        let ne = Expr::BinaryOp {
            left: Box::new(lit_int(1)),
            op: BinaryOperator::Ne,
            right: Box::new(lit_int(2)),
        };
        assert_eq!(eval(&ne, &r).unwrap(), Value::Bool(true));

        let lt = Expr::BinaryOp {
            left: Box::new(lit_int(1)),
            op: BinaryOperator::Lt,
            right: Box::new(lit_int(2)),
        };
        assert_eq!(eval(&lt, &r).unwrap(), Value::Bool(true));

        let gt = Expr::BinaryOp {
            left: Box::new(lit_int(2)),
            op: BinaryOperator::Gt,
            right: Box::new(lit_int(1)),
        };
        assert_eq!(eval(&gt, &r).unwrap(), Value::Bool(true));
    }

    #[test]
    fn test_eval_eq_null() {
        let r = row(&[]);
        // SQL three-valued logic: NULL = anything → UNKNOWN (NULL).
        // WHERE filtering treats NULL predicate results as "no match".
        let eq = Expr::BinaryOp {
            left: Box::new(lit_null()),
            op: BinaryOperator::Eq,
            right: Box::new(lit_int(1)),
        };
        assert_eq!(eval(&eq, &r).unwrap(), Value::Null);
    }

    // ━━━ Logic ━━━

    #[test]
    fn test_eval_and_or() {
        let r = row(&[]);
        let and_t = Expr::BinaryOp {
            left: Box::new(lit_int(1)),
            op: BinaryOperator::And,
            right: Box::new(lit_int(1)),
        };
        assert_eq!(eval(&and_t, &r).unwrap(), Value::Bool(true));

        let and_f = Expr::BinaryOp {
            left: Box::new(lit_int(1)),
            op: BinaryOperator::And,
            right: Box::new(lit_int(0)),
        };
        assert_eq!(eval(&and_f, &r).unwrap(), Value::Bool(false));

        let or_t = Expr::BinaryOp {
            left: Box::new(lit_int(0)),
            op: BinaryOperator::Or,
            right: Box::new(lit_int(1)),
        };
        assert_eq!(eval(&or_t, &r).unwrap(), Value::Bool(true));
    }

    // ━━━ IS NULL ━━━

    #[test]
    fn test_eval_is_null() {
        let r = row(&[]);
        let isnull = Expr::IsNull {
            expr: Box::new(lit_null()),
            negated: false,
        };
        assert_eq!(eval(&isnull, &r).unwrap(), Value::Bool(true));

        let notnull = Expr::IsNull {
            expr: Box::new(lit_int(1)),
            negated: true,
        };
        assert_eq!(eval(&notnull, &r).unwrap(), Value::Bool(true));
    }

    // ━━━ IN ━━━

    #[test]
    fn test_eval_in() {
        let r = row(&[]);
        let in_true = Expr::In {
            expr: Box::new(lit_int(2)),
            list: vec![lit_int(1), lit_int(2), lit_int(3)],
            negated: false,
        };
        assert_eq!(eval(&in_true, &r).unwrap(), Value::Bool(true));

        let in_false = Expr::In {
            expr: Box::new(lit_int(99)),
            list: vec![lit_int(1), lit_int(2)],
            negated: false,
        };
        assert_eq!(eval(&in_false, &r).unwrap(), Value::Bool(false));
    }

    // ━━━ BETWEEN ━━━

    #[test]
    fn test_eval_between() {
        let r = row(&[]);
        let bt = Expr::Between {
            expr: Box::new(lit_int(5)),
            low: Box::new(lit_int(1)),
            high: Box::new(lit_int(10)),
            negated: false,
        };
        assert_eq!(eval(&bt, &r).unwrap(), Value::Bool(true));

        let nb = Expr::Between {
            expr: Box::new(lit_int(0)),
            low: Box::new(lit_int(1)),
            high: Box::new(lit_int(10)),
            negated: true,
        };
        assert_eq!(eval(&nb, &r).unwrap(), Value::Bool(true));
    }

    // ━━━ LIKE ━━━

    #[test]
    fn test_eval_like() {
        let r = row(&[]);
        let like = Expr::Like {
            expr: Box::new(lit_text("hello world")),
            pattern: Box::new(lit_text("%world%")),
            negated: false,
            escape: None,
        };
        assert_eq!(eval(&like, &r).unwrap(), Value::Bool(true));

        let nlike = Expr::Like {
            expr: Box::new(lit_text("hello")),
            pattern: Box::new(lit_text("%xyz%")),
            negated: true,
            escape: None,
        };
        assert_eq!(eval(&nlike, &r).unwrap(), Value::Bool(true));
    }

    // ━━━ NOT ━━━

    #[test]
    fn test_eval_not() {
        let r = row(&[]);
        let not_true = Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr: Box::new(lit_int(1)),
        };
        assert_eq!(eval(&not_true, &r).unwrap(), Value::Bool(false));

        let not_false = Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr: Box::new(lit_int(0)),
        };
        assert_eq!(eval(&not_false, &r).unwrap(), Value::Bool(true));
    }

    // ━━━ Functions ━━━
    // COALESCE, IFNULL, NULLIF are the most commonly used

    #[test]
    fn test_eval_coalesce() {
        let r = row(&[]);
        // COALESCE(NULL, NULL, 42) = 42
        let func = Expr::FunctionCall {
            name: "COALESCE".to_string(),
            args: vec![lit_null(), lit_null(), lit_int(42)],
            distinct: false,
        };
        assert_eq!(eval(&func, &r).unwrap(), Value::Integer(42));

        // COALESCE(1, 2) = 1
        let func2 = Expr::FunctionCall {
            name: "COALESCE".to_string(),
            args: vec![lit_int(1), lit_int(2)],
            distinct: false,
        };
        assert_eq!(eval(&func2, &r).unwrap(), Value::Integer(1));
    }

    #[test]
    fn test_eval_ifnull() {
        let r = row(&[]);
        // IFNULL(NULL, 'fallback') = 'fallback'
        let func = Expr::FunctionCall {
            name: "IFNULL".to_string(),
            args: vec![lit_null(), lit_text("fallback")],
            distinct: false,
        };
        assert_eq!(eval(&func, &r).unwrap(), Value::Text("fallback".into()));

        // IFNULL(1, 2) = 1
        let func2 = Expr::FunctionCall {
            name: "IFNULL".to_string(),
            args: vec![lit_int(1), lit_int(2)],
            distinct: false,
        };
        assert_eq!(eval(&func2, &r).unwrap(), Value::Integer(1));
    }

    #[test]
    fn test_eval_abs_round() {
        let r = row(&[]);
        let abs = Expr::FunctionCall {
            name: "ABS".to_string(),
            args: vec![lit_int(-5)],
            distinct: false,
        };
        assert_eq!(eval(&abs, &r).unwrap(), Value::Integer(5));

        let round = Expr::FunctionCall {
            name: "ROUND".to_string(),
            args: vec![lit_float(3.7)],
            distinct: false,
        };
        assert_eq!(eval(&round, &r).unwrap(), Value::Float(4.0));
    }

    #[test]
    fn test_eval_length() {
        let r = row(&[]);
        let len = Expr::FunctionCall {
            name: "LENGTH".to_string(),
            args: vec![lit_text("hello")],
            distinct: false,
        };
        assert_eq!(eval(&len, &r).unwrap(), Value::Integer(5));
    }

    // ========== Regression tests ==========

    #[test]
    fn test_or_with_null_true_returns_true() {
        // TRUE OR NULL should be TRUE (not false)
        let r = row(&[]);
        let true_expr = Expr::BinaryOp {
            left: Box::new(lit_int(1)),
            op: BinaryOperator::Eq,
            right: Box::new(lit_int(1)),
        };
        let null_expr = Expr::Literal(Value::Null);

        // TRUE OR NULL
        let or_expr = Expr::BinaryOp {
            left: Box::new(true_expr.clone()),
            op: BinaryOperator::Or,
            right: Box::new(null_expr.clone()),
        };
        assert_eq!(
            eval(&or_expr, &r).unwrap(),
            Value::Bool(true),
            "TRUE OR NULL should be TRUE"
        );

        // NULL OR TRUE
        let or_expr2 = Expr::BinaryOp {
            left: Box::new(null_expr),
            op: BinaryOperator::Or,
            right: Box::new(true_expr),
        };
        assert_eq!(
            eval(&or_expr2, &r).unwrap(),
            Value::Bool(true),
            "NULL OR TRUE should be TRUE"
        );

        // FALSE OR NULL should be FALSE (unknown → false for WHERE)
        let false_expr = Expr::BinaryOp {
            left: Box::new(lit_int(1)),
            op: BinaryOperator::Eq,
            right: Box::new(lit_int(2)),
        };
        let or_expr3 = Expr::BinaryOp {
            left: Box::new(false_expr),
            op: BinaryOperator::Or,
            right: Box::new(Expr::Literal(Value::Null)),
        };
        // FALSE OR NULL = NULL in SQL three-valued logic (was incorrectly FALSE)
        assert!(
            matches!(eval(&or_expr3, &r).unwrap(), Value::Null),
            "FALSE OR NULL should be NULL"
        );
    }

    #[test]
    fn test_and_with_null_false_returns_false() {
        let r = row(&[]);
        let false_expr = Expr::BinaryOp {
            left: Box::new(lit_int(1)),
            op: BinaryOperator::Eq,
            right: Box::new(lit_int(2)),
        };

        // FALSE AND NULL should be FALSE
        let and_expr = Expr::BinaryOp {
            left: Box::new(false_expr),
            op: BinaryOperator::And,
            right: Box::new(Expr::Literal(Value::Null)),
        };
        assert_eq!(
            eval(&and_expr, &r).unwrap(),
            Value::Bool(false),
            "FALSE AND NULL should be FALSE"
        );
    }

    #[test]
    fn test_unary_minus_i64_min() {
        // i64::MIN negation should not panic
        let r = row(&[]);
        let expr = Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: Box::new(lit_int(i64::MIN)),
        };
        let result = eval(&expr, &r).unwrap();
        // Should promote to float since -i64::MIN overflows
        match result {
            Value::Float(f) => assert!(f > 0.0, "negated i64::MIN should be positive float"),
            Value::Integer(i) => assert!(i > 0, "negated i64::MIN should be positive"),
            other => panic!("expected numeric, got {:?}", other),
        }
    }

    #[test]
    fn test_integer_float_cross_type_equality() {
        // Integer(1) == Float(1.0) should be true
        let r = row(&[]);
        let expr = Expr::BinaryOp {
            left: Box::new(lit_int(1)),
            op: BinaryOperator::Eq,
            right: Box::new(lit_float(1.0)),
        };
        assert_eq!(
            eval(&expr, &r).unwrap(),
            Value::Bool(true),
            "Integer(1) == Float(1.0) should be true"
        );

        // Integer(1) != Float(2.0)
        let expr2 = Expr::BinaryOp {
            left: Box::new(lit_int(1)),
            op: BinaryOperator::Eq,
            right: Box::new(lit_float(2.0)),
        };
        assert_eq!(
            eval(&expr2, &r).unwrap(),
            Value::Bool(false),
            "Integer(1) == Float(2.0) should be false"
        );
    }

    #[test]
    fn test_abs_i64_min() {
        // abs(i64::MIN) should promote to float, not panic or wrap
        let r = row(&[]);
        let expr = Expr::FunctionCall {
            name: "abs".to_string(),
            args: vec![lit_int(i64::MIN)],
            distinct: false,
        };
        let result = eval(&expr, &r).unwrap();
        match result {
            Value::Float(f) => {
                assert!(f > 0.0, "abs(i64::MIN) should be positive float, got {}", f)
            }
            Value::Integer(i) => assert!(i > 0, "abs(i64::MIN) should be positive"),
            other => panic!("expected numeric, got {:?}", other),
        }
    }

    #[test]
    fn test_add_i64_max_overflow() {
        // i64::MAX + 1 should promote to float
        let r = row(&[]);
        let expr = Expr::BinaryOp {
            left: Box::new(lit_int(i64::MAX)),
            op: BinaryOperator::Add,
            right: Box::new(lit_int(1)),
        };
        let result = eval(&expr, &r).unwrap();
        assert!(
            matches!(result, Value::Float(_)),
            "overflow add should be float, got {:?}",
            result
        );
    }

    #[test]
    fn test_sub_i64_min_overflow() {
        // i64::MIN - 1 should promote to float
        let r = row(&[]);
        let expr = Expr::BinaryOp {
            left: Box::new(lit_int(i64::MIN)),
            op: BinaryOperator::Sub,
            right: Box::new(lit_int(1)),
        };
        let result = eval(&expr, &r).unwrap();
        assert!(
            matches!(result, Value::Float(_)),
            "overflow sub should be float, got {:?}",
            result
        );
    }

    #[test]
    fn test_mul_i64_max_overflow() {
        // i64::MAX * 2 should promote to float
        let r = row(&[]);
        let expr = Expr::BinaryOp {
            left: Box::new(lit_int(i64::MAX)),
            op: BinaryOperator::Mul,
            right: Box::new(lit_int(2)),
        };
        let result = eval(&expr, &r).unwrap();
        assert!(
            matches!(result, Value::Float(_)),
            "overflow mul should be float, got {:?}",
            result
        );
    }

    #[test]
    fn test_div_i64_min_by_neg1() {
        // i64::MIN / -1 should promote to float
        let r = row(&[]);
        let expr = Expr::BinaryOp {
            left: Box::new(lit_int(i64::MIN)),
            op: BinaryOperator::Div,
            right: Box::new(lit_int(-1)),
        };
        let result = eval(&expr, &r).unwrap();
        assert!(
            matches!(result, Value::Float(_)),
            "i64::MIN / -1 should be float, got {:?}",
            result
        );
    }

    #[test]
    fn test_mod_i64_min_by_neg1() {
        // i64::MIN % -1 should return 0 (math: -1 divides any integer evenly)
        let r = row(&[]);
        let expr = Expr::FunctionCall {
            name: "mod".to_string(),
            args: vec![lit_int(i64::MIN), lit_int(-1)],
            distinct: false,
        };
        let result = eval(&expr, &r).unwrap();
        assert_eq!(result, Value::Integer(0), "i64::MIN % -1 should be 0");
    }
}
