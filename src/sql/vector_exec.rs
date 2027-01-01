//! 向量化执行内核（VEC）— M1：批扫描 + 批过滤 + 无组批聚合。
//!
//! 绞杀者模式第一接线：`try_vec_no_group_aggregate` 收编
//! `SELECT AGG(...) FROM t [WHERE 简单谓词]`（ColSegmentStore 表，无 GROUP
//! BY）。旧路径保留为回退（返回 `None` 即回退；`MOTE_VEC=off` 全局关闭）。
//!
//! 语义对齐（与 fuzz 校准过的旧路径一致）：
//! - 三值逻辑：NULL 参与比较 → UNKNOWN → 不入选 selection；AND/OR 按
//!   Kleene（FALSE 主导 AND、TRUE 主导 OR），NOT(UNKNOWN)=UNKNOWN。
//! - COUNT(col)/SUM/AVG/MIN/MAX 跳过 NULL；COUNT(*) 计全部选中行。
//! - SUM/AVG 混合 int/float：整数精确累加 + CompSum 浮点（同 AggAccumulator
//!   — 差分校准过 SQLite 的 Neumaier 语义）。

use std::sync::Arc;

use crate::sql::ast::{BinaryOperator, Expr, SelectColumn, SelectStmt};
use crate::storage::col_segment::{ColSegmentStore, Segment};
use crate::storage::colbatch::{ColData, ColumnBatch, ColumnVector, SelectionVec};
use crate::types::{ColumnType, CompSum, TableSchema, Value};
use crate::Result;

/// 🔑 M6 起默认开启 (MOTE_VEC=off 显式关闭回到全旧路径)。M1-M5 期间默认关闭是因为
/// 事务回滚的 undo 重插走双写 (builder SST + 段缓冲), 段与 builder 可能发散 —— 当时的
/// 门是"事务内 decline / 任一段含墓碑 decline / 多段靠表级标记去重"。
/// 🔴 0.18.9: 事务内仍然 decline; 墓碑与跨段版本不再 decline —— 每段的可见行按快照
/// 里的版本算 (`ColSegmentStore::visible_rows_per_segment`), 与逐行路径的
/// `KeyOrderCursor` 是同一个行集: 回滚后重插的行是更新的一个版本, 自然赢。
/// 🔥 灭火开关: MOTE_VEC=off 一键回到全旧路径 (行为与 M5 之前完全一致)。
pub fn vec_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("MOTE_VEC").map_or(true, |v| !(v == "off" || v == "0" || v == "false"))
    })
}

// ───────────────────────── 批谓词 ─────────────────────────

/// 批谓词叶：列位置 + 操作 + 字面量。
#[derive(Debug, Clone)]
enum VecPredLeaf {
    Cmp {
        col: usize,
        op: BinaryOperator,
        lit: Value,
    },
    IsNull {
        col: usize,
        negated: bool,
    },
}

/// 编译后的批谓词树（AND/OR/NOT/叶）。不可编译 → None 回退行式。
#[derive(Debug, Clone)]
enum VecPred {
    Leaf(VecPredLeaf),
    And(Box<VecPred>, Box<VecPred>),
    Or(Box<VecPred>, Box<VecPred>),
    Not(Box<VecPred>),
}

/// 行级三值结果（M2 升级为 validity 位图合成）。
#[derive(Clone, Copy, PartialEq)]
enum TV {
    True,
    False,
    Unknown,
}

use std::cmp::Ordering as Ord2;

#[inline]
fn ord_tv(ord: Ord2, op: &BinaryOperator) -> TV {
    let b = match op {
        BinaryOperator::Eq => ord == Ord2::Equal,
        BinaryOperator::Ne => ord != Ord2::Equal,
        BinaryOperator::Lt => ord == Ord2::Less,
        BinaryOperator::Gt => ord == Ord2::Greater,
        BinaryOperator::Le => ord != Ord2::Greater,
        BinaryOperator::Ge => ord != Ord2::Less,
        _ => return TV::Unknown,
    };
    if b {
        TV::True
    } else {
        TV::False
    }
}

#[inline]
fn leaf_tv_leaf(cols: &[std::sync::Arc<ColumnVector>], l: &VecPredLeaf, i: usize) -> TV {
    match l {
        VecPredLeaf::Cmp { col, op, lit } => leaf_tv(&cols[*col], op, lit, i),
        VecPredLeaf::IsNull { col, negated } => {
            let is_null = cols[*col].valid.is_null(i);
            let b = if *negated { !is_null } else { is_null };
            if b {
                TV::True
            } else {
                TV::False
            }
        }
    }
}

/// 🔀 不可比类型对（Text vs Int 等）的批路径裁决（PR-4，对齐
/// semantics::eval_cmp/解释器/SQLite）: `=` → False、`<>` → True
/// （不可比即"必不相等"）、排序 → Unknown。此前一律 Unknown 使
/// `WHERE text_col <> 3` 批路径 0 命中而解释器路径全命中（差分
/// harness round=33 实证分歧）。
#[inline]
fn incomparable_tv(op: &BinaryOperator) -> TV {
    match op {
        BinaryOperator::Ne => TV::True,
        BinaryOperator::Eq => TV::False,
        _ => TV::Unknown,
    }
}

/// 🔑 类型化叶求值：直接在 ColData 切片上与字面量比较 — 批热循环零
/// `Value` 构造（行级 Value 版本每行一次分配，Text 还 clone Arc，
/// 首版实测比旧融合路径慢 10×，差分形状对但性能不达标的教训）。
#[inline]
fn leaf_tv(cv: &ColumnVector, op: &BinaryOperator, lit: &Value, i: usize) -> TV {
    // 🔑 NULL 字面量（任一算子）→ 恒 Unknown——与"类型不可比对"（Eq False/
    // Ne True，见 incomparable_tv）不同，NULL 走三值逻辑，不能被 NOT 翻转
    //（PR-4 差分 harness round=19: NOT (a = NULL) 曾被 incomparable 的
    // Eq→False 翻成 True 而全行放行）。
    if matches!(lit, Value::Null) {
        return TV::Unknown;
    }
    if cv.valid.is_null(i) {
        return TV::Unknown;
    }
    match &cv.data {
        ColData::I64(v) => {
            let x = v[i];
            match lit {
                Value::Integer(l) => ord_tv(x.cmp(l), op),
                // 🔀 L1 int_float_cmp 对齐（PR-4）: 浮点字面量恰为整数且
                // 在 i64 范围 → 精确 i64 比较，否则 f64。
                Value::Float(l) => {
                    let t = l.trunc();
                    if *l != t {
                        f64_tv(x as f64, *l, op)
                    } else if t >= i64::MIN as f64 && t <= i64::MAX as f64 {
                        ord_tv(x.cmp(&(t as i64)), op)
                    } else {
                        f64_tv(x as f64, *l, op)
                    }
                }
                Value::Timestamp(t) => ord_tv(x.cmp(&t.as_micros()), op),
                Value::Bool(b) => ord_tv(x.cmp(&(*b as i64)), op),
                _ => incomparable_tv(op),
            }
        }
        ColData::F64(v) => {
            let x = v[i];
            match lit {
                // 🔀 L1 int_float_cmp 对齐（PR-4）: 列值恰为整数时走精确
                // i64 比较（f64 路线在 |l|>2^53 会舍入），否则 f64。
                Value::Integer(l) => {
                    let t = x.trunc();
                    if x != t {
                        f64_tv(x, *l as f64, op)
                    } else if t >= i64::MIN as f64 && t <= i64::MAX as f64 {
                        ord_tv((t as i64).cmp(l), op)
                    } else {
                        f64_tv(x, *l as f64, op)
                    }
                }
                Value::Float(l) => f64_tv(x, *l, op),
                // 🔀 L2 对齐（PR-4）: Bool 字面量按 TRUE=1/FALSE=0 数值化
                //（semantics::coerce_pair 同臂）。
                Value::Bool(b) => f64_tv(x, *b as i64 as f64, op),
                // 🔀 L1 对齐: Timestamp 按 micros（实用范围 < 2^53 精确）。
                Value::Timestamp(t) => f64_tv(x, t.as_micros() as f64, op),
                _ => incomparable_tv(op),
            }
        }
        ColData::Bool(bits) => {
            let x = (bits[i / 64] >> (i % 64)) & 1 != 0;
            match lit {
                Value::Bool(b) => ord_tv(x.cmp(b), op),
                Value::Integer(n) => ord_tv((x as i64).cmp(n), op),
                // 🔀 L2 对齐（PR-4）: Bool↔Float 也按 TRUE=1/FALSE=0 数值化。
                // 此前 `_ → Unknown` 使 `flag <> 1.0` 在批路径 0 命中而
                // GROUP BY/解释器路径命中全部 FALSE 行（差分 harness
                // round=2 实证的 0.17 老分歧）。
                Value::Float(f) => f64_tv(x as i64 as f64, *f, op),
                _ => incomparable_tv(op),
            }
        }
        ColData::Utf8(v) => match lit {
            Value::Text(l) => {
                let a: &str = &v[i];
                let b: &str = l.0.as_ref();
                ord_tv(a.cmp(b), op)
            }
            _ => incomparable_tv(op),
        },
        ColData::Values(v) => lit_cmp(&v[i], op, lit),
    }
}

#[inline]
fn f64_tv(x: f64, l: f64, op: &BinaryOperator) -> TV {
    match x.partial_cmp(&l) {
        Some(ord) => ord_tv(ord, op),
        // NaN 与任何值比较 → UNKNOWN（与 eval_expr_on_row 的 partial_cmp
        // None → 不匹配一致）
        None => TV::Unknown,
    }
}

fn lit_cmp(v: &Value, op: &BinaryOperator, lit: &Value) -> TV {
    use std::cmp::Ordering;
    if matches!(v, Value::Null) || matches!(lit, Value::Null) {
        return TV::Unknown;
    }
    // 🔀 L2 委托（PR-4）: 操作数归一唯一定义在 semantics::coerce_pair
    // （Cow——归一未命中零 clone，优于本地版的双 clone）。原本地的
    // Timestamp↔Int / Int↔Float 臂由 L1 partial_cmp 原生覆盖（批 typed
    // leaf 已对齐 int_float_cmp 精度）; Bool↔Float / Bool↔Bool /
    // 方括号向量为新增对齐。
    let (v, lit) = crate::sql::semantics::coerce_pair(v, lit);
    let Some(ord) = v.partial_cmp(&lit) else {
        // 🔀 不可比类型（Text vs Int 等）: 对齐 eval_cmp——Ne → True、
        // Eq → False、排序 → Unknown（此前一律 Unknown，见 incomparable_tv）。
        return incomparable_tv(op);
    };
    let b = match op {
        BinaryOperator::Eq => ord == Ordering::Equal,
        BinaryOperator::Ne => ord != Ordering::Equal,
        BinaryOperator::Lt => ord == Ordering::Less,
        BinaryOperator::Gt => ord == Ordering::Greater,
        BinaryOperator::Le => ord != Ordering::Greater,
        BinaryOperator::Ge => ord != Ordering::Less,
        _ => return TV::Unknown,
    };
    if b {
        TV::True
    } else {
        TV::False
    }
}

impl VecPred {
    /// Expr → 批谓词。仅收列-op-字面量 / IS [NOT] NULL / AND/OR/NOT /
    /// BETWEEN（折叠为两个闭区间比较；NOT BETWEEN 是 OR 语义 → 拒收）。
    fn compile(e: &Expr, schema: &TableSchema) -> Option<VecPred> {
        Self::compile_with_alias(e, schema, None)
    }

    /// alias 感知编译: 限定名 `<alias>.<col>` 仅在 alias 匹配时剥前缀解析
    /// (join 的 WHERE 按表侧拆分用)。
    fn compile_with_alias(e: &Expr, schema: &TableSchema, alias: Option<&str>) -> Option<VecPred> {
        match e {
            Expr::BinaryOp { left, op, right } => match op {
                BinaryOperator::And => Some(VecPred::And(
                    Box::new(Self::compile_with_alias(left, schema, alias)?),
                    Box::new(Self::compile_with_alias(right, schema, alias)?),
                )),
                BinaryOperator::Or => Some(VecPred::Or(
                    Box::new(Self::compile_with_alias(left, schema, alias)?),
                    Box::new(Self::compile_with_alias(right, schema, alias)?),
                )),
                _ => {
                    if !matches!(
                        op,
                        BinaryOperator::Eq
                            | BinaryOperator::Ne
                            | BinaryOperator::Lt
                            | BinaryOperator::Gt
                            | BinaryOperator::Le
                            | BinaryOperator::Ge
                    ) {
                        return None;
                    }
                    // 列 op 字面量（含负数字面量 UnaryOp(Minus, Literal)）
                    let (col, lit) = Self::col_lit(left, right, schema, alias)?;
                    Some(VecPred::Leaf(VecPredLeaf::Cmp {
                        col,
                        op: op.clone(),
                        lit,
                    }))
                }
            },
            Expr::UnaryOp {
                op: crate::sql::ast::UnaryOperator::Not,
                expr,
            } => Self::compile_with_alias(expr, schema, alias).map(|p| VecPred::Not(Box::new(p))),
            Expr::IsNull { expr, negated } => {
                let Expr::Column(c) = expr.as_ref() else {
                    return None;
                };
                let pos = resolve_col_alias(c, schema, alias)?;
                Some(VecPred::Leaf(VecPredLeaf::IsNull {
                    col: pos,
                    negated: *negated,
                }))
            }
            Expr::Between {
                expr,
                negated: false,
                low,
                high,
            } => {
                let Expr::Column(c) = expr.as_ref() else {
                    return None;
                };
                // 🔴 round-22: bounds must go through col_lit's type-aware
                // pre-parse. A TIMESTAMP column with TEXT bounds
                // (`at BETWEEN '…' AND '…'`) compared I64-vs-Text and never
                // matched — a silent empty result while the equivalent
                // `>= AND <=` form worked (it pre-parsed via col_lit).
                let (pos, lv) = Self::col_lit(expr, low, schema, alias)?;
                let (_, hv) = Self::col_lit(expr, high, schema, alias)?;
                let _ = c;
                Some(VecPred::And(
                    Box::new(VecPred::Leaf(VecPredLeaf::Cmp {
                        col: pos,
                        op: BinaryOperator::Ge,
                        lit: lv,
                    })),
                    Box::new(VecPred::Leaf(VecPredLeaf::Cmp {
                        col: pos,
                        op: BinaryOperator::Le,
                        lit: hv,
                    })),
                ))
            }
            _ => None,
        }
    }

    fn col_lit(
        left: &Expr,
        right: &Expr,
        schema: &TableSchema,
        alias: Option<&str>,
    ) -> Option<(usize, Value)> {
        if let (Expr::Column(c), r) = (left, right) {
            let lit = literal_of(r)?;
            let pos = resolve_col_alias(c, schema, alias)?;
            // 🔑 Timestamp 列 vs 文本字面量 (`ts = '2024-01-15T10:30:00'`):
            // 旧路径求值时把字符串解析为时间戳比较; vec 叶是 I64 vs Text
            // 类型化比较 → 恒 false (test_timestamp_eq_string 抓出)。
            // 编译期一次性预解析为 micros 整数; 解析失败保留原字面量
            // (数值比较恒 false — 与旧路径未解析字符串不匹配的行为一致)。
            let lit = match (&lit, schema.col_types().get(pos)) {
                (Value::Text(s), Some(ColumnType::Timestamp)) => {
                    match crate::types::Timestamp::parse_iso(s.as_str()) {
                        Some(ts) => Value::Integer(ts.as_micros()),
                        None => lit,
                    }
                }
                // 🔴 Bracketed-vector spelling against a VECTOR column
                // (`WHERE emb = '[1,2]'` / IN): the lexer yields TEXT; every
                // other vector context parses it. Without this the batch
                // leaf compares Vector vs Text → UNKNOWN → row filtered out.
                (Value::Text(s), Some(ColumnType::Tensor(_))) => {
                    Value::parse_bracketed_vector(s.as_str()).unwrap_or(lit)
                }
                // 🔖 DATE 同理: 'YYYY-MM-DD' 预解析为天数 i64, I64 批比较才通
                (Value::Text(s), Some(ColumnType::Date)) => {
                    match crate::types::Date::parse(s.as_str()) {
                        Some(d) => Value::Integer(d.days() as i64),
                        None => lit,
                    }
                }
                _ => lit,
            };
            return Some((pos, lit));
        }
        None
    }

    /// 纯 AND 链 → 扁平叶列表（None = 含 OR/NOT 的混合形状）。
    fn as_and_chain<'a>(&'a self, out: &mut Vec<&'a VecPredLeaf>) -> bool {
        match self {
            VecPred::Leaf(l) => {
                out.push(l);
                true
            }
            VecPred::And(l, r) => l.as_and_chain(out) && r.as_and_chain(out),
            _ => false,
        }
    }

    /// 批上求值 → selection（三值：仅 True 入选）。
    /// 🔑 纯 AND 链走扁平单循环 + 行级短路 — 消掉逐行递归枚举匹配
    /// （递归版比旧融合路径慢 2×, AND 链是最常见的谓词形状）。
    fn eval_sel(&self, batch: &ColumnBatch) -> SelectionVec {
        let n = batch.cols.first().map_or(0, |c| c.len());
        let mut chain: Vec<&VecPredLeaf> = Vec::new();
        if self.as_and_chain(&mut chain) {
            let mut sel = SelectionVec::with_capacity(n);
            'rows: for i in 0..n {
                for l in &chain {
                    if leaf_tv_leaf(&batch.cols, l, i) != TV::True {
                        continue 'rows;
                    }
                }
                sel.push(i as u32);
            }
            return sel;
        }
        let mut sel = SelectionVec::with_capacity(n);
        for i in 0..n {
            if self.eval_row(batch, i) == TV::True {
                sel.push(i as u32);
            }
        }
        sel
    }

    fn eval_row(&self, batch: &ColumnBatch, i: usize) -> TV {
        match self {
            VecPred::Leaf(VecPredLeaf::Cmp { col, op, lit }) => {
                leaf_tv(&batch.cols[*col], op, lit, i)
            }
            VecPred::Leaf(VecPredLeaf::IsNull { col, negated }) => {
                let is_null = batch.cols[*col].valid.is_null(i);
                let b = if *negated { !is_null } else { is_null };
                if b {
                    TV::True
                } else {
                    TV::False
                }
            }
            VecPred::And(l, r) => match (l.eval_row(batch, i), r.eval_row(batch, i)) {
                (TV::False, _) | (_, TV::False) => TV::False,
                (TV::True, TV::True) => TV::True,
                _ => TV::Unknown,
            },
            VecPred::Or(l, r) => match (l.eval_row(batch, i), r.eval_row(batch, i)) {
                (TV::True, _) | (_, TV::True) => TV::True,
                (TV::False, TV::False) => TV::False,
                _ => TV::Unknown,
            },
            VecPred::Not(p) => match p.eval_row(batch, i) {
                TV::True => TV::False,
                TV::False => TV::True,
                TV::Unknown => TV::Unknown,
            },
        }
    }
}

/// alias 感知列解析: 裸名直接查; 限定名 `alias.col` 在 alias 匹配时剥前缀,
/// alias 不匹配 → None (该谓词不属于这个表)。
fn resolve_col_alias(c: &str, schema: &TableSchema, alias: Option<&str>) -> Option<usize> {
    if let Some((p, bare)) = c.split_once('.') {
        match alias {
            Some(a) if a == p => schema.get_column_position(bare),
            _ => None,
        }
    } else {
        schema.get_column_position(c)
    }
}

fn literal_of(e: &Expr) -> Option<Value> {
    match e {
        Expr::Literal(v) => Some(v.clone()),
        Expr::UnaryOp {
            op: crate::sql::ast::UnaryOperator::Minus,
            expr,
        } => match literal_of(expr)? {
            Value::Integer(i) => i.checked_neg().map(Value::Integer),
            Value::Float(f) => Some(Value::Float(-f)),
            _ => None,
        },
        _ => None,
    }
}

/// 把谓词叶的 schema 列位改写为批内相对位（批只装载 needed 列）。
fn remap_pred(p: &mut VecPred, needed: &[usize]) {
    let map = |col: &mut usize| {
        if let Some(i) = needed.iter().position(|&x| x == *col) {
            *col = i;
        }
    };
    match p {
        VecPred::Leaf(VecPredLeaf::Cmp { col, .. })
        | VecPred::Leaf(VecPredLeaf::IsNull { col, .. }) => map(col),
        VecPred::And(l, r) | VecPred::Or(l, r) => {
            remap_pred(l, needed);
            remap_pred(r, needed);
        }
        VecPred::Not(x) => remap_pred(x, needed),
    }
}

fn collect_pred_cols(p: &VecPred, out: &mut Vec<usize>) {
    match p {
        VecPred::Leaf(VecPredLeaf::Cmp { col, .. })
        | VecPred::Leaf(VecPredLeaf::IsNull { col, .. }) => out.push(*col),
        VecPred::And(l, r) | VecPred::Or(l, r) => {
            collect_pred_cols(l, out);
            collect_pred_cols(r, out);
        }
        VecPred::Not(x) => collect_pred_cols(x, out),
    }
}

// ───────────────────────── 批聚合 ─────────────────────────

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum VecAggFunc {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
    /// 🔴 0.18.9: `COUNT(DISTINCT col)` — the number of distinct non-NULL
    /// values (`VecAcc::distinct`). SUM / AVG DISTINCT stay on the row path.
    CountDistinct,
}

/// 🔴 0.18.9: the values `COUNT(DISTINCT col)` has seen. Whole-number column
/// layouts (i64 micros / days / integers) by the number; every other layout
/// by `Value`, as the row path's set does — same equality (Integer 1 and
/// Float 1.0 are one value), so both paths count the same.
#[derive(Clone, Default)]
enum DistinctSet {
    #[default]
    Empty,
    I64(
        std::collections::HashSet<
            i64,
            std::hash::BuildHasherDefault<crate::storage::lsm::columnar::FxHasher>,
        >,
    ),
    Val(
        std::collections::HashSet<
            Value,
            std::hash::BuildHasherDefault<crate::storage::lsm::columnar::FxHasher>,
        >,
    ),
}

impl DistinctSet {
    fn insert_i64(&mut self, x: i64) {
        match self {
            DistinctSet::Empty => {
                let mut set = std::collections::HashSet::default();
                set.insert(x);
                *self = DistinctSet::I64(set);
            }
            DistinctSet::I64(set) => {
                set.insert(x);
            }
            DistinctSet::Val(set) => {
                set.insert(Value::Integer(x));
            }
        }
    }

    fn insert_val(&mut self, v: Value) {
        match self {
            DistinctSet::Empty => {
                let mut set = std::collections::HashSet::default();
                set.insert(v);
                *self = DistinctSet::Val(set);
            }
            // a column laid out as numbers in one segment and as values in
            // another: the set becomes value-keyed
            DistinctSet::I64(set) => {
                let mut vals: std::collections::HashSet<Value, _> =
                    std::collections::HashSet::with_capacity_and_hasher(
                        set.len() + 1,
                        std::hash::BuildHasherDefault::default(),
                    );
                vals.extend(set.iter().map(|i| Value::Integer(*i)));
                vals.insert(v);
                *self = DistinctSet::Val(vals);
            }
            DistinctSet::Val(set) => {
                set.insert(v);
            }
        }
    }

    #[cfg(feature = "rayon")]
    fn union(&mut self, o: DistinctSet) {
        match (std::mem::take(self), o) {
            (DistinctSet::Empty, o) => *self = o,
            (s, DistinctSet::Empty) => *self = s,
            (DistinctSet::I64(mut a), DistinctSet::I64(b)) => {
                a.extend(b);
                *self = DistinctSet::I64(a);
            }
            (DistinctSet::Val(mut a), DistinctSet::Val(b)) => {
                a.extend(b);
                *self = DistinctSet::Val(a);
            }
            (DistinctSet::I64(a), DistinctSet::Val(b))
            | (DistinctSet::Val(b), DistinctSet::I64(a)) => {
                let mut vals = b;
                vals.extend(a.into_iter().map(Value::Integer));
                *self = DistinctSet::Val(vals);
            }
        }
    }

    fn len(&self) -> usize {
        match self {
            DistinctSet::Empty => 0,
            DistinctSet::I64(set) => set.len(),
            DistinctSet::Val(set) => set.len(),
        }
    }
}

#[derive(Clone)]
pub struct VecAggSpec {
    pub func: VecAggFunc,
    pub col: Option<usize>, // None = COUNT(*)
    /// 聚合列是 TIMESTAMP（i64 micros 存储）— MIN/MAX 需还原
    /// Value::Timestamp 而非 Integer（test_timestamp_min_max）。
    pub ts: bool,
    /// 🔴 同上，DATE（i64 days 存储）— MIN/MAX 必须还原 Value::Date，
    /// 否则向量化路径把日期折成 Integer(days)（#18 变体一致性家族）。
    pub date: bool,
}

#[derive(Default, Clone)]
struct VecAcc {
    count: u64, // 选中行数（COUNT(*)）
    nn: u64,    // 非 NULL 计数（COUNT(col)/SUM/AVG 分母）
    int_sum: i64,
    fsum: CompSum,
    has_f: bool,
    min: Option<Value>,
    max: Option<Value>,
    /// COUNT(DISTINCT col): allocated on the first non-NULL value.
    distinct: Option<Box<DistinctSet>>,
}

impl VecAcc {
    /// 整数累加 — 溢出提升 Float（与旧路径 AggAccumulator 同语义:
    /// int_sum 灌入 fsum 后清零继续; wrapping_add 静默回绕是 v27 修过的
    /// bug, 默认开后差分测试 test_bug_hunt_v27::sum_near_i64_max 抓出）。
    #[inline]
    fn add_int(&mut self, x: i64) {
        if let Some(s) = self.int_sum.checked_add(x) {
            self.int_sum = s;
        } else {
            self.has_f = true;
            self.fsum.add(self.int_sum as f64);
            self.fsum.add(x as f64);
            self.int_sum = 0;
        }
    }

    /// 合并另一个累加器（M5 并行 morsel 的 partial→merge）。
    /// min/max 用引擎级全序 (colbatch_order_cmp) 合并 — 与 fold 的类型化
    /// 比较在数值列上等价。
    #[cfg(feature = "rayon")]
    fn merge(&mut self, o: &VecAcc) {
        use crate::storage::colbatch::colbatch_order_cmp;
        self.count += o.count;
        self.nn += o.nn;
        self.add_int(o.int_sum);
        self.fsum.merge(&o.fsum);
        self.has_f |= o.has_f;
        if o.min.is_some() {
            let take = self.min.as_ref().is_none_or(|m| {
                colbatch_order_cmp(o.min.as_ref().unwrap(), m) == std::cmp::Ordering::Less
            });
            if take {
                self.min = o.min.clone();
            }
        }
        if o.max.is_some() {
            let take = self.max.as_ref().is_none_or(|m| {
                colbatch_order_cmp(o.max.as_ref().unwrap(), m) == std::cmp::Ordering::Greater
            });
            if take {
                self.max = o.max.clone();
            }
        }
        match (self.distinct.as_mut(), o.distinct.as_ref()) {
            (Some(d), Some(od)) => d.union((**od).clone()),
            (None, Some(od)) => self.distinct = Some(od.clone()),
            _ => {}
        }
    }

    #[inline]
    fn add_distinct_i64(&mut self, x: i64) {
        self.distinct
            .get_or_insert_with(|| Box::new(DistinctSet::default()))
            .insert_i64(x);
    }

    #[inline]
    fn add_distinct_val(&mut self, v: Value) {
        self.distinct
            .get_or_insert_with(|| Box::new(DistinctSet::default()))
            .insert_val(v);
    }

    /// 批内折叠：定长列直接在类型化切片上按 selection 走（无 Value 物化），
    /// Bool/Utf8/Values 走批边界 get。
    fn fold_batch(&mut self, cv: &ColumnVector, sel: &SelectionVec, func: VecAggFunc) {
        self.fold_rows(cv, sel.as_slice(), func)
    }

    /// 同 fold_batch，但直接吃原始行号切片 — M1 并行时 rayon par_chunks 的
    /// chunk 就是 &[u32]，免建 SelectionVec。
    fn fold_rows(&mut self, cv: &ColumnVector, rows: &[u32], func: VecAggFunc) {
        match &cv.data {
            ColData::I64(v) => {
                for s in rows.iter().copied() {
                    let s = s as usize;
                    if cv.valid.is_null(s) {
                        continue;
                    }
                    self.nn += 1;
                    let x = v[s];
                    match func {
                        VecAggFunc::Count | VecAggFunc::CountStar => {}
                        VecAggFunc::CountDistinct => self.add_distinct_i64(x),
                        VecAggFunc::Sum | VecAggFunc::Avg => self.add_int(x),
                        VecAggFunc::Min => {
                            if self.min.as_ref().is_none_or(|m| match m {
                                Value::Integer(mi) => x < *mi,
                                _ => true,
                            }) {
                                self.min = Some(Value::Integer(x));
                            }
                        }
                        VecAggFunc::Max => {
                            if self.max.as_ref().is_none_or(|m| match m {
                                Value::Integer(mi) => x > *mi,
                                _ => true,
                            }) {
                                self.max = Some(Value::Integer(x));
                            }
                        }
                    }
                }
            }
            ColData::F64(v) => {
                for s in rows.iter().copied() {
                    let s = s as usize;
                    if cv.valid.is_null(s) {
                        continue;
                    }
                    self.nn += 1;
                    let x = v[s];
                    match func {
                        VecAggFunc::Count | VecAggFunc::CountStar => {}
                        VecAggFunc::CountDistinct => self.add_distinct_val(Value::Float(x)),
                        VecAggFunc::Sum | VecAggFunc::Avg => {
                            self.fsum.add(x);
                            self.has_f = true;
                        }
                        VecAggFunc::Min => {
                            if self.min.as_ref().is_none_or(|m| match m {
                                Value::Float(mf) => x < *mf,
                                Value::Integer(mi) => x < *mi as f64,
                                _ => true,
                            }) {
                                self.min = Some(Value::Float(x));
                            }
                        }
                        VecAggFunc::Max => {
                            if self.max.as_ref().is_none_or(|m| match m {
                                Value::Float(mf) => x > *mf,
                                Value::Integer(mi) => x > *mi as f64,
                                _ => true,
                            }) {
                                self.max = Some(Value::Float(x));
                            }
                        }
                    }
                }
            }
            _ => {
                // Bool 位图 / Utf8 / Values：批边界 get（含 Timestamp 列在
                // I64 之外不会到这；Text MIN/MAX 走 Value 比较）
                for s in rows.iter().copied() {
                    let s = s as usize;
                    let val = cv.get(s);
                    if matches!(val, Value::Null) {
                        continue;
                    }
                    self.nn += 1;
                    match func {
                        VecAggFunc::Count | VecAggFunc::CountStar => {}
                        VecAggFunc::CountDistinct => self.add_distinct_val(val.clone()),
                        VecAggFunc::Sum | VecAggFunc::Avg => match val {
                            Value::Integer(i) => self.add_int(i),
                            Value::Float(f) => {
                                self.fsum.add(f);
                                self.has_f = true;
                            }
                            // 🔑 SUM(BOOLEAN): true→1/false→0（旧路径数值强转）。
                            Value::Bool(b) => self.add_int(b as i64),
                            _ => {}
                        },
                        VecAggFunc::Min => {
                            if self.min.as_ref().is_none_or(|m| {
                                val.partial_cmp(m) == Some(std::cmp::Ordering::Less)
                            }) {
                                self.min = Some(val);
                            }
                        }
                        VecAggFunc::Max => {
                            if self.max.as_ref().is_none_or(|m| {
                                val.partial_cmp(m) == Some(std::cmp::Ordering::Greater)
                            }) {
                                self.max = Some(val);
                            }
                        }
                    }
                }
            }
        }
    }

    /// 单行内联折叠（融合过滤+聚合的单遍路径）。
    #[inline]
    fn fold_one(&mut self, cv: &ColumnVector, i: usize, func: VecAggFunc) {
        if cv.valid.is_null(i) {
            return;
        }
        self.nn += 1;
        match &cv.data {
            ColData::I64(v) => {
                let x = v[i];
                match func {
                    VecAggFunc::CountDistinct => self.add_distinct_i64(x),
                    VecAggFunc::Sum | VecAggFunc::Avg => self.add_int(x),
                    VecAggFunc::Min => {
                        if self.min.as_ref().is_none_or(|m| match m {
                            Value::Integer(mi) => x < *mi,
                            _ => true,
                        }) {
                            self.min = Some(Value::Integer(x));
                        }
                    }
                    VecAggFunc::Max => {
                        if self.max.as_ref().is_none_or(|m| match m {
                            Value::Integer(mi) => x > *mi,
                            _ => true,
                        }) {
                            self.max = Some(Value::Integer(x));
                        }
                    }
                    _ => {}
                }
            }
            ColData::F64(v) => {
                let x = v[i];
                match func {
                    VecAggFunc::CountDistinct => self.add_distinct_val(Value::Float(x)),
                    VecAggFunc::Sum | VecAggFunc::Avg => {
                        self.fsum.add(x);
                        self.has_f = true;
                    }
                    VecAggFunc::Min => {
                        if self.min.as_ref().is_none_or(|m| match m {
                            Value::Float(mf) => x < *mf,
                            _ => true,
                        }) {
                            self.min = Some(Value::Float(x));
                        }
                    }
                    VecAggFunc::Max => {
                        if self.max.as_ref().is_none_or(|m| match m {
                            Value::Float(mf) => x > *mf,
                            _ => true,
                        }) {
                            self.max = Some(Value::Float(x));
                        }
                    }
                    _ => {}
                }
            }
            _ => {
                let val = cv.get(i);
                match func {
                    VecAggFunc::CountDistinct => self.add_distinct_val(val.clone()),
                    VecAggFunc::Sum | VecAggFunc::Avg => match val {
                        Value::Integer(x) => self.add_int(x),
                        Value::Float(x) => {
                            self.fsum.add(x);
                            self.has_f = true;
                        }
                        // 🔑 SUM(BOOLEAN): true→1 / false→0 (与旧路径数值
                        // 强转一致; test_sum_boolean 断言 2)。
                        Value::Bool(b) => self.add_int(b as i64),
                        _ => {}
                    },
                    VecAggFunc::Min => {
                        if self
                            .min
                            .as_ref()
                            .is_none_or(|m| val.partial_cmp(m) == Some(std::cmp::Ordering::Less))
                        {
                            self.min = Some(val);
                        }
                    }
                    VecAggFunc::Max => {
                        if self
                            .max
                            .as_ref()
                            .is_none_or(|m| val.partial_cmp(m) == Some(std::cmp::Ordering::Greater))
                        {
                            self.max = Some(val);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    fn finalize(&self, func: VecAggFunc, ts: bool, date: bool) -> Value {
        match func {
            VecAggFunc::CountStar => Value::Integer(self.count as i64),
            VecAggFunc::Count => Value::Integer(self.nn as i64),
            VecAggFunc::CountDistinct => {
                Value::Integer(self.distinct.as_ref().map_or(0, |d| d.len()) as i64)
            }
            VecAggFunc::Sum | VecAggFunc::Avg => {
                if self.nn == 0 {
                    return Value::Null;
                }
                if self.has_f {
                    let total = self.fsum.total() + self.int_sum as f64;
                    if func == VecAggFunc::Sum {
                        Value::Float(total)
                    } else {
                        Value::Float(total / self.nn as f64)
                    }
                } else if func == VecAggFunc::Sum {
                    Value::Integer(self.int_sum)
                } else {
                    Value::Float(self.int_sum as f64 / self.nn as f64)
                }
            }
            VecAggFunc::Min => match self.min.clone().unwrap_or(Value::Null) {
                Value::Integer(m) if ts => {
                    Value::Timestamp(crate::types::Timestamp::from_micros(m))
                }
                Value::Integer(m) if date => Value::Date(crate::types::Date::from_days(m as i32)),
                v => v,
            },
            VecAggFunc::Max => match self.max.clone().unwrap_or(Value::Null) {
                Value::Integer(m) if ts => {
                    Value::Timestamp(crate::types::Timestamp::from_micros(m))
                }
                Value::Integer(m) if date => Value::Date(crate::types::Date::from_days(m as i32)),
                v => v,
            },
        }
    }
}

// ───────────────────────── 事务叠加 ─────────────────────────

/// 🔴 0.18.9: what a transaction has changed of one table's stored rows, for
/// the batch kernels inside the transaction. The kernels fold the stored
/// rows — the newest version of every key — and the transaction's own
/// writes go on top of that: the stored rows it deleted, and the stored
/// version of every row it updated, are cut out of the segments before the
/// fold (`excluded`: their keys, as the segments hold them), and the rows it
/// inserted, with the new version of every row it updated, are folded in
/// afterwards (`added`). Nothing is taken back out of an accumulator, so
/// every aggregate is exact — a floating-point sum, MIN / MAX, `COUNT
/// (DISTINCT …)`.
///
/// Until now every aggregate inside a transaction materialized the whole
/// table (1M rows: `SELECT COUNT(*)` 85 ms against 6 µs, `SUM(v)` 89 ms
/// against 0.3, `GROUP BY` 1000 ms against 7.5) — the batch paths declined
/// and `txn_aggregate_overlaid` scanned every row to apply a handful of
/// writes.
#[derive(Default)]
pub struct VecTxnOverlay {
    /// keys of the stored rows the transaction deleted, and of the stored
    /// version of every row it updated
    pub excluded: Vec<u64>,
    /// the rows the transaction inserted, and the new version of every row
    /// it updated
    pub added: Vec<crate::types::Row>,
    /// `added`'s row ids, in the same order
    pub added_rids: Vec<u64>,
}

/// `0..n` without `gone` (ascending).
fn rows_without(n: usize, gone: &[usize]) -> Vec<u32> {
    let mut rows: Vec<u32> = Vec::with_capacity(n.saturating_sub(gone.len()));
    let mut write = 0usize;
    for &g in gone {
        rows.extend((write..g).map(|i| i as u32));
        write = g + 1;
    }
    rows.extend((write..n).map(|i| i as u32));
    rows
}

/// `rows` without `gone`, both ascending.
fn cut_sorted(rows: &mut Vec<u32>, gone: &[usize]) {
    let mut write = 0usize;
    let mut gi = 0usize;
    for read in 0..rows.len() {
        let r = rows[read] as usize;
        while gi < gone.len() && gone[gi] < r {
            gi += 1;
        }
        if gi < gone.len() && gone[gi] == r {
            continue;
        }
        rows[write] = r as u32;
        write += 1;
    }
    rows.truncate(write);
}

/// Cuts the overlay's excluded keys out of the visible rows of each segment
/// (`visible_rows_per_segment`'s answer): each key is located with the
/// segments' point lookup, O(log n) per key per segment.
fn exclude_rows(segments: &[Arc<Segment>], live: &mut [Option<Vec<u32>>], excluded: &[u64]) {
    if excluded.is_empty() {
        return;
    }
    for (idx, seg) in segments.iter().enumerate() {
        let n = seg.row_count;
        if n == 0 {
            continue;
        }
        let mut gone: Vec<usize> = excluded
            .iter()
            .filter_map(|k| seg.sst.find_row_by_key(*k))
            .collect();
        if gone.is_empty() {
            continue;
        }
        gone.sort_unstable();
        gone.dedup();
        match &mut live[idx] {
            // every row was visible: all but the excluded ones are now
            None => live[idx] = Some(rows_without(n, &gone)),
            // both ascending: one merge, no per-row set lookup (1M rows:
            // 5 ms against 0.5)
            Some(rows) => cut_sorted(rows, &gone),
        }
    }
}

/// A column of the overlay batch built row by row — the same layout the
/// segment batches use for the column's type (`ColumnVector`), so the
/// kernels read an overlay row exactly as a stored one. `push` is `None` for
/// a value of another type than the column's (the caller declines).
enum OverlayCol {
    I64(Vec<i64>, crate::storage::colbatch::ValidityBitmap),
    F64(Vec<f64>, crate::storage::colbatch::ValidityBitmap),
    Bool(Vec<u64>, crate::storage::colbatch::ValidityBitmap),
    Utf8(
        Vec<std::sync::Arc<str>>,
        crate::storage::colbatch::ValidityBitmap,
    ),
    Values(Vec<Value>, crate::storage::colbatch::ValidityBitmap),
}

impl OverlayCol {
    fn new(ct: &ColumnType, n: usize) -> Self {
        use crate::storage::colbatch::ValidityBitmap;
        match ct {
            ColumnType::Integer | ColumnType::Timestamp | ColumnType::Date => {
                OverlayCol::I64(Vec::with_capacity(n), ValidityBitmap::with_capacity(n))
            }
            ColumnType::Float => {
                OverlayCol::F64(Vec::with_capacity(n), ValidityBitmap::with_capacity(n))
            }
            ColumnType::Boolean => {
                OverlayCol::Bool(vec![0u64; n.div_ceil(64)], ValidityBitmap::with_capacity(n))
            }
            ColumnType::Text => {
                OverlayCol::Utf8(Vec::with_capacity(n), ValidityBitmap::with_capacity(n))
            }
            _ => OverlayCol::Values(Vec::with_capacity(n), ValidityBitmap::with_capacity(n)),
        }
    }

    fn push(&mut self, v: &Value) -> Option<()> {
        let i = match self {
            OverlayCol::I64(v, _) => v.len(),
            OverlayCol::F64(v, _) => v.len(),
            OverlayCol::Bool(_, valid) => valid.len(),
            OverlayCol::Utf8(v, _) => v.len(),
            OverlayCol::Values(v, _) => v.len(),
        };
        match self {
            OverlayCol::I64(vals, valid) => {
                let x = match v {
                    Value::Integer(x) => *x,
                    Value::Timestamp(t) => t.as_micros(),
                    Value::Date(d) => d.days() as i64,
                    Value::Null => {
                        vals.push(0);
                        valid.push(false);
                        return Some(());
                    }
                    _ => return None,
                };
                vals.push(x);
                valid.push(true);
            }
            OverlayCol::F64(vals, valid) => {
                let x = match v {
                    Value::Float(x) => *x,
                    Value::Integer(x) => *x as f64,
                    Value::Null => {
                        vals.push(0.0);
                        valid.push(false);
                        return Some(());
                    }
                    _ => return None,
                };
                vals.push(x);
                valid.push(true);
            }
            OverlayCol::Bool(bits, valid) => match v {
                Value::Bool(b) => {
                    if *b {
                        bits[i / 64] |= 1u64 << (i % 64);
                    }
                    valid.push(true);
                }
                Value::Null => valid.push(false),
                _ => return None,
            },
            OverlayCol::Utf8(vals, valid) => match v {
                Value::Text(t) => {
                    vals.push(std::sync::Arc::clone(&t.0));
                    valid.push(true);
                }
                Value::Null => {
                    vals.push(std::sync::Arc::from(""));
                    valid.push(false);
                }
                _ => return None,
            },
            OverlayCol::Values(vals, valid) => {
                vals.push(v.clone());
                valid.push(!matches!(v, Value::Null));
            }
        }
        Some(())
    }

    fn finish(self) -> std::sync::Arc<ColumnVector> {
        use crate::storage::colbatch::{ColData, ColumnVector};
        let (data, valid) = match self {
            OverlayCol::I64(v, valid) => (ColData::I64(v), valid),
            OverlayCol::F64(v, valid) => (ColData::F64(v), valid),
            OverlayCol::Bool(v, valid) => (ColData::Bool(v), valid),
            OverlayCol::Utf8(v, valid) => (ColData::Utf8(v), valid),
            OverlayCol::Values(v, valid) => (ColData::Values(v), valid),
        };
        std::sync::Arc::new(ColumnVector { data, valid })
    }
}

/// The overlay's added rows as a column batch over the `needed` schema
/// columns, in their order (the kernels' column positions are remapped to
/// it).
fn overlay_batch(
    overlay: &VecTxnOverlay,
    needed: &[usize],
    cts: &[ColumnType],
) -> Option<ColumnBatch> {
    let n = overlay.added.len();
    let mut cols: Vec<std::sync::Arc<ColumnVector>> = Vec::with_capacity(needed.len());
    for &c in needed {
        let ct = cts.get(c)?;
        let mut col = OverlayCol::new(ct, n);
        for row in &overlay.added {
            col.push(row.get(c).unwrap_or(&Value::Null))?;
        }
        cols.push(col.finish());
    }
    Some(ColumnBatch::new_shared(cols))
}

/// Whether the overlay row `i` of `batch` passes the (remapped) predicate.
#[inline]
fn overlay_row_passes(pred: Option<&VecPred>, batch: &ColumnBatch, i: usize) -> bool {
    match pred {
        None => true,
        Some(p) => p.eval_row(batch, i) == TV::True,
    }
}

/// M1: the overlay's added rows on the no-group accumulators (`specs` and
/// `pred` already remapped to `needed`). `false` — a row is not of its
/// columns' types — and the statement takes the row path.
fn overlay_no_group(
    accs: &mut [VecAcc],
    specs: &[VecAggSpec],
    pred: Option<&VecPred>,
    overlay: &VecTxnOverlay,
    needed: &[usize],
    cts: &[ColumnType],
) -> bool {
    let Some(batch) = overlay_batch(overlay, needed, cts) else {
        return false;
    };
    for i in 0..overlay.added.len() {
        if !overlay_row_passes(pred, &batch, i) {
            continue;
        }
        for (acc, sp) in accs.iter_mut().zip(specs.iter()) {
            if sp.func == VecAggFunc::CountStar {
                acc.count += 1;
                continue;
            }
            let c = sp.col.expect("non-CountStar has col");
            acc.fold_one(&batch.cols[c], i, sp.func);
        }
    }
    true
}

// ───────────────────────── 接线 API ─────────────────────────

pub struct VecScanAggOutcome {
    pub columns: Vec<String>,
    pub values: Vec<Value>,
}

/// [`try_vec_no_group_aggregate_overlaid`] without a transaction's writes — the signature the
/// public API baseline holds (inside a transaction it declines, as it always
/// did; the executor calls the `_overlaid` one there).
pub fn try_vec_no_group_aggregate(
    store: &Arc<ColSegmentStore>,
    schema: &TableSchema,
    stmt: &SelectStmt,
) -> Result<Option<VecScanAggOutcome>> {
    try_vec_no_group_aggregate_overlaid(store, schema, stmt, None)
}

/// `SELECT AGG(...)[, AGG(...)] FROM t [WHERE 简单谓词]` — 无 GROUP BY。
/// 收编条件：ColSegmentStore 表、全部 SELECT 项为六种简单聚合、WHERE 可
/// 编译（或无）、聚合列非 Tensor/Spatial。返回 None → 回退旧路径。
pub fn try_vec_no_group_aggregate_overlaid(
    store: &Arc<ColSegmentStore>,
    schema: &TableSchema,
    stmt: &SelectStmt,
    overlay: Option<&VecTxnOverlay>,
) -> Result<Option<VecScanAggOutcome>> {
    crate::trace_plan!("vec", "entry: M1 no-group aggregate pushdown");
    if !vec_enabled() {
        return Ok(None);
    }
    // 🔑 事务 read-your-writes: 段批只含已 flush 的已提交行, 看不到
    // write_set 的未提交 INSERT/DELETE — 事务里没有叠加 (`overlay`) 时
    // decline 走旧路径 (ryw_insert_visible_in_full_scan: 事务内 COUNT 必须
    // 含未提交行)。🔴 0.18.9: 有叠加时批路径照跑, 事务的写入最后加在
    // 累加器上（`overlay_no_group`）。
    if crate::sql::executor::QueryExecutor::is_in_transaction_tls() && overlay.is_none() {
        return Ok(None);
    }
    if stmt.group_by.is_some()
        || stmt.having.is_some()
        || stmt.distinct
        || stmt.order_by.is_some()
        || stmt.limit.is_some()
        || stmt.latest_by.is_some()
    {
        return Ok(None);
    }
    let mut specs: Vec<(String, VecAggSpec)> = Vec::new();
    for sc in &stmt.columns {
        let SelectColumn::Expr(expr, alias) = sc else {
            return Ok(None); // 纯列/Star → 非聚合形状
        };
        let Some((func, arg)) = parse_simple_agg(expr) else {
            return Ok(None);
        };
        let col = match arg {
            Some(Expr::Column(c)) => match schema.get_column_position(c) {
                Some(p) => Some(p),
                None => return Ok(None),
            },
            Some(_) => return Ok(None), // 聚合参数必须是简单列
            None => None,
        };
        let name = alias
            .clone()
            .unwrap_or_else(|| crate::sql::executor::QueryExecutor::expr_to_column_name(expr));
        specs.push((
            name,
            VecAggSpec {
                func,
                col: col.filter(|_| !matches!(func, VecAggFunc::CountStar)),
                ts: col.is_some_and(|c| {
                    matches!(schema.col_types().get(c), Some(ColumnType::Timestamp))
                }),
                date: col
                    .is_some_and(|c| matches!(schema.col_types().get(c), Some(ColumnType::Date))),
            },
        ));
    }
    if specs.is_empty() {
        return Ok(None);
    }
    // 🔴 0.18.9: `SELECT COUNT(*) FROM t` with nothing else is the row
    // counter's — O(1) on the executor's count fast path, which every table
    // state reaches. A scan, batch or not, is the wrong tool for it: with a
    // tombstone in the table this path declined and the statement took 6 µs,
    // on a clean table the scan here took 100 µs. (Not inside a transaction:
    // the counter is storage's, and the transaction's writes go on top of
    // it here.)
    if overlay.is_none()
        && stmt.where_clause.is_none()
        && specs.iter().all(|(_, s)| s.func == VecAggFunc::CountStar)
    {
        return Ok(None);
    }
    let mut pred = match &stmt.where_clause {
        Some(w) => match VecPred::compile(w, schema) {
            Some(p) => Some(p),
            None => return Ok(None),
        },
        None => None,
    };

    let cts = schema.col_types();
    let mut needed: Vec<usize> = Vec::new();
    if let Some(p) = &pred {
        collect_pred_cols(p, &mut needed);
    }
    for (_, s) in &specs {
        if let Some(c) = s.col {
            needed.push(c);
        }
    }
    needed.sort_unstable();
    needed.dedup();
    if needed.iter().any(|&c| {
        matches!(
            cts.get(c),
            Some(ColumnType::Tensor(_) | ColumnType::Spatial)
        )
    }) {
        return Ok(None); // 复杂类型聚合走旧路径
    }

    // 🔑 批只装载 needed 列 — 谓词叶与聚合列的 schema 列位改写为批内相对位
    // (此前 eval 按_schema_位置索引批列 → 越界 panic, 差分首跑抓出)。
    if let Some(p) = pred.as_mut() {
        remap_pred(p, &needed);
    }
    for (_, spec) in specs.iter_mut() {
        if let Some(c) = spec.col.as_mut() {
            if let Some(i) = needed.iter().position(|&x| x == *c) {
                *c = i;
            }
        }
    }

    let _ = store.flush_buffer();
    let segments = store.segments_snapshot();
    // 🔴 0.18.9: which rows of each segment are visible (the newest version
    // of a key, tombstones skipped) is read off the snapshot itself. The old
    // gates — decline on any tombstone, dedup keyed on a table-wide flag a
    // concurrent writer could still flip after the snapshot — sent every
    // aggregate of a table with one deleted or updated row down the row path
    // until the next full merge (1M rows: SUM 0.3 → 21 ms, GROUP BY 5 → 119
    // ms), and the HashSet dedup cost ~30 ns/row when it did run.
    let Some(mut live) = store.visible_rows_per_segment(&segments) else {
        return Ok(None);
    };
    if let Some(overlay) = overlay {
        exclude_rows(&segments, &mut live, &overlay.excluded);
    }

    let mut accs: Vec<VecAcc> = specs.iter().map(|_| VecAcc::default()).collect();
    for (idx, seg) in segments.iter().enumerate().rev() {
        let n = seg.row_count;
        if n == 0 {
            continue;
        }
        // 🔑 快路径: 整段可见 (纯插入、更新的段里没有这一段的 key) 时整段入选。
        let vis: Vec<u32> = match live[idx].take() {
            Some(rows) => rows,
            None => (0..n as u32).collect(),
        };
        if vis.is_empty() {
            continue;
        }
        let mut cols: Vec<std::sync::Arc<ColumnVector>> = Vec::with_capacity(needed.len());
        for &c in &needed {
            let Some(cv) = seg.read_column_batch(c, &cts[c]) else {
                return Ok(None); // 读取失败（压缩等）→ 回退
            };
            cols.push(cv);
        }
        let batch = ColumnBatch::new_shared(cols);
        // 🔑 M1 morsel 并行 (大段): 去重/可见集已顺序算好, 行折叠按 chunk 分
        // rayon 线程, partial VecAcc 主线程 merge (MIN/MAX 比较可交换, 和走
        // CompSum::merge 保 Neumaier)。三种谓词形状 (无/AND 链/混合) 都在
        // chunk 内闭式求值 — 工作线程不触碰任何 TLS 状态 (雷#1/#2/#3)。
        #[cfg(feature = "rayon")]
        if vis.len() >= PARALLEL_MORSEL_MIN_ROWS {
            use rayon::prelude::*;
            // 混合形状 (OR/NOT) 的谓词集整段先算一次 (chunk 内只做 contains)
            let mixed_set: Option<std::collections::HashSet<u32>> = match &pred {
                Some(p) => {
                    let mut chain: Vec<&VecPredLeaf> = Vec::new();
                    if !p.as_and_chain(&mut chain) {
                        Some(p.eval_sel(&batch).iter().collect())
                    } else {
                        None
                    }
                }
                None => None,
            };
            let chain: Vec<&VecPredLeaf> = match &pred {
                Some(p) => {
                    let mut c = Vec::new();
                    let _ = p.as_and_chain(&mut c);
                    c
                }
                None => Vec::new(),
            };
            let fold_specs: Vec<(usize, VecAggFunc, usize)> = specs
                .iter()
                .enumerate()
                .filter(|(_, (_, sp))| sp.func != VecAggFunc::CountStar)
                .map(|(ai, (_, sp))| (ai, sp.func, sp.col.expect("non-CountStar has col")))
                .collect();
            let nchunks = par_chunk_count(vis.len());
            let chunk_len = vis.len().div_ceil(nchunks).max(1);
            let partials: Vec<Vec<VecAcc>> = vis
                .par_chunks(chunk_len)
                .map(|chunk| {
                    let mut pa: Vec<VecAcc> = specs.iter().map(|_| VecAcc::default()).collect();
                    match &pred {
                        None => {
                            for (ai, (_, sp)) in specs.iter().enumerate() {
                                match sp.func {
                                    VecAggFunc::CountStar => pa[ai].count += chunk.len() as u64,
                                    _ => pa[ai].fold_rows(
                                        &batch.cols[sp.col.expect("non-CountStar has col")],
                                        chunk,
                                        sp.func,
                                    ),
                                }
                            }
                        }
                        Some(_) if !chain.is_empty() => {
                            let mut hits: u64 = 0;
                            for &r in chunk {
                                let i = r as usize;
                                let mut pass = true;
                                for l in &chain {
                                    if leaf_tv_leaf(&batch.cols, l, i) != TV::True {
                                        pass = false;
                                        break;
                                    }
                                }
                                if !pass {
                                    continue;
                                }
                                hits += 1;
                                for &(ai, f, c) in &fold_specs {
                                    pa[ai].fold_one(&batch.cols[c], i, f);
                                }
                            }
                            for (ai, (_, sp)) in specs.iter().enumerate() {
                                if sp.func == VecAggFunc::CountStar {
                                    pa[ai].count += hits;
                                }
                            }
                        }
                        Some(_) => {
                            let set = mixed_set.as_ref().expect("mixed pred set precomputed");
                            let mut hits: u64 = 0;
                            for &r in chunk {
                                if !set.contains(&r) {
                                    continue;
                                }
                                hits += 1;
                                for &(ai, f, c) in &fold_specs {
                                    pa[ai].fold_one(&batch.cols[c], r as usize, f);
                                }
                            }
                            for (ai, (_, sp)) in specs.iter().enumerate() {
                                if sp.func == VecAggFunc::CountStar {
                                    pa[ai].count += hits;
                                }
                            }
                        }
                    }
                    pa
                })
                .collect();
            for pa in partials {
                for (d, s) in accs.iter_mut().zip(pa.into_iter()) {
                    d.merge(&s);
                }
            }
            continue;
        }
        let vis_sel = crate::storage::colbatch::SelectionVec::from_vec(vis);
        match &pred {
            None => {
                for (ai, (_, spec)) in specs.iter().enumerate() {
                    match spec.func {
                        VecAggFunc::CountStar => accs[ai].count += vis_sel.len() as u64,
                        _ => {
                            let c = spec.col.expect("non-CountStar has col");
                            accs[ai].fold_batch(&batch.cols[c], &vis_sel, spec.func);
                        }
                    }
                }
            }
            Some(p) => {
                let mut chain: Vec<&VecPredLeaf> = Vec::new();
                if p.as_and_chain(&mut chain) {
                    // 🔑 融合过滤+聚合（AND 链, 可见集上单遍）。
                    let has_fold = specs.iter().any(|(_, sp)| sp.func != VecAggFunc::CountStar);
                    let fold_specs: Vec<(usize, VecAggFunc, usize)> = specs
                        .iter()
                        .enumerate()
                        .filter(|(_, (_, sp))| sp.func != VecAggFunc::CountStar)
                        .map(|(ai, (_, sp))| (ai, sp.func, sp.col.expect("non-CountStar has col")))
                        .collect();
                    let mut hits: u64 = 0;
                    for r in vis_sel.iter() {
                        let i = r as usize;
                        let mut pass = true;
                        for l in &chain {
                            if leaf_tv_leaf(&batch.cols, l, i) != TV::True {
                                pass = false;
                                break;
                            }
                        }
                        if !pass {
                            continue;
                        }
                        hits += 1;
                        if has_fold {
                            for &(ai, f, c) in &fold_specs {
                                accs[ai].fold_one(&batch.cols[c], i, f);
                            }
                        }
                    }
                    for (ai, (_, sp)) in specs.iter().enumerate() {
                        if sp.func == VecAggFunc::CountStar {
                            accs[ai].count += hits;
                        }
                    }
                } else {
                    // 混合形状 (OR/NOT): 谓词 selection ∩ 可见集
                    let pred_set: std::collections::HashSet<u32> =
                        p.eval_sel(&batch).iter().collect();
                    let filtered: Vec<u32> =
                        vis_sel.iter().filter(|i| pred_set.contains(i)).collect();
                    let sel = crate::storage::colbatch::SelectionVec::from_vec(filtered);
                    if sel.is_empty() {
                        continue;
                    }
                    for (ai, (_, spec)) in specs.iter().enumerate() {
                        match spec.func {
                            VecAggFunc::CountStar => accs[ai].count += sel.len() as u64,
                            _ => {
                                let c = spec.col.expect("non-CountStar has col");
                                accs[ai].fold_batch(&batch.cols[c], &sel, spec.func);
                            }
                        }
                    }
                }
            }
        }
    }

    // 🔴 0.18.9: the transaction's own writes, on top of the batch
    if let Some(overlay) = overlay {
        let only_specs: Vec<VecAggSpec> = specs.iter().map(|(_, s)| s.clone()).collect();
        if !overlay_no_group(&mut accs, &only_specs, pred.as_ref(), overlay, &needed, cts) {
            return Ok(None);
        }
    }

    let columns: Vec<String> = specs.iter().map(|(n, _)| n.clone()).collect();
    let values: Vec<Value> = specs
        .iter()
        .zip(accs.iter())
        .map(|((_, spec), acc)| acc.finalize(spec.func, spec.ts, spec.date))
        .collect();
    Ok(Some(VecScanAggOutcome { columns, values }))
}

#[inline]
fn fold_row(
    accs: &mut [VecAcc],
    agg_specs: &[VecAggSpec],
    cols: &[std::sync::Arc<ColumnVector>],
    i: usize,
) {
    for (ai, sp) in agg_specs.iter().enumerate() {
        match sp.func {
            VecAggFunc::CountStar => accs[ai].count += 1,
            _ => {
                let c = sp.col.expect("non-CountStar has col");
                accs[ai].fold_one(&cols[c], i, sp.func);
            }
        }
    }
}

fn batchless_type(cts: &[ColumnType], c: usize) -> ColumnType {
    cts.get(c).cloned().unwrap_or(ColumnType::Integer)
}

fn parse_simple_agg(e: &Expr) -> Option<(VecAggFunc, Option<&Expr>)> {
    let Expr::FunctionCall {
        name,
        args,
        distinct,
        ..
    } = e
    else {
        return None;
    };
    let f = name.to_uppercase();
    // 🔴 0.18.9: `COUNT(DISTINCT col)` is a batch shape (the set lives in the
    // accumulator). SUM / AVG DISTINCT — rare, and the set would have to feed
    // the sum — stay on the row path.
    if *distinct {
        if f == "COUNT" && args.len() == 1 && matches!(args[0], Expr::Column(_)) {
            return Some((VecAggFunc::CountDistinct, Some(&args[0])));
        }
        return None;
    }
    if f == "COUNT" {
        if let Some(Expr::Column(c)) = args.first() {
            if c == "*" {
                return Some((VecAggFunc::CountStar, None));
            }
        }
    }
    match (f.as_str(), args.first()) {
        ("COUNT", Some(a)) => Some((VecAggFunc::Count, Some(a))),
        ("SUM", Some(a)) => Some((VecAggFunc::Sum, Some(a))),
        ("AVG", Some(a)) => Some((VecAggFunc::Avg, Some(a))),
        ("MIN", Some(a)) => Some((VecAggFunc::Min, Some(a))),
        ("MAX", Some(a)) => Some((VecAggFunc::Max, Some(a))),
        _ => None,
    }
}

// ───────────────────────── M2: 批 GROUP BY ─────────────────────────

/// 组键表达式：列引用或小型算术桶表达式（id % N、a + b 等）。
/// 不可求值 → None 回退。
#[derive(Debug, Clone)]
enum KeyExpr {
    Col(usize),
    /// 算术：左操作数（列或嵌套算术）、op、右字面量
    Arith(Box<KeyExpr>, BinaryOperator, Value),
}

impl KeyExpr {
    fn compile(e: &Expr, schema: &TableSchema) -> Option<KeyExpr> {
        match e {
            Expr::Column(c) => {
                let bare = c.rsplit('.').next().unwrap_or(c);
                let pos = schema
                    .get_column_position(c)
                    .or_else(|| schema.get_column_position(bare))?;
                Some(KeyExpr::Col(pos))
            }
            Expr::Literal(v) => Some(KeyExpr::Arith(
                Box::new(KeyExpr::Col(usize::MAX)), // 占位: 常量键不常用, 拒收
                BinaryOperator::Add,
                v.clone(),
            ))
            .filter(|_| false),
            Expr::BinaryOp { left, op, right } => {
                let ok_op = matches!(
                    op,
                    BinaryOperator::Add
                        | BinaryOperator::Sub
                        | BinaryOperator::Mul
                        | BinaryOperator::Mod
                        | BinaryOperator::Div
                );
                if !ok_op {
                    return None;
                }
                // 形态: <expr> op <literal> — id % 5 最常见
                if let (_, Expr::Literal(v)) = (left.as_ref(), right.as_ref()) {
                    let l = Self::compile(left, schema)?;
                    return Some(KeyExpr::Arith(Box::new(l), op.clone(), v.clone()));
                }
                // 形态: <literal> op <expr>
                if let (Expr::Literal(v), _) = (left.as_ref(), right.as_ref()) {
                    let r = Self::compile(right, schema)?;
                    // 常量在左: 5 - x 等 — 翻转 op 语义复杂, 拒收
                    let _ = (v, r);
                    return None;
                }
                None
            }
            _ => None,
        }
    }

    /// 需要的 schema 列位集合。
    fn collect_cols(&self, out: &mut Vec<usize>) {
        match self {
            KeyExpr::Col(c) => {
                if *c != usize::MAX {
                    out.push(*c)
                }
            }
            KeyExpr::Arith(l, _, _) => l.collect_cols(out),
        }
    }

    /// 整型键快路径: 列与字面量均为整型时直接在切片上算 — 零 Value
    /// 构造 (Vec<Value> 键 + 每行分配曾占 1.8µs/行)。
    fn eval_i64(
        &self,
        batch: &ColumnBatch,
        i: usize,
        remap: &dyn Fn(usize) -> usize,
    ) -> Option<i64> {
        match self {
            KeyExpr::Col(c) => {
                if *c == usize::MAX {
                    return None;
                }
                let cv = &batch.cols[remap(*c)];
                if cv.valid.is_null(i) {
                    return None; // NULL 键走通用路径
                }
                match &cv.data {
                    ColData::I64(v) => Some(v[i]),
                    _ => None,
                }
            }
            KeyExpr::Arith(l, op, lit) => {
                let x = l.eval_i64(batch, i, remap)?;
                let y = match lit {
                    Value::Integer(n) => *n,
                    _ => return None,
                };
                match op {
                    BinaryOperator::Add => x.checked_add(y),
                    BinaryOperator::Sub => x.checked_sub(y),
                    BinaryOperator::Mul => x.checked_mul(y),
                    // Truncated remainder like the row evaluator (mod_values):
                    // -7 % 5 = -2. rem_euclid gave 3 here, so negative keys
                    // collided into the wrong GROUP BY bucket on the vectorized
                    // path only. i64::MIN % -1 overflows checked_rem → 0.
                    BinaryOperator::Mod => {
                        if y == 0 {
                            None
                        } else {
                            Some(x.checked_rem(y).unwrap_or(0))
                        }
                    }
                    BinaryOperator::Div => {
                        if y == 0 {
                            None
                        } else {
                            x.checked_div(y)
                        }
                    }
                    _ => None,
                }
            }
        }
    }

    /// 批上求第 i 行的键值（类型化求值 — 列读 + 算术，零 SqlRow）。
    fn eval(&self, batch: &ColumnBatch, i: usize, remap: &dyn Fn(usize) -> usize) -> Option<Value> {
        match self {
            KeyExpr::Col(c) => {
                if *c == usize::MAX {
                    return None;
                }
                Some(batch.cols[remap(*c)].get(i))
            }
            KeyExpr::Arith(l, op, lit) => {
                let base = l.eval(batch, i, remap)?;
                if matches!(base, Value::Null) || matches!(lit, Value::Null) {
                    return Some(Value::Null); // 算术含 NULL → NULL 键
                }
                arith(&base, op, lit)
            }
        }
    }
}

fn arith(a: &Value, op: &BinaryOperator, b: &Value) -> Option<Value> {
    let pair = |x: &Value, y: &Value| -> Option<(i64, i64)> {
        match (x, y) {
            (Value::Integer(p), Value::Integer(q)) => Some((*p, *q)),
            _ => None,
        }
    };
    // Same integer semantics as the row evaluator (add/sub/mul/div/
    // mod_values): overflow → None so the caller falls back to the general
    // path instead of wrapping; `/` truncates to Integer (it used to yield a
    // Float for inexact quotients, so `GROUP BY v / 10, w` partitioned
    // differently from `GROUP BY v / 10`); `%` is the truncated remainder.
    match op {
        BinaryOperator::Add => pair(a, b).and_then(|(x, y)| x.checked_add(y).map(Value::Integer)),
        BinaryOperator::Sub => pair(a, b).and_then(|(x, y)| x.checked_sub(y).map(Value::Integer)),
        BinaryOperator::Mul => pair(a, b).and_then(|(x, y)| x.checked_mul(y).map(Value::Integer)),
        BinaryOperator::Mod => pair(a, b).and_then(|(x, y)| {
            if y == 0 {
                None
            } else {
                Some(Value::Integer(x.checked_rem(y).unwrap_or(0)))
            }
        }),
        BinaryOperator::Div => pair(a, b).and_then(|(x, y)| {
            if y == 0 {
                None
            } else {
                Some(match x.checked_div(y) {
                    Some(q) => Value::Integer(q),
                    None => Value::Float(x as f64 / y as f64), // i64::MIN / -1
                })
            }
        }),
        _ => None,
    }
}

pub struct VecGroupByOutcome {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

/// 🚀 M2 批 GROUP BY: `SELECT <键…>, AGG(…)… FROM t [WHERE 简单谓词]
/// GROUP BY <同名键…> [ORDER BY 输出列] [LIMIT]`。
///
/// 与 try_expression_group_by (行式) 的差别: 列从段批读 (CachedCol::Batch
/// 稳态零重建)、键在类型化切片上求值、聚合批内折叠 — 无 SqlRow/全行
/// 物化。收集 M1 同样的保守门 (事务/墓碑 decline)。
#[allow(clippy::too_many_lines)]
/// 路由级门槛: 无 ORDER 纯列键 GROUP BY 让位 &str 还是走 M2 的分界
/// (total rows, 跨段累计)。小表 &str 零分配更快; 大表 M2 morsel 并行更快。
#[cfg(feature = "rayon")]
pub(crate) const PARALLEL_MIN_ROWS: usize = 100_000;

/// 段内折叠门槛: 单段可见行数 ≥ 此值才 par_chunks (per-segment)。批量导入
/// 后的常态是多段 (checkpoint 不合并小段, e.g. 100K 表 = 2×50K), 门槛按段
/// 判时 100K 门槛永远不触发 — 拆独立常量校准到 20K: 单次 par_chunks
/// (≤16 chunk) 调度+merge 开销 ~0.1ms, 20K 行的折叠工作 ≥0.5ms 仍有净收益;
/// 更小的查询不进并行分支零开销。
#[cfg(feature = "rayon")]
pub(crate) const PARALLEL_MORSEL_MIN_ROWS: usize = 20_000;

/// chunk 数: rayon 线程数 (封顶 16 — 更细的 morsel 只增加 merge 成本)。
#[cfg(feature = "rayon")]
pub(crate) fn par_chunk_count(n: usize) -> usize {
    // 线程数封顶 16, 且不超过行数 (n=0 由调用方门槛挡掉)。
    // 🔑 曾把下界写成上界 (.max(n)) → nchunks=n → 每 chunk 1 行,
    // rayon 被百万微型任务淹没 (并行比串行慢 25×, 全线程卡在 join 调度)。
    rayon::current_num_threads().clamp(1, 16).min(n.max(1))
}

/// [`try_vec_group_by_overlaid`] without a transaction's writes — the signature the
/// public API baseline holds (inside a transaction it declines, as it always
/// did; the executor calls the `_overlaid` one there).
pub fn try_vec_group_by(
    store: &Arc<ColSegmentStore>,
    schema: &TableSchema,
    stmt: &SelectStmt,
) -> Result<Option<VecGroupByOutcome>> {
    try_vec_group_by_overlaid(store, schema, stmt, None)
}

pub fn try_vec_group_by_overlaid(
    store: &Arc<ColSegmentStore>,
    schema: &TableSchema,
    stmt: &SelectStmt,
    overlay: Option<&VecTxnOverlay>,
) -> Result<Option<VecGroupByOutcome>> {
    crate::trace_plan!("vec", "entry: M2 GROUP BY batch pushdown");
    use std::collections::HashMap;

    if !vec_enabled() {
        return Ok(None);
    }
    // 🔴 0.18.9: inside a transaction the batch runs with the transaction's
    // writes applied on top of the groups (`overlay_groups`) — see M1.
    if crate::sql::executor::QueryExecutor::is_in_transaction_tls() && overlay.is_none() {
        return Ok(None);
    }
    let Some(group_items) = stmt.group_by.as_ref() else {
        return Ok(None);
    };
    if group_items.is_empty() || group_items.len() > 2 || stmt.having.is_some() || stmt.distinct {
        return Ok(None);
    }
    if stmt.latest_by.is_some() {
        return Ok(None);
    }

    // SELECT 解析: 输出序 [Key(KeyExpr, 输出名) | Agg(spec)]
    enum Out {
        Key(usize),
        Agg(usize),
    }
    let mut key_exprs: Vec<KeyExpr> = Vec::new();
    let mut out_names: Vec<String> = Vec::new();
    let mut out_cols: Vec<Out> = Vec::new();
    let mut agg_specs: Vec<VecAggSpec> = Vec::new();
    for sc in &stmt.columns {
        match sc {
            SelectColumn::QualifiedStar(_) => return Ok(None),
            SelectColumn::Star => return Ok(None),
            SelectColumn::Column(c) | SelectColumn::ColumnWithAlias(c, _) => {
                // 🔑 普通列组键也接管 — 但仅限 col_segment_group_by 会整体
                // decline 的形状 (ORDER BY/LIMIT/OFFSET): 它一见这些就落全
                // 物化+排序 (1M 行 GROUP BY+ORDER BY 147ms vs 无 ORDER 15ms)。
                // M2 的组输出 ORDER BY/LIMIT 尾部只排组数行 (≤基数)。
                // 无 ORDER BY 的纯列键: 小表仍让位 col_segment_group_by 的
                // &str 零分配路径; 大表 (≥PARALLEL_MIN_ROWS) 走 M2 morsel
                // 并行 — 1M 行实测 &str 串行 14.3ms vs M2 并行 4.8ms,
                // "不截胡"在大表上是负优化。
                // (not inside a transaction: there G1 does not run — see the
                // executor's GROUP BY dispatch)
                if overlay.is_none()
                    && stmt.order_by.is_none()
                    && stmt.limit.is_none()
                    && stmt.offset.is_none()
                {
                    #[cfg(not(feature = "rayon"))]
                    {
                        return Ok(None);
                    }
                    #[cfg(feature = "rayon")]
                    {
                        let total_rows: u64 = store
                            .segments_snapshot()
                            .iter()
                            .map(|s| s.row_count as u64)
                            .sum();
                        if total_rows < PARALLEL_MIN_ROWS as u64 {
                            return Ok(None);
                        }
                    }
                }
                let bare = c.rsplit('.').next().unwrap_or(c);
                let matched = group_items
                    .iter()
                    .any(|g| g.rsplit('.').next().unwrap_or(g) == bare || g == c);
                if !matched || key_exprs.len() + 1 > group_items.len() {
                    return Ok(None);
                }
                let pos = match schema
                    .get_column_position(c)
                    .or_else(|| schema.get_column_position(bare))
                {
                    Some(p) => p,
                    None => return Ok(None),
                };
                // 输出名照 SELECT 里写的来（别名优先）—— 此前一律取裸名，
                // `t.g AS gg` 的别名被丢掉、`t.g` 的表前缀被剥掉，与逐行
                // 路径的列名对不上。
                out_names.push(match sc {
                    SelectColumn::ColumnWithAlias(_, a) => a.clone(),
                    _ => c.clone(),
                });
                out_cols.push(Out::Key(key_exprs.len()));
                key_exprs.push(KeyExpr::Col(pos));
            }
            SelectColumn::Expr(expr, alias) => {
                if let Some((func, arg)) = parse_simple_agg(expr) {
                    let col = match arg {
                        Some(Expr::Column(c)) => {
                            let bare = c.rsplit('.').next().unwrap_or(c);
                            match schema
                                .get_column_position(c)
                                .or_else(|| schema.get_column_position(bare))
                            {
                                Some(p) => Some(p),
                                None => return Ok(None),
                            }
                        }
                        Some(_) => return Ok(None),
                        None => None,
                    };
                    out_names.push(alias.clone().unwrap_or_else(|| {
                        crate::sql::executor::QueryExecutor::expr_to_column_name(expr)
                    }));
                    out_cols.push(Out::Agg(agg_specs.len()));
                    agg_specs.push(VecAggSpec {
                        func,
                        col: col.filter(|_| !matches!(func, VecAggFunc::CountStar)),
                        ts: col.is_some_and(|c| {
                            matches!(schema.col_types().get(c), Some(ColumnType::Timestamp))
                        }),
                        date: col.is_some_and(|c| {
                            matches!(schema.col_types().get(c), Some(ColumnType::Date))
                        }),
                    });
                } else {
                    // 组键表达式 — canonical/别名须匹配某 GROUP BY 项
                    let name = alias.clone().unwrap_or_else(|| {
                        crate::sql::executor::QueryExecutor::expr_to_column_name(expr)
                    });
                    let canonical = crate::sql::executor::QueryExecutor::expr_to_column_name(expr);
                    let matched = group_items.iter().any(|g| g == &name || g == &canonical);
                    if !matched || key_exprs.len() + 1 > group_items.len() {
                        return Ok(None);
                    }
                    let Some(ke) = KeyExpr::compile(expr, schema) else {
                        return Ok(None);
                    };
                    // 🔴 0.18.8: this item is a GROUP BY key, and an unaliased
                    // one is named by its SQL text on every path
                    // (`QueryExecutor::grouped_select_column_name`) — that is
                    // the name `HAVING` / `ORDER BY` refer to it by.
                    out_names.push(name);
                    out_cols.push(Out::Key(key_exprs.len()));
                    key_exprs.push(ke);
                }
            }
        }
    }
    // 🔴 0.18.9: keys alone — `SELECT g FROM t GROUP BY g` — are this path's
    // too (a GROUP BY with nothing to fold is the distinct set of its keys);
    // they went down the materialized path: 1M rows, 101 ms against 5.
    if key_exprs.is_empty() || key_exprs.len() != group_items.len() {
        return Ok(None);
    }
    // WHERE 编译
    let mut pred = match &stmt.where_clause {
        Some(w) => match VecPred::compile(w, schema) {
            Some(p) => Some(p),
            None => return Ok(None),
        },
        None => None,
    };

    let cts = schema.col_types();
    let mut needed: Vec<usize> = Vec::new();
    if let Some(p) = &pred {
        collect_pred_cols(p, &mut needed);
    }
    for ke in &key_exprs {
        ke.collect_cols(&mut needed);
    }
    for sp in &agg_specs {
        if let Some(c) = sp.col {
            needed.push(c);
        }
    }
    needed.sort_unstable();
    needed.dedup();
    if needed.iter().any(|&c| {
        matches!(
            cts.get(c),
            Some(ColumnType::Tensor(_) | ColumnType::Spatial)
        )
    }) {
        return Ok(None);
    }
    if let Some(p) = pred.as_mut() {
        remap_pred(p, &needed);
    }
    for sp in agg_specs.iter_mut() {
        if let Some(c) = sp.col.as_mut() {
            if let Some(i) = needed.iter().position(|&x| x == *c) {
                *c = i;
            }
        }
    }
    let key_remap = |c: usize| -> usize { needed.iter().position(|&x| x == c).unwrap_or(0) };

    let _ = store.flush_buffer();
    let segments = store.segments_snapshot();
    // 🔴 0.18.9: 同 M1 —— 每段的可见行按快照里的版本算（`visible_rows_per_segment`）。
    // 此前任一段含墓碑、或表上有过 UPDATE 就整体 decline: 删掉一行之后
    // `GROUP BY` 从批路径跌到逐行路径, 直到下一次全量合并（100 万行 5 → 119 ms）。
    let Some(mut live) = store.visible_rows_per_segment(&segments) else {
        return Ok(None);
    };
    if let Some(overlay) = overlay {
        exclude_rows(&segments, &mut live, &overlay.excluded);
    }

    // 🔑 单整型键快路径: HashMap<i64> + 零 Value 构造; 键含 NULL/文本/浮点
    // 或多键 → 通用 Vec<Value> 路径。
    let single_key = key_exprs.len() == 1;
    let single_int_key = key_exprs.len() == 1
        && agg_specs.iter().all(|s| {
            s.col.is_none_or(|c| {
                matches!(
                    batchless_type(cts, needed[c]),
                    ColumnType::Integer | ColumnType::Timestamp | ColumnType::Date
                )
            })
        });
    let mut groups_i: HashMap<i64, Vec<VecAcc>> = HashMap::new();
    // 🔑 单键 Value 组 (文本/浮点/混合): Value 克隆是 Arc 计数或 POD —
    // 零堆分配。此前单键也走 Vec<Value> 通用路径, 每行一次 Vec 分配
    // (1M 行 GROUP BY 42 vs 15ms 的差距来源; 并行时 16 线程在分配器
    // 锁上互相踩踏 → 25× 回退)。
    let mut groups_1: HashMap<Value, Vec<VecAcc>> = HashMap::new();
    let mut groups_v: HashMap<Vec<Value>, Vec<VecAcc>> = HashMap::new();
    for (sidx, seg) in segments.iter().enumerate() {
        let n = seg.row_count;
        if n == 0 {
            continue;
        }
        let mut cols: Vec<std::sync::Arc<ColumnVector>> = Vec::with_capacity(needed.len());
        for &c in &needed {
            let Some(cv) = seg.read_column_batch(c, &cts[c]) else {
                return Ok(None);
            };
            cols.push(cv);
        }
        let batch = ColumnBatch::new_shared(cols);
        // 整段可见的段照旧在全段上求谓词; 有墓碑 / 被更新的段先取可见行。
        let rows: Vec<u32> = match (live[sidx].take(), &pred) {
            (None, None) => (0..n as u32).collect(),
            (Some(rows), None) => rows,
            (None, Some(p)) => {
                let mut chain: Vec<&VecPredLeaf> = Vec::new();
                if p.as_and_chain(&mut chain) {
                    let mut sel = Vec::with_capacity(n);
                    for i in 0..n {
                        let mut pass = true;
                        for l in &chain {
                            if leaf_tv_leaf(&batch.cols, l, i) != TV::True {
                                pass = false;
                                break;
                            }
                        }
                        if pass {
                            sel.push(i as u32);
                        }
                    }
                    sel
                } else {
                    p.eval_sel(&batch).into_inner()
                }
            }
            (Some(rows), Some(p)) => {
                let mut chain: Vec<&VecPredLeaf> = Vec::new();
                if p.as_and_chain(&mut chain) {
                    rows.into_iter()
                        .filter(|&r| {
                            chain
                                .iter()
                                .all(|l| leaf_tv_leaf(&batch.cols, l, r as usize) == TV::True)
                        })
                        .collect()
                } else {
                    let set: std::collections::HashSet<u32> = p.eval_sel(&batch).iter().collect();
                    rows.into_iter().filter(|r| set.contains(r)).collect()
                }
            }
        };
        #[cfg(feature = "rayon")]
        if rows.len() >= PARALLEL_MORSEL_MIN_ROWS {
            use rayon::prelude::*;
            // 🔑 M5 morsel 并行: 行按 chunk 分给 rayon 线程, 各自建 partial
            // 组表, 主线程按组合并。列批 Arc 共享零拷贝; 谓词/键/聚合都是
            // 纯字面量 (雷#1/#2/#3 的 TLS 状态不被工作线程触碰)。
            // 🔑 单键 Value 组零堆分配 (Value 克隆 = Arc 计数/POD) — 并行
            // 线程不在分配器锁上踩踏; 多键才用 Vec<Value>。
            let nchunks = par_chunk_count(rows.len());
            let chunk_len = rows.len().div_ceil(nchunks).max(1);
            let partials: Vec<(
                HashMap<i64, Vec<VecAcc>>,
                HashMap<Value, Vec<VecAcc>>,
                HashMap<Vec<Value>, Vec<VecAcc>>,
                bool, // 键求值失败 (串行路径同位 decline)
            )> = rows
                .par_chunks(chunk_len)
                .map(|chunk| {
                    let mut li: HashMap<i64, Vec<VecAcc>> = HashMap::new();
                    let mut l1: HashMap<Value, Vec<VecAcc>> = HashMap::new();
                    let mut lv: HashMap<Vec<Value>, Vec<VecAcc>> = HashMap::new();
                    let mut ok = true;
                    for &r in chunk {
                        let i = r as usize;
                        if single_int_key {
                            if let Some(k) = key_exprs[0].eval_i64(&batch, i, &key_remap) {
                                let accs = li.entry(k).or_insert_with(|| {
                                    agg_specs.iter().map(|_| VecAcc::default()).collect()
                                });
                                fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                                continue;
                            }
                        }
                        if single_key {
                            if let Some(kv) = key_exprs[0].eval_i64(&batch, i, &key_remap) {
                                let accs = l1.entry(Value::Integer(kv)).or_insert_with(|| {
                                    agg_specs.iter().map(|_| VecAcc::default()).collect()
                                });
                                fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                                continue;
                            }
                            if let Some(kv) = key_exprs[0].eval(&batch, i, &key_remap) {
                                let accs = l1.entry(kv).or_insert_with(|| {
                                    agg_specs.iter().map(|_| VecAcc::default()).collect()
                                });
                                fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                                continue;
                            }
                            ok = false;
                            break;
                        }
                        let mut key = Vec::with_capacity(key_exprs.len());
                        for ke in &key_exprs {
                            match ke.eval(&batch, i, &key_remap) {
                                Some(v) => key.push(v),
                                None => {
                                    ok = false;
                                    break;
                                }
                            }
                        }
                        if !ok {
                            break;
                        }
                        let accs = lv.entry(key).or_insert_with(|| {
                            agg_specs.iter().map(|_| VecAcc::default()).collect()
                        });
                        fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                    }
                    (li, l1, lv, ok)
                })
                .collect();
            if partials.iter().any(|(_, _, _, ok)| !ok) {
                return Ok(None);
            }
            for (li, l1, lv, _) in partials {
                for (k, src) in li {
                    let e = groups_i
                        .entry(k)
                        .or_insert_with(|| vec![VecAcc::default(); src.len()]);
                    for (d, s) in e.iter_mut().zip(src.iter()) {
                        d.merge(s);
                    }
                }
                for (k, src) in l1 {
                    let e = groups_1
                        .entry(k)
                        .or_insert_with(|| vec![VecAcc::default(); src.len()]);
                    for (d, s) in e.iter_mut().zip(src.iter()) {
                        d.merge(s);
                    }
                }
                for (k, src) in lv {
                    let e = groups_v
                        .entry(k)
                        .or_insert_with(|| vec![VecAcc::default(); src.len()]);
                    for (d, s) in e.iter_mut().zip(src.iter()) {
                        d.merge(s);
                    }
                }
            }
            continue;
        }
        for r in rows {
            let i = r as usize;
            if single_int_key {
                // 快路径: 键为 NULL 时入通用表 (NULL 分组)
                if let Some(k) = key_exprs[0].eval_i64(&batch, i, &key_remap) {
                    let accs = groups_i
                        .entry(k)
                        .or_insert_with(|| agg_specs.iter().map(|_| VecAcc::default()).collect());
                    fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                    continue;
                }
            }
            if single_key {
                if let Some(kv) = key_exprs[0].eval_i64(&batch, i, &key_remap) {
                    let accs = groups_1
                        .entry(Value::Integer(kv))
                        .or_insert_with(|| agg_specs.iter().map(|_| VecAcc::default()).collect());
                    fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                    continue;
                }
                if let Some(kv) = key_exprs[0].eval(&batch, i, &key_remap) {
                    let accs = groups_1
                        .entry(kv)
                        .or_insert_with(|| agg_specs.iter().map(|_| VecAcc::default()).collect());
                    fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                    continue;
                }
                return Ok(None);
            }
            let mut key = Vec::with_capacity(key_exprs.len());
            for ke in &key_exprs {
                match ke.eval(&batch, i, &key_remap) {
                    Some(v) => key.push(v),
                    None => return Ok(None),
                }
            }
            let accs = groups_v
                .entry(key)
                .or_insert_with(|| agg_specs.iter().map(|_| VecAcc::default()).collect());
            fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
        }
    }

    // 🔴 0.18.9: the transaction's own writes, on top of the groups
    if let Some(overlay) = overlay {
        if !overlay_groups(
            &mut groups_i,
            &mut groups_1,
            &mut groups_v,
            single_int_key,
            &key_exprs,
            &agg_specs,
            pred.as_ref(),
            &key_remap,
            overlay,
            &needed,
            cts,
        ) {
            return Ok(None);
        }
    }

    // 组装输出行: 键 + 聚合值 (输出序)。i64 快表与单键 Value 表并入通用表。
    let mut merged: Vec<(Vec<Value>, Vec<VecAcc>)> = groups_v.into_iter().collect();
    for (k, accs) in groups_i {
        merged.push((vec![Value::Integer(k)], accs));
    }
    for (k, accs) in groups_1 {
        merged.push((vec![k], accs));
    }
    // 🔴 DATE / TIMESTAMP 键在组表里是裸整数（天数 / 微秒）—— 输出前按键列
    // 的类型还原（见 restore_calendar_key）。
    let key_col_types: Vec<Option<ColumnType>> = key_exprs
        .iter()
        .map(|ke| match ke {
            KeyExpr::Col(pos) => cts.get(*pos).cloned(),
            _ => None,
        })
        .collect();
    let rows_from = merged;
    let mut rows: Vec<Vec<Value>> = rows_from
        .into_iter()
        .map(|(keys, accs)| {
            out_cols
                .iter()
                .map(|c| match c {
                    Out::Key(i) => restore_calendar_key(key_col_types[*i].as_ref(), &keys[*i]),
                    Out::Agg(i) => {
                        accs[*i].finalize(agg_specs[*i].func, agg_specs[*i].ts, agg_specs[*i].date)
                    }
                })
                .collect::<Vec<_>>()
        })
        .collect();

    // ORDER BY: 输出列名/别名唯一命中 (与 M1 的 try_expression_group_by 一致);
    // 没有 ORDER BY 时按分组键升序 (见 default_group_order) —— 必须排在
    // 下面的 OFFSET / LIMIT 之前。
    let mut specs: Vec<(usize, bool)> = Vec::new();
    if let Some(ref ob) = stmt.order_by {
        for oe in ob {
            // 两种键: 序号字面量 (ORDER BY 1) / 输出列名或别名
            let hit = match &oe.expr {
                Expr::Literal(Value::Integer(n)) if *n >= 1 => {
                    Some((*n as usize).wrapping_sub(1)).filter(|&p| p < out_names.len())
                }
                Expr::Column(cn) => {
                    let cn_bare = cn.rsplit('.').next().unwrap_or(cn);
                    let hits: Vec<usize> = out_names
                        .iter()
                        .enumerate()
                        .filter(|(_, nm)| {
                            nm.as_str() == cn.as_str()
                                || nm.rsplit('.').next().unwrap_or(nm) == cn_bare
                        })
                        .map(|(i, _)| i)
                        .collect();
                    if hits.len() == 1 {
                        Some(hits[0])
                    } else {
                        None
                    }
                }
                _ => None,
            };
            let Some(p) = hit else {
                return Ok(None);
            };
            specs.push((p, oe.asc));
        }
    } else {
        let key_at: Vec<Option<usize>> = out_cols
            .iter()
            .map(|c| match c {
                Out::Key(i) => Some(*i),
                Out::Agg(_) => None,
            })
            .collect();
        specs = default_group_order(group_items, &key_at, &out_names);
    }
    if !specs.is_empty() {
        rows.sort_by(|a, b| {
            for &(i, asc) in &specs {
                let c = crate::storage::colbatch::colbatch_order_cmp(&a[i], &b[i]);
                if c != std::cmp::Ordering::Equal {
                    return if asc { c } else { c.reverse() };
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    let offset = stmt.offset.unwrap_or(0);
    if offset > 0 {
        rows.drain(..offset.min(rows.len()));
    }
    if let Some(l) = stmt.limit {
        rows.truncate(l);
    }
    Ok(Some(VecGroupByOutcome {
        columns: out_names,
        rows,
    }))
}

/// M2: the overlay's added rows on the group tables — the same three tables
/// and the same key evaluation as the segment loop above (which ran without
/// the excluded rows). `false` — see `overlay_no_group`.
#[allow(clippy::too_many_arguments)]
fn overlay_groups(
    groups_i: &mut std::collections::HashMap<i64, Vec<VecAcc>>,
    groups_1: &mut std::collections::HashMap<Value, Vec<VecAcc>>,
    groups_v: &mut std::collections::HashMap<Vec<Value>, Vec<VecAcc>>,
    single_int_key: bool,
    key_exprs: &[KeyExpr],
    agg_specs: &[VecAggSpec],
    pred: Option<&VecPred>,
    key_remap: &dyn Fn(usize) -> usize,
    overlay: &VecTxnOverlay,
    needed: &[usize],
    cts: &[ColumnType],
) -> bool {
    let Some(batch) = overlay_batch(overlay, needed, cts) else {
        return false;
    };
    // the table and key a row's group lives under — the three cases of the
    // segment loop
    enum At {
        I(i64),
        One(Value),
        V(Vec<Value>),
    }
    let single_key = key_exprs.len() == 1;
    for i in 0..overlay.added.len() {
        if !overlay_row_passes(pred, &batch, i) {
            continue;
        }
        let at = if single_int_key {
            match key_exprs[0].eval_i64(&batch, i, key_remap) {
                Some(k) => At::I(k),
                None => match key_exprs[0].eval(&batch, i, key_remap) {
                    Some(kv) => At::One(kv),
                    None => return false,
                },
            }
        } else if single_key {
            match key_exprs[0].eval_i64(&batch, i, key_remap) {
                Some(kv) => At::One(Value::Integer(kv)),
                None => match key_exprs[0].eval(&batch, i, key_remap) {
                    Some(kv) => At::One(kv),
                    None => return false,
                },
            }
        } else {
            let mut key = Vec::with_capacity(key_exprs.len());
            for ke in key_exprs {
                match ke.eval(&batch, i, key_remap) {
                    Some(v) => key.push(v),
                    None => return false,
                }
            }
            At::V(key)
        };
        let accs: &mut Vec<VecAcc> = match at {
            At::I(k) => groups_i
                .entry(k)
                .or_insert_with(|| vec![VecAcc::default(); agg_specs.len()]),
            At::One(k) => groups_1
                .entry(k)
                .or_insert_with(|| vec![VecAcc::default(); agg_specs.len()]),
            At::V(k) => groups_v
                .entry(k)
                .or_insert_with(|| vec![VecAcc::default(); agg_specs.len()]),
        };
        fold_row(accs, agg_specs, &batch.cols, i);
    }
    true
}

/// 没有 ORDER BY 时分组结果的默认输出序: 依次按每个 GROUP BY 项对应的输出列
/// 升序。组表是哈希表，遍历序每次执行都不同 —— 不排序的话 OFFSET / LIMIT
/// 每次取到的是不同的组。`key_at[p]` = 输出列 p 是第几个键（非键为 None）。
/// GROUP BY 项按名字（去掉表别名后）对上输出列; 有一项对不上就按全部输出列
/// 排（`QueryExecutor::sort_grouped_rows` 的同一条规则）—— 逐行路径与这里
/// 给出同一个顺序。
fn default_group_order(
    group_items: &[String],
    key_at: &[Option<usize>],
    out_names: &[String],
) -> Vec<(usize, bool)> {
    let mut specs: Vec<(usize, bool)> = Vec::new();
    for g in group_items {
        fn bare(s: &str) -> &str {
            s.rsplit('.').next().unwrap_or(s)
        }
        match key_at
            .iter()
            .enumerate()
            .find(|(p, k)| k.is_some() && (out_names[*p] == *g || bare(&out_names[*p]) == bare(g)))
            .map(|(p, _)| p)
        {
            Some(p) => specs.push((p, true)),
            None => return (0..out_names.len()).map(|p| (p, true)).collect(),
        }
    }
    specs
}

// ───────────────────────── M3: 批 hash equi-JOIN ─────────────────────────

/// 分组键在组表里按存储形式存放 —— DATE 的天数、TIMESTAMP 的微秒都是裸
/// `Value::Integer`。输出时按键列的类型还原成各自的变体; 此前
/// `GROUP BY <date_col>` 的第一列是 `Integer(20454)` 而不是 `Date`（关闭
/// 向量化执行器时走的通用路径是对的，两种模式的结果因此不一致）。
fn restore_calendar_key(ct: Option<&ColumnType>, v: &Value) -> Value {
    match (ct, v) {
        (Some(ColumnType::Timestamp), Value::Integer(raw)) => {
            Value::Timestamp(crate::types::Timestamp::from_micros(*raw))
        }
        (Some(ColumnType::Date), Value::Integer(raw)) => {
            Value::Date(crate::types::Date::from_days(*raw as i32))
        }
        _ => v.clone(),
    }
}

/// 类型化 join 键 —— 与 `executor::join_hash_key` 同一规则（🔴 0.18.8, 此前是这里的
/// 一份拷贝: 浮点数按位形, `-0.0` 遇不到 `0.0`; 布尔值自成一类, 遇不到它等于的 1 / 0;
/// 2^53 之上的整数一律保全 64 位, 恰好是某个 f64 的也遇不到那个浮点数）: 恰好是某个
/// f64 的整数、浮点数、布尔值共用 Num 位形; 没有浮点数与它相等的整数保全 64 位; DATE
/// 列按天数自成一类 —— `d = n` 为假, 它不与 INT 列里的同一个数相遇。`ct` 是键列的类型:
/// DATE 列的值在 I64 布局里是天数。
#[derive(Hash, PartialEq, Eq, Debug)]
enum JKey {
    Num(u64),
    Int(u64),
    Day(i64),
    Text(std::sync::Arc<str>),
}

fn int_jkey(i: i64) -> JKey {
    match crate::types::int_as_float_bits(i) {
        Some(bits) => JKey::Num(bits),
        None => JKey::Int(i as u64),
    }
}

fn col_jkey(
    cv: &ColumnVector,
    i: usize,
    ct: Option<&ColumnType>,
    rule: crate::sql::semantics::JoinKeyRule,
) -> Option<JKey> {
    if cv.valid.is_null(i) {
        return None; // NULL 键永不匹配
    }
    let is_date = ct == Some(&ColumnType::Date);
    // 🔴 0.18.8: a text is read as a timestamp or a date when the other key
    // column is one (`=` does); one that does not read has no key here.
    let text_key = |t: &str| match rule {
        crate::sql::semantics::JoinKeyRule::TextAsStamp => {
            crate::types::Timestamp::parse_iso(t).map(|ts| int_jkey(ts.as_micros()))
        }
        crate::sql::semantics::JoinKeyRule::TextAsDay => {
            crate::types::Date::parse(t).map(|d| JKey::Day(d.days() as i64))
        }
        _ => Some(JKey::Text(std::sync::Arc::from(t))),
    };
    match &cv.data {
        ColData::I64(v) => Some(if is_date {
            JKey::Day(v[i])
        } else {
            int_jkey(v[i])
        }),
        ColData::F64(v) => Some(JKey::Num(crate::types::canonical_float_bits(v[i]))),
        ColData::Bool(bits) => Some(JKey::Num(crate::types::canonical_float_bits(
            ((bits[i / 64] >> (i % 64)) & 1) as f64,
        ))),
        ColData::Utf8(v) => text_key(&v[i]),
        ColData::Values(v) => match &v[i] {
            Value::Integer(x) => Some(if is_date { JKey::Day(*x) } else { int_jkey(*x) }),
            Value::Float(f) => Some(JKey::Num(crate::types::canonical_float_bits(*f))),
            Value::Text(t) => text_key(t.as_str()),
            Value::Bool(b) => Some(JKey::Num(crate::types::canonical_float_bits(
                *b as i64 as f64,
            ))),
            Value::Date(d) => Some(JKey::Day(d.days() as i64)),
            Value::Timestamp(t) => Some(int_jkey(t.as_micros())),
            _ => None,
        },
    }
}

pub struct VecJoinGbOutcome {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

/// 🚀 M3 批 hash equi-JOIN + GROUP BY（半连接聚合形态）:
/// `SELECT <探测侧键/聚合> FROM a JOIN b ON a.k = b.k [WHERE 单表谓词]
/// [GROUP BY 探测侧键]`。
///
/// 小侧 build (HashMap<JKey, 匹配数>)、大侧 probe — 探测行命中后**直接折叠
/// 进组累加器**, 不物化 joined 行 (旧路径每 joined 行一次 Vec<Value> clone —
/// JOIN+GROUP BY @100K 16.7ms 的主成本)。SELECT 引用 build 侧非键列 /
/// HAVING / 非 INNER → decline。
/// The output name of a SELECT column item: its alias, else the bare column
/// name (a JOIN names a column without its table prefix, as the row paths do).
fn out_name(sc: &SelectColumn, bare: &str) -> String {
    match sc {
        SelectColumn::ColumnWithAlias(_, alias) => alias.clone(),
        _ => bare.to_string(),
    }
}

#[allow(clippy::too_many_lines)]
/// The rows of one segment a fold runs over: the visible rows of the snapshot
/// (`live` — `None` when the whole segment is visible), narrowed by the
/// side's predicate. Same four cases as the single-table folds.
fn visible_pred_rows(
    live: Option<Vec<u32>>,
    pred: Option<&VecPred>,
    batch: &ColumnBatch,
    n: usize,
) -> Vec<u32> {
    match (live, pred) {
        (None, None) => (0..n as u32).collect(),
        (Some(rows), None) => rows,
        (None, Some(p)) => {
            let mut chain: Vec<&VecPredLeaf> = Vec::new();
            if p.as_and_chain(&mut chain) {
                let mut sel = Vec::with_capacity(n);
                for i in 0..n {
                    let mut pass = true;
                    for l in &chain {
                        if leaf_tv_leaf(&batch.cols, l, i) != TV::True {
                            pass = false;
                            break;
                        }
                    }
                    if pass {
                        sel.push(i as u32);
                    }
                }
                sel
            } else {
                p.eval_sel(batch).into_inner()
            }
        }
        (Some(rows), Some(p)) => {
            let mut chain: Vec<&VecPredLeaf> = Vec::new();
            if p.as_and_chain(&mut chain) {
                rows.into_iter()
                    .filter(|&r| {
                        chain
                            .iter()
                            .all(|l| leaf_tv_leaf(&batch.cols, l, r as usize) == TV::True)
                    })
                    .collect()
            } else {
                let set: std::collections::HashSet<u32> = p.eval_sel(batch).iter().collect();
                rows.into_iter().filter(|r| set.contains(r)).collect()
            }
        }
    }
}

// ───────────────────────── M7: 批 DISTINCT ─────────────────────────

pub struct VecDistinctOutcome {
    /// The distinct rows, in the order a scan by row id first meets them.
    pub rows: Vec<Vec<Value>>,
}

/// `SELECT DISTINCT c[, …] FROM t [WHERE 简单谓词]` — the distinct rows of
/// plain columns, read off the column batches (one column: a typed set keyed
/// by the number, no row materialized, nothing allocated per row; several:
/// one `Vec<Value>` per row). The order is the one the scan-based path gave:
/// by the row id each row first appears at.
///
/// 收编条件：ColSegmentStore 表、单表、SELECT 列表全是普通列、没有 GROUP BY /
/// HAVING / ORDER BY / LIMIT / OFFSET / LATEST BY、列不是 Tensor / Spatial。
/// 返回 None → 原路径。
///
/// 🔴 0.18.9: inside a transaction the statement runs on the same kernel
/// with the transaction's writes on top ([`VecTxnOverlay`]): the stored rows
/// it deleted or updated are cut out of the segments, the rows it inserted
/// and the new versions go into the sets under their own row ids — the order
/// is the one the row path gave (1M rows: `SELECT DISTINCT g` 740 → 3 ms).
pub fn try_vec_distinct(
    store: &ColSegmentStore,
    schema: &TableSchema,
    stmt: &SelectStmt,
    overlay: Option<&VecTxnOverlay>,
) -> Result<Option<VecDistinctOutcome>> {
    crate::trace_plan!("vec", "entry: M7 DISTINCT column pushdown");
    if !vec_enabled()
        || (crate::sql::executor::QueryExecutor::is_in_transaction_tls() && overlay.is_none())
    {
        return Ok(None);
    }
    if !stmt.distinct
        || stmt.group_by.is_some()
        || stmt.having.is_some()
        || stmt.order_by.is_some()
        || stmt.limit.is_some()
        || stmt.offset.is_some()
        || stmt.latest_by.is_some()
    {
        return Ok(None);
    }
    let mut out_cols: Vec<usize> = Vec::new();
    for sc in &stmt.columns {
        let (SelectColumn::Column(c) | SelectColumn::ColumnWithAlias(c, _)) = sc else {
            return Ok(None);
        };
        let bare = c.rsplit('.').next().unwrap_or(c);
        let Some(col) = schema
            .get_column_position(c)
            .or_else(|| schema.get_column_position(bare))
        else {
            return Ok(None);
        };
        out_cols.push(col);
    }
    if out_cols.is_empty() {
        return Ok(None);
    }
    let mut pred = match &stmt.where_clause {
        Some(w) => match VecPred::compile(w, schema) {
            Some(p) => Some(p),
            None => return Ok(None),
        },
        None => None,
    };
    let cts = schema.col_types();
    // the batch loads the predicate's columns and the output's
    let mut needed: Vec<usize> = Vec::new();
    if let Some(p) = &pred {
        collect_pred_cols(p, &mut needed);
    }
    needed.extend_from_slice(&out_cols);
    needed.sort_unstable();
    needed.dedup();
    if needed.iter().any(|&c| {
        matches!(
            cts.get(c),
            Some(ColumnType::Tensor(_) | ColumnType::Spatial)
        )
    }) {
        return Ok(None);
    }
    if let Some(p) = pred.as_mut() {
        remap_pred(p, &needed);
    }
    let out_idx: Vec<usize> = out_cols
        .iter()
        .map(|c| needed.iter().position(|&x| x == *c).unwrap_or(0))
        .collect();
    let out_types: Vec<ColumnType> = out_cols.iter().map(|c| cts[*c].clone()).collect();

    let _ = store.flush_buffer();
    let segments = store.segments_snapshot();
    // 🔴 0.18.9: the visible rows of each segment, as on M1 — a deleted or
    // updated row leaves the path on its batch shape.
    let Some(mut live) = store.visible_rows_per_segment(&segments) else {
        return Ok(None);
    };
    if let Some(ov) = overlay {
        exclude_rows(&segments, &mut live, &ov.excluded);
    }
    // the overlay's rows as one more batch over the same columns (`None` —
    // a row is not of its columns' types — and the statement takes the row path)
    let ov_batch = match overlay {
        Some(ov) if !ov.added.is_empty() => {
            let Some(b) = overlay_batch(ov, &needed, cts) else {
                return Ok(None);
            };
            Some(b)
        }
        _ => None,
    };
    if let Some(b) = &ov_batch {
        if out_idx.len() == 1 && matches!(b.cols[out_idx[0]].data, ColData::Values(_)) {
            return Ok(None);
        }
    }

    // one column: value → the smallest row id it was met at
    type Fx = std::hash::BuildHasherDefault<crate::storage::lsm::columnar::FxHasher>;
    let mut by_num: std::collections::HashMap<i64, u64, Fx> = std::collections::HashMap::default();
    let mut by_val: std::collections::HashMap<Value, u64, Fx> =
        std::collections::HashMap::default();
    // NULL among the numbers of the single column: the row id it first appears at
    let mut null_rid: Option<u64> = None;
    // several columns: the row → its smallest row id
    let mut by_row: std::collections::HashMap<Vec<Value>, u64, Fx> =
        std::collections::HashMap::default();
    let single = out_idx.len() == 1;
    for (sidx, seg) in segments.iter().enumerate() {
        let n = seg.row_count;
        if n == 0 {
            continue;
        }
        if seg.sst.load_full_keys().is_err() {
            return Ok(None); // the row ids of this segment cannot be read
        }
        let mut cols: Vec<std::sync::Arc<ColumnVector>> = Vec::with_capacity(needed.len());
        for &c in &needed {
            let Some(cv) = seg.read_column_batch(c, &cts[c]) else {
                return Ok(None);
            };
            cols.push(cv);
        }
        let batch = ColumnBatch::new_shared(cols);
        let o0 = out_idx[0];
        let keys = &seg.sst.row_map;
        // 🔴 a column laid out as values (Tensor / Spatial slipped past the
        // type filter through the predicate's columns) is not this path's
        if single && matches!(batch.cols[o0].data, ColData::Values(_)) {
            return Ok(None);
        }
        // which rows of the segment take part
        let mut all: Vec<u32> = Vec::new();
        let rows: Option<Vec<u32>> = match (live[sidx].take(), pred.as_ref()) {
            // the whole segment, visible and unfiltered: no row list at all
            (None, None) => None,
            (live, pred) => Some(visible_pred_rows(live, pred, &batch, n)),
        };
        if rows.as_ref().is_some_and(Vec::is_empty) {
            continue;
        }
        if single {
            let cv = &batch.cols[o0];
            let num = match &cv.data {
                ColData::I64(v) => Some(v),
                _ => None,
            };
            let mut one = |i: usize| {
                let rid = keys.key(i) & 0xFFFF_FFFF;
                if cv.valid.is_null(i) {
                    // NULL is a value of the set, once
                    null_rid = Some(null_rid.map_or(rid, |m| m.min(rid)));
                    return;
                }
                match num {
                    // the column's numbers: one typed set, nothing allocated
                    Some(v) => {
                        by_num
                            .entry(v[i])
                            .and_modify(|m| *m = (*m).min(rid))
                            .or_insert(rid);
                    }
                    None => {
                        by_val
                            .entry(cv.get(i))
                            .and_modify(|m| *m = (*m).min(rid))
                            .or_insert(rid);
                    }
                }
            };
            match &rows {
                None => (0..n).for_each(&mut one),
                Some(rows) => rows.iter().for_each(|&r| one(r as usize)),
            }
            continue;
        }
        all.extend(rows.into_iter().flatten());
        let mut many = |i: usize| {
            let rid = keys.key(i) & 0xFFFF_FFFF;
            let key: Vec<Value> = out_idx.iter().map(|&c| batch.cols[c].get(i)).collect();
            by_row
                .entry(key)
                .and_modify(|m| *m = (*m).min(rid))
                .or_insert(rid);
        };
        if all.is_empty() {
            (0..n).for_each(&mut many);
        } else {
            all.iter().for_each(|&r| many(r as usize));
        }
    }
    // the overlay's rows, each under its own row id (the stored version of
    // an updated row is already cut out, so the id is free)
    if let Some(batch) = ov_batch {
        let ov = overlay.expect("ov_batch is only built for an overlay");
        let o0 = out_idx[0];
        for i in 0..ov.added.len() {
            if !overlay_row_passes(pred.as_ref(), &batch, i) {
                continue;
            }
            let rid = ov.added_rids[i];
            if single {
                let cv = &batch.cols[o0];
                if cv.valid.is_null(i) {
                    null_rid = Some(null_rid.map_or(rid, |m| m.min(rid)));
                } else {
                    by_val
                        .entry(cv.get(i))
                        .and_modify(|m| *m = (*m).min(rid))
                        .or_insert(rid);
                }
            } else {
                let key: Vec<Value> = out_idx.iter().map(|&c| batch.cols[c].get(i)).collect();
                by_row
                    .entry(key)
                    .and_modify(|m| *m = (*m).min(rid))
                    .or_insert(rid);
            }
        }
    }
    let restore = |mut row: Vec<Value>| {
        for (v, ct) in row.iter_mut().zip(out_types.iter()) {
            *v = restore_calendar_key(Some(ct), v);
        }
        row
    };
    let mut placed: Vec<(u64, Vec<Value>)> = Vec::new();
    if single {
        if !by_num.is_empty() && !by_val.is_empty() {
            // the column is laid out as numbers in one segment and as values
            // in another: one value-keyed set, as a single scan would see it
            let moved = std::mem::take(&mut by_num);
            for (x, rid) in moved {
                by_val
                    .entry(Value::Integer(x))
                    .and_modify(|m| *m = (*m).min(rid))
                    .or_insert(rid);
            }
        }
        placed.extend(
            by_num
                .into_iter()
                .map(|(x, rid)| (rid, vec![Value::Integer(x)])),
        );
        placed.extend(by_val.into_iter().map(|(v, rid)| (rid, vec![v])));
        if let Some(rid) = null_rid {
            placed.push((rid, vec![Value::Null]));
        }
    } else {
        placed.extend(by_row.into_iter().map(|(v, rid)| (rid, v)));
    }
    placed.sort_unstable_by_key(|(rid, _)| *rid);
    let rows = placed.into_iter().map(|(_, v)| restore(v)).collect();
    Ok(Some(VecDistinctOutcome { rows }))
}

pub fn try_vec_equi_join_gb(
    build: (&Arc<ColSegmentStore>, &TableSchema, &str), // (store, schema, alias)
    probe: (&Arc<ColSegmentStore>, &TableSchema, &str),
    build_key_col: usize,
    probe_key_col: usize,
    stmt: &SelectStmt,
) -> Result<Option<VecJoinGbOutcome>> {
    crate::trace_plan!("vec", "entry: M3 equi-join + GROUP BY");
    use std::collections::HashMap;
    if !vec_enabled() || crate::sql::executor::QueryExecutor::is_in_transaction_tls() {
        return Ok(None);
    }
    if stmt.having.is_some() || stmt.distinct || stmt.latest_by.is_some() {
        return Ok(None);
    }
    let (bstore, bschema, balias) = build;
    let (pstore, pschema, palias) = probe;
    let Some(group_items) = stmt.group_by.as_ref() else {
        return Ok(None);
    };
    if group_items.is_empty() || group_items.len() > 2 {
        return Ok(None);
    }

    // ── SELECT 解析: 键 (探测侧 KeyExpr) + 聚合 ──
    enum Out {
        Key(usize),
        /// build 侧组键 (维度表列, 如 GROUP BY s.zone) — 值来自 build 表,
        /// 输出时即组键本身 (单键)。
        BKey,
        Agg(usize),
    }
    let mut key_exprs: Vec<KeyExpr> = Vec::new();
    // build 侧组键列 (schema 位); 仅支持单 build 键、且不能与探测键混用。
    let mut bgroup_col: Option<usize> = None;
    let mut out_names: Vec<String> = Vec::new();
    let mut out_cols: Vec<Out> = Vec::new();
    let mut agg_specs: Vec<VecAggSpec> = Vec::new();
    for sc in &stmt.columns {
        match sc {
            SelectColumn::QualifiedStar(_) => return Ok(None),
            SelectColumn::Star => return Ok(None),
            SelectColumn::Column(c) | SelectColumn::ColumnWithAlias(c, _) => {
                // 🔑 探测侧普通列作组键 (bench 形状: SELECT e.device, COUNT(*)) —
                // 剥探测别名后在探测 schema 解析; 必须匹配某 GROUP BY 项。
                let bare = c.rsplit('.').next().unwrap_or(c);
                let matched = group_items
                    .iter()
                    .any(|g| g.rsplit('.').next().unwrap_or(g) == bare || g == c);
                if !matched || key_exprs.len() + 1 > group_items.len() {
                    return Ok(None);
                }
                // 🔑 带表前缀且非探测侧别名时禁止回退探测 bare 名 —
                // `departments.name` 曾错解析到探测表 employees.name
                // (员工名当了组键, test_join_aggregate 多出组)。
                let probe_res = resolve_col_alias(c, pschema, Some(palias)).or_else(|| {
                    if c.contains('.') {
                        None
                    } else {
                        pschema.get_column_position(bare)
                    }
                });
                match probe_res {
                    Some(pos) => {
                        // 🔴 0.18.8: a probe-side key next to a build-side one.
                        // The fold groups by the build value alone and answers
                        // both output columns with it — `SELECT a.v, b.w,
                        // COUNT(*) … GROUP BY a.v, b.w` gave one row `x, x, 4`.
                        // Only the guard for the other order existed. Decline:
                        // the row path joins first and groups the joined rows.
                        if bgroup_col.is_some() {
                            return Ok(None);
                        }
                        // JOIN 的约定: 列按列名输出、不带表前缀（同逐行路径）
                        // 🔴 0.18.9: under its alias when it has one — `SELECT
                        // a.f AS c0, SUM(a.h) AS c26 … GROUP BY a.f` came back
                        // as `f, c26`.
                        out_names.push(out_name(sc, bare));
                        out_cols.push(Out::Key(key_exprs.len()));
                        key_exprs.push(KeyExpr::Col(pos));
                    }
                    None => {
                        // 🔑 build 侧组键 (维度表列): GROUP BY s.zone 形状。
                        // 解析到 build schema; 仅单键且无探测键混用时支持
                        // (混用键需要物化 joined 行, 超出半连接折叠模型)。
                        let Some(bpos) = resolve_col_alias(c, bschema, Some(balias))
                            .or_else(|| bschema.get_column_position(bare))
                        else {
                            return Ok(None);
                        };
                        if bgroup_col.is_some() || !key_exprs.is_empty() {
                            return Ok(None);
                        }
                        bgroup_col = Some(bpos);
                        out_names.push(out_name(sc, bare));
                        out_cols.push(Out::BKey);
                    }
                }
            }
            SelectColumn::Expr(expr, alias) => {
                if let Some((func, arg)) = parse_simple_agg(expr) {
                    // 聚合参数必须是探测侧列
                    let col = match arg {
                        Some(Expr::Column(c)) => {
                            let bare = c.rsplit('.').next().unwrap_or(c);
                            match resolve_col_alias(c, pschema, Some(palias)).or_else(|| {
                                // 🔑 带前缀且非探测侧 → build 列, 本路径不支
                                // 持 build 侧聚合 → decline (不得错读探测表
                                // 同名列)。
                                if c.contains('.') {
                                    None
                                } else {
                                    pschema.get_column_position(bare)
                                }
                            }) {
                                Some(p) => Some(p),
                                None => return Ok(None),
                            }
                        }
                        Some(_) => return Ok(None),
                        None => None,
                    };
                    out_names.push(alias.clone().unwrap_or_else(|| {
                        crate::sql::executor::QueryExecutor::expr_to_column_name(expr)
                    }));
                    out_cols.push(Out::Agg(agg_specs.len()));
                    agg_specs.push(VecAggSpec {
                        func,
                        col: col.filter(|_| !matches!(func, VecAggFunc::CountStar)),
                        ts: col.is_some_and(|c| {
                            matches!(pschema.col_types().get(c), Some(ColumnType::Timestamp))
                        }),
                        date: col.is_some_and(|c| {
                            matches!(pschema.col_types().get(c), Some(ColumnType::Date))
                        }),
                    });
                } else {
                    let name = alias.clone().unwrap_or_else(|| {
                        crate::sql::executor::QueryExecutor::expr_to_column_name(expr)
                    });
                    let canonical = crate::sql::executor::QueryExecutor::expr_to_column_name(expr);
                    let matched = group_items.iter().any(|g| g == &name || g == &canonical);
                    if !matched || key_exprs.len() + 1 > group_items.len() {
                        return Ok(None);
                    }
                    // KeyExpr 按**探测侧 schema 位置**编译 (剥探测别名)
                    let stripped = strip_alias(expr, palias);
                    let Some(ke) = KeyExpr::compile(&stripped, pschema) else {
                        return Ok(None);
                    };
                    // 🔴 0.18.8: the output name as on every other path — an
                    // unaliased GROUP BY key by its SQL text (see
                    // `try_vec_group_by`).
                    out_names.push(name);
                    out_cols.push(Out::Key(key_exprs.len()));
                    key_exprs.push(ke);
                }
            }
        }
    }
    let n_keys = key_exprs.len() + usize::from(bgroup_col.is_some());
    if n_keys == 0 || agg_specs.is_empty() || n_keys != group_items.len() {
        return Ok(None);
    }

    // ── WHERE 按表侧拆分 (AND 链叶全部可按别名归类) ──
    let mut bpred = None;
    let mut ppred = None;
    if let Some(w) = &stmt.where_clause {
        match split_where_by_alias(w, balias, palias) {
            Some((be, pe)) => {
                // 🔴 0.18.9: a side's predicate the compiler does not know — an
                // `IN (…)`, a `LIKE`, a function — is not "no predicate". It
                // was left out without a word: `… FROM a JOIN b ON … WHERE b.w
                // IN (5, 3) GROUP BY a.h` answered with every group of the
                // unfiltered join. The statement goes to the row path.
                if let Some(e) = be {
                    bpred = VecPred::compile_with_alias(&e, bschema, Some(balias));
                    if bpred.is_none() {
                        return Ok(None);
                    }
                }
                if let Some(e) = pe {
                    ppred = VecPred::compile_with_alias(&e, pschema, Some(palias));
                    if ppred.is_none() {
                        return Ok(None);
                    }
                }
            }
            None => return Ok(None),
        }
    }

    // ── 需要的列 ──
    let bcts = bschema.col_types();
    let pcts = pschema.col_types();
    // 🔴 0.18.8: `col_jkey` keys the numeric, text and boolean column layouts.
    // A BLOB key column gave no key for any row — the build side stayed empty
    // and `… JOIN … ON a.bl = b.bl GROUP BY a.s` answered with no row. A DATE
    // on one side and a TIMESTAMP on the other compare by the day of the
    // timestamp, which one number per column cannot express. Both decline:
    // the row path joins first and groups the joined rows.
    let keyed = |ct: Option<&ColumnType>| {
        matches!(
            ct,
            Some(
                ColumnType::Integer
                    | ColumnType::Float
                    | ColumnType::Text
                    | ColumnType::Boolean
                    | ColumnType::Timestamp
                    | ColumnType::Date
            )
        )
    };
    let (bct, pct) = (bcts.get(build_key_col), pcts.get(probe_key_col));
    // 🔴 0.18.8: how the two key columns compare (`semantics::JoinKeyRule`):
    // a text is read as a timestamp or a date next to one. A DATE next to a
    // TIMESTAMP compares by the day of the timestamp, which one number per
    // column cannot say: that declines.
    let key_rule = crate::sql::semantics::JoinKeyRule::of_columns(bct, pct);
    if !keyed(bct) || !keyed(pct) || key_rule == crate::sql::semantics::JoinKeyRule::StampByDay {
        return Ok(None);
    }
    let mut bneeded: Vec<usize> = vec![build_key_col];
    if let Some(p) = &bpred {
        collect_pred_cols(p, &mut bneeded);
    }
    if let Some(gc) = bgroup_col {
        bneeded.push(gc);
    }
    bneeded.sort_unstable();
    bneeded.dedup();
    let mut pneeded: Vec<usize> = vec![probe_key_col];
    if let Some(p) = &ppred {
        collect_pred_cols(p, &mut pneeded);
    }
    for ke in &key_exprs {
        ke.collect_cols(&mut pneeded);
    }
    for sp in &agg_specs {
        if let Some(c) = sp.col {
            pneeded.push(c);
        }
    }
    pneeded.sort_unstable();
    pneeded.dedup();
    if bneeded.iter().chain(pneeded.iter()).any(|&c| {
        matches!(
            bcts.get(c),
            Some(ColumnType::Tensor(_) | ColumnType::Spatial)
        )
    }) || pneeded.iter().any(|&c| {
        matches!(
            pcts.get(c),
            Some(ColumnType::Tensor(_) | ColumnType::Spatial)
        )
    }) {
        return Ok(None);
    }
    if let Some(p) = bpred.as_mut() {
        remap_pred(p, &bneeded);
    }
    if let Some(p) = ppred.as_mut() {
        remap_pred(p, &pneeded);
    }
    for sp in agg_specs.iter_mut() {
        if let Some(c) = sp.col.as_mut() {
            if let Some(i) = pneeded.iter().position(|&x| x == *c) {
                *c = i;
            }
        }
    }
    let key_remap = |c: usize| -> usize { pneeded.iter().position(|&x| x == c).unwrap_or(0) };

    // 🔴 0.18.9: 同 M1/M2 —— 每段的可见行按快照里的版本算
    // (`visible_rows_per_segment`)。此前任一侧含墓碑、或由多段组成就整体
    // decline: 删掉一行之后 `… JOIN … GROUP BY` 从批路径跌到逐行路径, 直到
    // 下一次全量合并。键读不出来的表照旧 decline。
    let _ = bstore.flush_buffer();
    let bsegs = bstore.segments_snapshot();
    let Some(mut blive) = bstore.visible_rows_per_segment(&bsegs) else {
        return Ok(None);
    };
    let _ = pstore.flush_buffer();
    let psegs = pstore.segments_snapshot();
    let Some(mut plive) = pstore.visible_rows_per_segment(&psegs) else {
        return Ok(None);
    };

    // ── build 侧: 扫描 + 过滤 + HashMap<JKey, (匹配数, 组值)> ──
    // 组值: build 侧组键列的值 (维度表属性)。同 join 键的多行必须同组值,
    // 否则半连接折叠无法把 probe 行归到唯一组 → decline (PK 维度表不会触发)。
    let mut table: HashMap<JKey, (u64, Option<Value>)> = HashMap::new();
    let bg_idx: Option<usize> = bgroup_col.and_then(|gc| bneeded.iter().position(|&x| x == gc));
    for (sidx, seg) in bsegs.iter().enumerate() {
        let n = seg.row_count;
        if n == 0 {
            continue;
        }
        let mut cols: Vec<std::sync::Arc<ColumnVector>> = Vec::with_capacity(bneeded.len());
        for &c in &bneeded {
            let Some(cv) = seg.read_column_batch(c, &bcts[c]) else {
                return Ok(None);
            };
            cols.push(cv);
        }
        let batch = ColumnBatch::new_shared(cols);
        let bkey_idx = bneeded
            .iter()
            .position(|&x| x == build_key_col)
            .unwrap_or(0);
        let rows: Vec<u32> = visible_pred_rows(blive[sidx].take(), bpred.as_ref(), &batch, n);
        for r in rows {
            let i = r as usize;
            if let Some(k) = col_jkey(&batch.cols[bkey_idx], i, bct, key_rule) {
                let gval: Option<Value> = match bg_idx {
                    Some(gi) => Some(batch.cols[gi].get(i)),
                    None => None,
                };
                let e = table.entry(k).or_insert((0, gval.clone()));
                e.0 += 1;
                if e.1 != gval {
                    // 同 join 键跨组值 — 折叠模型不成立
                    return Ok(None);
                }
            }
        }
    }

    // ── probe 侧: 扫描 + 过滤 + 命中直接折叠 ──
    let pkey_idx = pneeded
        .iter()
        .position(|&x| x == probe_key_col)
        .unwrap_or(0);
    // 🔑 组键==join 键列 → JKey 组 (每行一次 hash); 单键 → Value 组;
    // 多键 → Vec<Value> 组。
    let group_is_join_key = key_exprs.len() == 1
        && matches!(&key_exprs[0], KeyExpr::Col(c) if key_remap(*c) == pkey_idx);
    let mut groups_j: HashMap<JKey, (Option<Value>, Vec<VecAcc>)> = HashMap::new();
    let mut groups_1: std::collections::HashMap<Value, Vec<VecAcc>> =
        std::collections::HashMap::new();
    let mut groups_v: HashMap<Vec<Value>, Vec<VecAcc>> = HashMap::new();
    let single_key = key_exprs.len() == 1;
    for (sidx, seg) in psegs.iter().enumerate() {
        let n = seg.row_count;
        if n == 0 {
            continue;
        }
        let mut cols: Vec<std::sync::Arc<ColumnVector>> = Vec::with_capacity(pneeded.len());
        for &c in &pneeded {
            let Some(cv) = seg.read_column_batch(c, &pcts[c]) else {
                return Ok(None);
            };
            cols.push(cv);
        }
        let batch = ColumnBatch::new_shared(cols);
        let rows: Vec<u32> = visible_pred_rows(plive[sidx].take(), ppred.as_ref(), &batch, n);
        #[cfg(feature = "rayon")]
        if rows.len() >= PARALLEL_MORSEL_MIN_ROWS {
            use rayon::prelude::*;
            // 🔑 M5 morsel 并行: probe 行按 chunk 分线程, 各自 partial 组表,
            // 主线程合并。build 表 (table) 共享只读; 列批 Arc 零拷贝。
            let nchunks = par_chunk_count(rows.len());
            let chunk_len = rows.len().div_ceil(nchunks).max(1);
            let partials: Vec<(
                HashMap<JKey, (Option<Value>, Vec<VecAcc>)>,
                std::collections::HashMap<Value, Vec<VecAcc>>,
                HashMap<Vec<Value>, Vec<VecAcc>>,
                bool,
            )> = rows
                .par_chunks(chunk_len)
                .map(|chunk| {
                    let mut gj: HashMap<JKey, (Option<Value>, Vec<VecAcc>)> = HashMap::new();
                    let mut g1: std::collections::HashMap<Value, Vec<VecAcc>> =
                        std::collections::HashMap::new();
                    let mut gv: HashMap<Vec<Value>, Vec<VecAcc>> = HashMap::new();
                    let mut ok = true;
                    for &r in chunk {
                        let i = r as usize;
                        let k = col_jkey(&batch.cols[pkey_idx], i, pct, key_rule);
                        let (matches, bgrp) = match &k {
                            Some(k) => match table.get(k) {
                                Some((m, g)) => (*m, g.clone()),
                                None => (0, None),
                            },
                            None => (0, None),
                        };
                        if matches == 0 {
                            continue;
                        }
                        if bgroup_col.is_some() {
                            let gval = bgrp.unwrap_or(Value::Null);
                            let accs = g1.entry(gval).or_insert_with(|| {
                                agg_specs.iter().map(|_| VecAcc::default()).collect()
                            });
                            for _ in 0..matches {
                                fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                            }
                            continue;
                        }
                        if group_is_join_key {
                            let e = gj.entry(k.unwrap()).or_insert_with(|| {
                                (
                                    key_exprs[0].eval(&batch, i, &key_remap),
                                    agg_specs
                                        .iter()
                                        .map(|_| VecAcc::default())
                                        .collect::<Vec<_>>(),
                                )
                            });
                            for _ in 0..matches {
                                fold_row(&mut (e.1)[..], &agg_specs, &batch.cols, i);
                            }
                            continue;
                        }
                        if single_key {
                            if let Some(kv) = key_exprs[0].eval_i64(&batch, i, &key_remap) {
                                let accs = g1.entry(Value::Integer(kv)).or_insert_with(|| {
                                    agg_specs.iter().map(|_| VecAcc::default()).collect()
                                });
                                for _ in 0..matches {
                                    fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                                }
                                continue;
                            }
                            if let Some(kv) = key_exprs[0].eval(&batch, i, &key_remap) {
                                let accs = g1.entry(kv).or_insert_with(|| {
                                    agg_specs.iter().map(|_| VecAcc::default()).collect()
                                });
                                for _ in 0..matches {
                                    fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                                }
                                continue;
                            }
                            ok = false;
                            break;
                        }
                        let mut key = Vec::with_capacity(key_exprs.len());
                        let mut key_ok = true;
                        for ke in &key_exprs {
                            match ke.eval(&batch, i, &key_remap) {
                                Some(v) => key.push(v),
                                None => {
                                    key_ok = false;
                                    break;
                                }
                            }
                        }
                        if !key_ok {
                            ok = false;
                            break;
                        }
                        let accs = gv.entry(key).or_insert_with(|| {
                            agg_specs.iter().map(|_| VecAcc::default()).collect()
                        });
                        for _ in 0..matches {
                            fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                        }
                    }
                    (gj, g1, gv, ok)
                })
                .collect();
            if partials.iter().any(|(_, _, _, ok)| !ok) {
                return Ok(None);
            }
            for (gj, g1, gv, _) in partials {
                for (k, (disp, src)) in gj {
                    let e = groups_j
                        .entry(k)
                        .or_insert_with(|| (disp, vec![VecAcc::default(); src.len()]));
                    for (d, s) in (e.1).iter_mut().zip(src.iter()) {
                        d.merge(s);
                    }
                }
                for (k, src) in g1 {
                    let e = groups_1
                        .entry(k)
                        .or_insert_with(|| vec![VecAcc::default(); src.len()]);
                    for (d, s) in e.iter_mut().zip(src.iter()) {
                        d.merge(s);
                    }
                }
                for (k, src) in gv {
                    let e = groups_v
                        .entry(k)
                        .or_insert_with(|| vec![VecAcc::default(); src.len()]);
                    for (d, s) in e.iter_mut().zip(src.iter()) {
                        d.merge(s);
                    }
                }
            }
            continue;
        }
        for r in rows {
            let i = r as usize;
            let k = col_jkey(&batch.cols[pkey_idx], i, pct, key_rule);
            let (matches, bgrp) = match &k {
                Some(k) => match table.get(k) {
                    Some((m, g)) => (*m, g.clone()),
                    None => (0, None),
                },
                None => (0, None),
            };
            if matches == 0 {
                continue;
            }
            // 🔑 build 侧组键: 组 = 命中 build 行的组值 (单键 Value 组)。
            // build 行组值为 NULL → 归入 NULL 组 (SQL GROUP BY 语义, 不丢弃)。
            if bgroup_col.is_some() {
                let gv = bgrp.unwrap_or(Value::Null);
                let accs = groups_1
                    .entry(gv)
                    .or_insert_with(|| agg_specs.iter().map(|_| VecAcc::default()).collect());
                for _ in 0..matches {
                    fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                }
                continue;
            }
            // 🔑 组键 == join 键列 (bench 形状: SELECT e.device … ON e.device):
            // 直接以 JKey 为组标识 — 每行只做这一次字符串 hash
            // (分别对 join 键和组键各 hash 一次曾比旧路径还慢)。
            if group_is_join_key {
                let e = groups_j.entry(k.unwrap()).or_insert_with(|| {
                    (
                        key_exprs[0].eval(&batch, i, &key_remap),
                        agg_specs
                            .iter()
                            .map(|_| VecAcc::default())
                            .collect::<Vec<_>>(),
                    )
                });
                for _ in 0..matches {
                    fold_row(&mut (e.1)[..], &agg_specs, &batch.cols, i);
                }
                continue;
            }
            if single_key {
                if let Some(kv) = key_exprs[0].eval_i64(&batch, i, &key_remap) {
                    let accs = groups_1
                        .entry(Value::Integer(kv))
                        .or_insert_with(|| agg_specs.iter().map(|_| VecAcc::default()).collect());
                    for _ in 0..matches {
                        fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                    }
                    continue;
                }
                if let Some(kv) = key_exprs[0].eval(&batch, i, &key_remap) {
                    let accs = groups_1
                        .entry(kv)
                        .or_insert_with(|| agg_specs.iter().map(|_| VecAcc::default()).collect());
                    for _ in 0..matches {
                        fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
                    }
                    continue;
                }
                return Ok(None);
            }
            let mut key = Vec::with_capacity(key_exprs.len());
            for ke in &key_exprs {
                match ke.eval(&batch, i, &key_remap) {
                    Some(v) => key.push(v),
                    None => return Ok(None),
                }
            }
            let accs = groups_v
                .entry(key)
                .or_insert_with(|| agg_specs.iter().map(|_| VecAcc::default()).collect());
            for _ in 0..matches {
                fold_row(&mut accs[..], &agg_specs, &batch.cols, i);
            }
        }
    }

    // ── 输出 (与 M2 相同: 双表合并 + ORDER BY + LIMIT) ──
    // 🔴 DATE / TIMESTAMP 键在组表里是裸整数 —— 输出前按键列的类型还原
    // （探测侧键按探测 schema，build 侧组键按 build schema）。
    let probe_key_types: Vec<Option<ColumnType>> = key_exprs
        .iter()
        .map(|ke| match ke {
            KeyExpr::Col(pos) => pschema.col_types().get(*pos).cloned(),
            _ => None,
        })
        .collect();
    let build_key_type: Option<ColumnType> =
        bgroup_col.and_then(|p| bschema.col_types().get(p).cloned());
    let mut merged: Vec<(Vec<Value>, Vec<VecAcc>)> = groups_v.into_iter().collect();
    for (k, accs) in groups_1 {
        merged.push((vec![k], accs));
    }
    for (_k, (disp, accs)) in groups_j {
        if let Some(d) = disp {
            merged.push((vec![d], accs));
        }
    }
    let mut rows: Vec<Vec<Value>> = merged
        .into_iter()
        .map(|(keys, accs)| {
            out_cols
                .iter()
                .map(|c| match c {
                    Out::Key(i) => restore_calendar_key(probe_key_types[*i].as_ref(), &keys[*i]),
                    // build 侧组键: 单键 — 组键即 merged key 本身
                    Out::BKey => restore_calendar_key(build_key_type.as_ref(), &keys[0]),
                    Out::Agg(i) => {
                        accs[*i].finalize(agg_specs[*i].func, agg_specs[*i].ts, agg_specs[*i].date)
                    }
                })
                .collect::<Vec<_>>()
        })
        .collect();
    // 没有 ORDER BY 时按分组键升序 (见 default_group_order) —— 必须排在下面的
    // OFFSET / LIMIT 之前; build 侧组键是第 key_exprs.len() 个键。
    let mut specs: Vec<(usize, bool)> = Vec::new();
    if let Some(ref ob) = stmt.order_by {
        for oe in ob {
            let hit = match &oe.expr {
                Expr::Literal(Value::Integer(nx)) if *nx >= 1 => {
                    Some((*nx as usize).wrapping_sub(1)).filter(|&p| p < out_names.len())
                }
                Expr::Column(cn) => {
                    let cn_bare = cn.rsplit('.').next().unwrap_or(cn);
                    let hits: Vec<usize> = out_names
                        .iter()
                        .enumerate()
                        .filter(|(_, nm)| {
                            nm.as_str() == cn.as_str()
                                || nm.rsplit('.').next().unwrap_or(nm) == cn_bare
                        })
                        .map(|(i, _)| i)
                        .collect();
                    if hits.len() == 1 {
                        Some(hits[0])
                    } else {
                        None
                    }
                }
                _ => None,
            };
            let Some(p) = hit else {
                return Ok(None);
            };
            specs.push((p, oe.asc));
        }
    } else {
        // build 侧组键排在探测侧键之后 (它是第 key_exprs.len() 个键)
        let key_at: Vec<Option<usize>> = out_cols
            .iter()
            .map(|c| match c {
                Out::Key(i) => Some(*i),
                Out::BKey => Some(key_exprs.len()),
                Out::Agg(_) => None,
            })
            .collect();
        specs = default_group_order(group_items, &key_at, &out_names);
    }
    if !specs.is_empty() {
        rows.sort_by(|a, b| {
            for &(i, asc) in &specs {
                let c = crate::storage::colbatch::colbatch_order_cmp(&a[i], &b[i]);
                if c != std::cmp::Ordering::Equal {
                    return if asc { c } else { c.reverse() };
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    let offset = stmt.offset.unwrap_or(0);
    if offset > 0 {
        rows.drain(..offset.min(rows.len()));
    }
    if let Some(l) = stmt.limit {
        rows.truncate(l);
    }
    Ok(Some(VecJoinGbOutcome {
        columns: out_names,
        rows,
    }))
}

/// WHERE 按表侧拆分: AND 链叶按列前缀 (alias) 归类到两侧; 叶引用裸名
/// (无前缀) 或跨侧 → None (整体 decline — 保守)。
fn split_where_by_alias(
    e: &Expr,
    balias: &str,
    palias: &str,
) -> Option<(Option<Expr>, Option<Expr>)> {
    fn leaves(e: &Expr, out: &mut Vec<Expr>) {
        if let Expr::BinaryOp {
            left,
            op: crate::sql::ast::BinaryOperator::And,
            right,
        } = e
        {
            leaves(left, out);
            leaves(right, out);
        } else {
            out.push(e.clone());
        }
    }
    let mut ls: Vec<Expr> = Vec::new();
    leaves(e, &mut ls);
    let mut bside: Vec<Expr> = Vec::new();
    let mut pside: Vec<Expr> = Vec::new();
    for leaf in ls {
        let mut cols: Vec<String> = Vec::new();
        if !crate::sql::executor::QueryExecutor::collect_column_names_strict(&leaf, &mut cols) {
            return None;
        }
        if cols.is_empty() {
            return None; // 纯常量叶 — 保守 decline
        }
        let all_b = cols
            .iter()
            .all(|c| c.split_once('.').map(|(p, _)| p == balias).unwrap_or(false));
        let all_p = cols
            .iter()
            .all(|c| c.split_once('.').map(|(p, _)| p == palias).unwrap_or(false));
        if all_b {
            bside.push(leaf);
        } else if all_p {
            pside.push(leaf);
        } else {
            return None; // 裸名/跨侧
        }
    }
    let join = |mut v: Vec<Expr>| -> Option<Expr> {
        if v.is_empty() {
            return None;
        }
        while v.len() > 1 {
            let r = v.pop().unwrap();
            let l = v.pop().unwrap();
            v.push(Expr::BinaryOp {
                left: Box::new(l),
                op: crate::sql::ast::BinaryOperator::And,
                right: Box::new(r),
            });
        }
        Some(v.pop().unwrap())
    };
    Some((join(bside), join(pside)))
}

/// 剥表达式中的 `<alias>.` 前缀 (KeyExpr 在探测侧 schema 上编译用)。
fn strip_alias(e: &Expr, alias: &str) -> Expr {
    match e {
        Expr::Column(c) => {
            if let Some((p, bare)) = c.split_once('.') {
                if p == alias {
                    return Expr::Column(bare.to_string());
                }
            }
            e.clone()
        }
        Expr::BinaryOp { left, op, right } => Expr::BinaryOp {
            left: Box::new(strip_alias(left, alias)),
            op: op.clone(),
            right: Box::new(strip_alias(right, alias)),
        },
        Expr::UnaryOp { op, expr } => Expr::UnaryOp {
            op: op.clone(),
            expr: Box::new(strip_alias(expr, alias)),
        },
        _ => e.clone(),
    }
}

// ═══════════════════════════════════════════════════════════════════════
// M4a: 批投影 — SELECT 纯列 [WHERE] [LIMIT/OFFSET] 的批输出边界
// ═══════════════════════════════════════════════════════════════════════

/// 批投影：列批直读（段缓存复用）→ 可见性/谓词 selection → 边界一次行拼装，
/// LIMIT/OFFSET 在拼装前生效（budget = offset+limit，跨段提前终止）。
/// 返回 None → 旧 scan_projected_filtered 路径原样回退。
///
/// 🔑 行序与 `scan_projected_filtered` 一致（分页依赖顺序一致）: **key 序**
/// （整数主键表即主键序）。单段表: 段内已按 key 排序，顺序走、取满 budget
/// 即停。多段表: 行位置由 [`ColSegmentStore::select_doc_order_positions`]
/// 先行选定（跨段按 key 归并、newest-wins、墓碑压制旧版本、取满即停），
/// 这里只装被选中行的批次，再按输出槽位拼回。
/// （0.18.3–0.18.5: 段 new→old 全量物化再按段位置排序 —— `LIMIT 10` 成了
/// 全扫描（30 万行 17×），且段位置序在 key 区间交错/行被更新时与重开、
/// 合并之后的顺序不同。）
pub fn try_vec_projection(
    store: &ColSegmentStore,
    schema: &TableSchema,
    select_cols: &[SelectColumn],
    where_clause: Option<&Expr>,
    limit: Option<usize>,
    offset: usize,
) -> Result<Option<Vec<Vec<Value>>>> {
    crate::trace_plan!("vec", "entry: M4 batch projection");
    if !vec_enabled() {
        return Ok(None);
    }
    // 🔑 事务 read-your-writes：段批看不到 write_set 未提交行 → decline。
    if crate::sql::executor::QueryExecutor::is_in_transaction_tls() {
        return Ok(None);
    }
    let cts = schema.col_types();

    let mut pred = match where_clause {
        Some(w) => match VecPred::compile(w, schema) {
            Some(p) => Some(p),
            None => return Ok(None),
        },
        None => None,
    };

    // 投影解析：仅纯列（含限定名 `t.col`）；单 Star → 全列；表达式列 decline。
    let mut proj: Vec<usize> = Vec::new();
    for sc in select_cols {
        match sc {
            SelectColumn::Star | SelectColumn::QualifiedStar(_) => {
                proj.extend(schema.visible_columns().map(|c| c.position))
            }
            SelectColumn::Column(n) | SelectColumn::ColumnWithAlias(n, _) => {
                let bare = if n.contains('.') {
                    n.rsplit('.').next().unwrap_or(n)
                } else {
                    n
                };
                match schema.get_column_position(bare) {
                    Some(p) => proj.push(p),
                    None => return Ok(None),
                }
            }
            SelectColumn::Expr(_, _) => return Ok(None),
        }
    }
    if proj.is_empty() {
        return Ok(None);
    }

    // needed = 谓词列 ∪ 投影列（批只装载这些）；Tensor/Spatial decline。
    let mut needed: Vec<usize> = Vec::new();
    if let Some(p) = &pred {
        collect_pred_cols(p, &mut needed);
    }
    needed.extend_from_slice(&proj);
    needed.sort_unstable();
    needed.dedup();
    if needed.iter().any(|&c| {
        matches!(
            cts.get(c),
            Some(ColumnType::Tensor(_) | ColumnType::Spatial)
        )
    }) {
        return Ok(None);
    }
    // 谓词叶列位 → 批内相对位（M1 教训：按 schema 位索引批列会越界）。
    if let Some(p) = pred.as_mut() {
        remap_pred(p, &needed);
    }
    // 投影列的批内位 + Timestamp 语义标记（I64 批需包装回 Value::Timestamp）。
    let proj_meta: Vec<(usize, bool, bool)> = proj
        .iter()
        .map(|&p| {
            let bi = needed.iter().position(|&x| x == p).expect("proj in needed");
            (
                bi,
                matches!(cts.get(p), Some(ColumnType::Timestamp)),
                matches!(cts.get(p), Some(ColumnType::Date)),
            )
        })
        .collect();

    let limit_v = limit.unwrap_or(usize::MAX);
    let budget = offset.saturating_add(limit_v);
    let mut rows_out: Vec<Vec<Value>> = Vec::new();

    let _ = store.flush_buffer();
    let segments = store.segments_snapshot();
    // 🔴 0.18.9: 有墓碑、或被更新的段里只有可见行入选（见
    // `ColSegmentStore::visible_rows_per_segment`）。此前任一段含墓碑就 decline,
    // 删掉一行之后不带 ORDER BY 的 SELECT 都从批路径跌到逐行路径。
    let Some(mut live) = store.visible_rows_per_segment(&segments) else {
        return Ok(None);
    };

    // 投影: I64 批的 Timestamp/Date 列包回各自的 Value 变体。
    let build_row = |batch: &ColumnBatch, i: usize| -> Vec<Value> {
        proj_meta
            .iter()
            .map(|&(bi, is_ts, is_date)| {
                let cv = &batch.cols[bi];
                if is_ts {
                    crate::storage::colbatch::i64_vec_as_timestamp(cv, i)
                } else if is_date {
                    crate::storage::colbatch::i64_vec_get(cv, i)
                        .map(|d| Value::Date(crate::types::Date::from_days(d as i32)))
                        .unwrap_or(Value::Null)
                } else {
                    cv.get(i)
                }
            })
            .collect()
    };
    // AND 链按谓词展平**一次**: 逐行热循环里只做叶比较。放进 row_passes
    // 里就成了每行一次 Vec 分配（30 万行全扫描 6.9ms → 19ms）。
    let mut and_chain: Vec<&VecPredLeaf> = Vec::new();
    let is_chain = pred
        .as_ref()
        .map(|p| p.as_and_chain(&mut and_chain))
        .unwrap_or(false);
    // 谓词对单行求值（AND 链逐叶短路; 混合形状用整段的 selection）。
    let row_passes = |batch: &ColumnBatch,
                      sel_set: &mut Option<std::collections::HashSet<u32>>,
                      i: usize|
     -> bool {
        let Some(p) = &pred else {
            return true;
        };
        if is_chain {
            and_chain
                .iter()
                .all(|l| leaf_tv_leaf(&batch.cols, l, i) == TV::True)
        } else {
            let set = sel_set.get_or_insert_with(|| p.eval_sel(batch).iter().collect());
            set.contains(&(i as u32))
        }
    };

    // 混合形状谓词（OR / NOT）的整段 selection，按段只算一次。
    let mut sel_sets: Vec<Option<std::collections::HashSet<u32>>> = vec![None; segments.len()];
    if segments.len() > 1 && !store.key_ranges_disjoint(&segments) {
        // 📐 key 区间交错的段（或行被更新过）: 跨段按 key 归并，行直接在
        // 回调里构造 —— 没有位置表、没有槽位缓冲。批次按段惰性装载。
        let mut batches: Vec<Option<ColumnBatch>> = vec![None; segments.len()];
        let mut load_failed = false;
        store.for_each_key_order_row(&segments, budget, &mut |s, i| {
            if batches[s].is_none() {
                let seg = &segments[s];
                let mut cols: Vec<std::sync::Arc<ColumnVector>> = Vec::with_capacity(needed.len());
                for &c in &needed {
                    match seg.read_column_batch(c, &cts[c]) {
                        Some(cv) => cols.push(cv),
                        None => {
                            load_failed = true;
                            return false;
                        }
                    }
                }
                batches[s] = Some(ColumnBatch::new_shared(cols));
            }
            let batch = batches[s].as_ref().unwrap();
            if !row_passes(batch, &mut sel_sets[s], i) {
                return false;
            }
            rows_out.push(build_row(batch, i));
            true
        });
        if load_failed {
            return Ok(None); // 读取失败（压缩等）→ 回退
        }
    } else {
        // 🚀 直通: 单段，或各段 key 区间不重叠（纯追加表的常态）——
        // 段内已按 key 排序，段顺序拼接即 key 序; 取满 budget 即停。
        'outer: for (seg_idx, seg) in segments.iter().enumerate() {
            let n = seg.row_count;
            if n == 0 {
                continue;
            }
            let mut cols: Vec<std::sync::Arc<ColumnVector>> = Vec::with_capacity(needed.len());
            for &c in &needed {
                let Some(cv) = seg.read_column_batch(c, &cts[c]) else {
                    return Ok(None); // 读取失败（压缩等）→ 回退
                };
                cols.push(cv);
            }
            let batch = ColumnBatch::new_shared(cols);

            // 🚀 取满即停: 谓词逐行求值，凑够 budget 行就不再看后面的行。
            // 此前先把整段的谓词求完、收成命中表，然后才截断 —— `LIMIT 10`
            // 要付全段求值的代价。每行成本与命中表版相同（见 and_chain），
            // 无 LIMIT 的全扫描不因此变慢。
            // 整段可见时行号就是 0..n，不另建表。
            let live_rows = live[seg_idx].take();
            let at = |k: usize| -> Option<u32> {
                match &live_rows {
                    Some(v) => v.get(k).copied(),
                    None if k < n => Some(k as u32),
                    None => None,
                }
            };
            let mut k = 0usize;
            while let Some(r) = at(k) {
                k += 1;
                if rows_out.len() >= budget {
                    break 'outer;
                }
                if !row_passes(&batch, &mut sel_sets[seg_idx], r as usize) {
                    continue;
                }
                rows_out.push(build_row(&batch, r as usize));
            }
        }
    }
    // LIMIT/OFFSET：拼装后的最后一跳（budget 已限总量）。
    if offset > 0 {
        rows_out.drain(..offset.min(rows_out.len()));
    }
    if rows_out.len() > limit_v {
        rows_out.truncate(limit_v);
    }
    Ok(Some(rows_out))
}

// ═══════════════════════════════════════════════════════════════════════
// M4b: 过滤 top-k — WHERE + ORDER BY 单数值键 + LIMIT/OFFSET
// ═══════════════════════════════════════════════════════════════════════

/// f64 → 全序 u64 键（NaN 安全；与 top_k_row_indices_typed 同编码）。
#[inline]
fn f64_ord_key(v: f64) -> u64 {
    let bits = v.to_bits();
    if bits & (1u64 << 63) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    }
}

/// 批过滤 top-k：谓词批求值 → 命中行的排序键 typed 提取 → select_nth
/// 取前 k → 只对 K 行做边界行拼装（ORDER BY + LIMIT 的 dashboard 形状：
/// WHERE ts >= ? ORDER BY ts LIMIT 100 — 旧路径解码全部命中行的全部投影列
/// 再全排序）。k = offset+limit 支持深分页，拼装时跳过 offset。
///
/// 语义对齐 `top_k_row_indices_typed`：NULL 排最前(ASC)/最后(DESC)；
/// DESC 用 `u64::MAX - key` 翻转；i64 用符号位翻转直接比。

/// top-k 有序键: 数值列折算 u64 保序键 (NULL 排最前 ASC/最后 DESC, 同引擎级
/// 语义; Bool 按布尔序折 i64 键)。M4 串行/并行 chunk 共用。
#[inline]
fn topk_ord_key(kc: &ColumnVector, i: usize, desc: bool) -> u64 {
    match &kc.data {
        crate::storage::colbatch::ColData::F64(vs) => match (kc.valid.is_valid(i)).then(|| vs[i]) {
            Some(v) => {
                if desc {
                    u64::MAX - f64_ord_key(v)
                } else {
                    f64_ord_key(v)
                }
            }
            None => {
                if desc {
                    u64::MAX
                } else {
                    u64::MIN
                }
            }
        },
        crate::storage::colbatch::ColData::I64(vs) => match (kc.valid.is_valid(i)).then(|| vs[i]) {
            Some(v) => {
                if desc {
                    !(v as u64 ^ (1u64 << 63))
                } else {
                    v as u64 ^ (1u64 << 63)
                }
            }
            None => {
                if desc {
                    u64::MAX
                } else {
                    u64::MIN
                }
            }
        },
        // Bool 位图列按布尔序（false<true）折算 i64 键。NULL 与数值列同一规矩:
        // 升序排最前、降序排最后 —— 此前它落进 `_ => 0`, 与 false 同键, `ORDER BY b
        // LIMIT n` 里 NULL 行和 false 行谁进前 n 行看运气。
        crate::storage::colbatch::ColData::Bool(_) => {
            match (kc.valid.is_valid(i)).then(|| matches!(kc.get(i), Value::Bool(true))) {
                Some(x) => {
                    let v = x as i64;
                    if desc {
                        !(v as u64 ^ (1u64 << 63))
                    } else {
                        v as u64 ^ (1u64 << 63)
                    }
                }
                None => {
                    if desc {
                        u64::MAX
                    } else {
                        u64::MIN
                    }
                }
            }
        }
        _ => {
            if desc {
                u64::MAX
            } else {
                u64::MIN
            }
        }
    }
}

/// The largest `k` the chunk-wise selection is used for; above it every
/// matching row is kept and the final `select_nth` does all the work.
const TOPK_CAPPED_MAX_K: usize = 4096;
/// How many rows on a chunk's k-th key a chunk may hand on: more (a column
/// of few values) and it hands on every matching row, as before.
const TOPK_TIE_CAP: usize = 8192;

/// The `k` smallest `(key, segment, row)` tuples of the chunk — and the
/// rows that tie with the k-th one — without keeping every row. The chunk's
/// `(key, row)` pairs get a `select_nth` of their own (16 bytes a row,
/// cache-sized chunks instead of the whole table's 16 MB), and only the
/// pairs up to the k-th key survive: fewer than `k` under it by the
/// pivot's definition, the rows on it in tuple order — all of them, or the
/// chunk hands on every matching row (a tie is settled by row, and the
/// final selection needs at most `k` of them). The final selection over the
/// chunks' candidates is the same `select_nth` as before, on a fraction of
/// the rows: 1M rows, `LIMIT 10`, `… WHERE v > 0` 4.4 → 1.9 ms; a sorted
/// key (`ORDER BY id`) 3.9 → 1.1 ms.
fn topk_chunk(
    vis: &[u32],
    sidx: u32,
    k: usize,
    kc: &ColumnVector,
    desc: bool,
    pass: impl Fn(u32) -> bool,
) -> Vec<(u64, u32, u32)> {
    let mut ents: Vec<(u64, u32)> = Vec::with_capacity(vis.len());
    for &r in vis {
        if pass(r) {
            ents.push((topk_ord_key(kc, r as usize, desc), r));
        }
    }
    let mapped = |ents: Vec<(u64, u32)>| ents.into_iter().map(|(key, r)| (key, sidx, r)).collect();
    if ents.len() <= k || k > TOPK_CAPPED_MAX_K {
        return mapped(ents);
    }
    let (_, kth, _) = ents.select_nth_unstable_by(k - 1, Ord::cmp);
    let kth_key = kth.0;
    // the rows after the k-th tuple that tie with its key
    let ties = ents[k..].iter().filter(|e| e.0 == kth_key).count();
    if ties > TOPK_TIE_CAP {
        return mapped(ents);
    }
    mapped(ents.into_iter().filter(|e| e.0 <= kth_key).collect())
}

/// [`try_vec_filter_topk_overlaid`] without a transaction's writes — the signature the
/// public API baseline holds (inside a transaction it declines, as it always
/// did; the executor calls the `_overlaid` one there).
pub fn try_vec_filter_topk(
    store: &ColSegmentStore,
    schema: &TableSchema,
    stmt: &SelectStmt,
) -> Result<Option<Vec<Vec<Value>>>> {
    try_vec_filter_topk_overlaid(store, schema, stmt, None)
}

/// `… [WHERE 简单谓词] ORDER BY <数值列> LIMIT n [OFFSET m]` — the batch
/// top-k: the matching rows contribute their sort key only, each chunk keeps
/// its own `k` smallest ([`topk_chunk`]), the final `select_nth` keeps the
/// first `offset + limit`, and only those rows are projected off the column
/// batches.
///
/// 🔴 0.18.9: inside a transaction the statement runs on the same kernel
/// with the transaction's writes on top ([`VecTxnOverlay`]) — the stored
/// rows it deleted or updated are cut out of the segments, the rows it
/// inserted and the new versions take part as one more batch, projected
/// from the rows themselves. 1M rows and one updated row: `… WHERE v > 0
/// ORDER BY v DESC LIMIT 10` 290 → 1.9 ms, `… ORDER BY id DESC LIMIT 10`
/// 300 → 1.2 ms.
pub fn try_vec_filter_topk_overlaid(
    store: &ColSegmentStore,
    schema: &TableSchema,
    stmt: &SelectStmt,
    overlay: Option<&VecTxnOverlay>,
) -> Result<Option<Vec<Vec<Value>>>> {
    if !vec_enabled()
        || (crate::sql::executor::QueryExecutor::is_in_transaction_tls() && overlay.is_none())
    {
        return Ok(None);
    }
    if stmt.distinct || stmt.group_by.is_some() || stmt.having.is_some() || stmt.latest_by.is_some()
    {
        return Ok(None);
    }
    let mut pred = match &stmt.where_clause {
        Some(w) => match VecPred::compile(w, schema) {
            Some(p) => Some(p),
            None => return Ok(None),
        },
        None => None,
    };
    // 单一 ORDER BY 键、纯列（含限定名）、数值/Timestamp。
    let Some(ob) = stmt.order_by.as_ref() else {
        return Ok(None);
    };
    if ob.len() != 1 {
        return Ok(None);
    }
    let obe = &ob[0];
    let Expr::Column(cn) = &obe.expr else {
        return Ok(None);
    };
    let bare = cn.rsplit('.').next().unwrap_or(cn);
    // 🔴 ORDER BY 名字先按输出列解析：别名指向别的列 / 表达式时这里按表列取前 k
    // 行会取错（见 QueryExecutor::order_by_names_output_column）。显式 NULLS
    // FIRST/LAST 也不是 topk_ord_key 的默认 NULL 位置。
    if !crate::sql::executor::QueryExecutor::order_by_names_output_column(stmt, cn)
        || obe.nulls_first.is_some()
    {
        return Ok(None);
    }
    let Some(order_col) = schema.get_column_position(bare) else {
        return Ok(None);
    };
    let desc = !obe.asc;
    let cts = schema.col_types();
    let key_ok = matches!(
        cts.get(order_col),
        Some(
            ColumnType::Integer
                | ColumnType::Float
                | ColumnType::Boolean
                | ColumnType::Timestamp
                | ColumnType::Date
        )
    );
    if !key_ok {
        return Ok(None);
    }
    let Some(page) = stmt.limit else {
        return Ok(None);
    };
    let offset = stmt.offset.unwrap_or(0);
    if page == 0 {
        return Ok(Some(Vec::new()));
    }
    let k = page.saturating_add(offset);
    if k > 1_000_000 {
        return Ok(None);
    }

    // 投影解析（同 try_vec_projection）。
    let mut proj: Vec<usize> = Vec::new();
    for sc in &stmt.columns {
        match sc {
            SelectColumn::Star | SelectColumn::QualifiedStar(_) => {
                proj.extend(schema.visible_columns().map(|c| c.position))
            }
            SelectColumn::Column(n) | SelectColumn::ColumnWithAlias(n, _) => {
                let bare = if n.contains('.') {
                    n.rsplit('.').next().unwrap_or(n)
                } else {
                    n
                };
                let Some(p) = schema.get_column_position(bare) else {
                    return Ok(None);
                };
                proj.push(p);
            }
            SelectColumn::Expr(_, _) => return Ok(None),
        }
    }
    if proj.is_empty() {
        return Ok(None);
    }

    let mut needed: Vec<usize> = Vec::new();
    if let Some(p) = &pred {
        collect_pred_cols(p, &mut needed);
    }
    needed.push(order_col);
    needed.extend_from_slice(&proj);
    needed.sort_unstable();
    needed.dedup();
    if needed.iter().any(|&c| {
        matches!(
            cts.get(c),
            Some(ColumnType::Tensor(_) | ColumnType::Spatial)
        )
    }) {
        return Ok(None);
    }
    // Without a WHERE the statement has the storage's own top-k path, which
    // projects the k rows off the column segments; a text or blob column
    // would be copied whole into the batch here (a string per row) for the
    // sake of a page of rows. Those stay with it.
    if stmt.where_clause.is_none()
        && proj
            .iter()
            .any(|&c| matches!(cts.get(c), Some(ColumnType::Text | ColumnType::Blob)))
    {
        return Ok(None);
    }
    if let Some(p) = pred.as_mut() {
        remap_pred(p, &needed);
    }
    let Some(order_bi) = needed.iter().position(|&x| x == order_col) else {
        return Ok(None);
    };
    let mut proj_meta: Vec<(usize, bool, bool)> = Vec::with_capacity(proj.len());
    for &p in &proj {
        let Some(bi) = needed.iter().position(|&x| x == p) else {
            return Ok(None);
        };
        proj_meta.push((
            bi,
            matches!(cts.get(p), Some(ColumnType::Timestamp)),
            // 🔴 DATE 与 TIMESTAMP 同为 I64 批 — 不标记则 top-k 行拼装把
            // 日期当裸 Integer 投影（#18 变体一致性家族）。
            matches!(cts.get(p), Some(ColumnType::Date)),
        ));
    }

    let _ = store.flush_buffer();
    let segments = store.segments_snapshot();
    // 🔴 0.18.9: 每段的可见行按快照里的版本算（`visible_rows_per_segment`）。
    // 此前任一段含墓碑就 decline; 去重是"老的段先入集合"—— UPDATE 之后进前 k
    // 行的是被更新行的旧版本 (`… ORDER BY v DESC LIMIT 3` 给出更新前的 v)。
    let Some(mut live) = store.visible_rows_per_segment(&segments) else {
        return Ok(None);
    };
    // the transaction's deleted / updated stored rows are cut out; its rows
    // are one more batch after the segments (segment index `segments.len()`)
    if let Some(ov) = overlay {
        exclude_rows(&segments, &mut live, &ov.excluded);
    }
    let ov_batch = match overlay {
        Some(ov) if !ov.added.is_empty() => {
            let Some(b) = overlay_batch(ov, &needed, cts) else {
                return Ok(None);
            };
            Some(b)
        }
        _ => None,
    };

    // (ord_key, seg_idx, row) — 全命中行入表，select_nth 取前 k。
    let mut entries: Vec<(u64, u32, u32)> = Vec::new();
    for (sidx, seg) in segments.iter().enumerate() {
        let n = seg.row_count;
        if n == 0 {
            continue;
        }
        let mut cols: Vec<std::sync::Arc<ColumnVector>> = Vec::with_capacity(needed.len());
        for &c in &needed {
            let Some(cv) = seg.read_column_batch(c, &cts[c]) else {
                return Ok(None);
            };
            cols.push(cv);
        }
        let batch = ColumnBatch::new_shared(cols);
        let vis: Vec<u32> = match live[sidx].take() {
            Some(rows) => rows,
            None => (0..n as u32).collect(),
        };
        if vis.is_empty() {
            continue;
        }
        // no WHERE (a transaction only): every visible row takes part
        let Some(pred) = pred.as_mut() else {
            let kc = &batch.cols[order_bi];
            #[cfg(feature = "rayon")]
            if vis.len() >= PARALLEL_MORSEL_MIN_ROWS {
                use rayon::prelude::*;
                let nchunks = par_chunk_count(vis.len());
                let chunk_len = vis.len().div_ceil(nchunks).max(1);
                let parts: Vec<Vec<(u64, u32, u32)>> = vis
                    .par_chunks(chunk_len)
                    .map(|chunk| topk_chunk(chunk, sidx as u32, k, kc, desc, |_| true))
                    .collect();
                for p in parts {
                    entries.extend(p);
                }
                continue;
            }
            entries.extend(topk_chunk(&vis, sidx as u32, k, kc, desc, |_| true));
            continue;
        };
        // 🔑 M4 morsel 并行 (大段): 谓词过滤 + 有序键提取按 chunk 分 rayon
        // 线程, partial entries 主线程拼接; select_nth/物化仍顺序 (k 有界)。
        // 去重/可见集已顺序算好; 谓词是纯字面量 (雷#1/#2/#3 不触碰)。
        #[cfg(feature = "rayon")]
        if vis.len() >= PARALLEL_MORSEL_MIN_ROWS {
            use rayon::prelude::*;
            let mut chain: Vec<&VecPredLeaf> = Vec::new();
            let is_chain = pred.as_and_chain(&mut chain);
            let mixed_set: Option<std::collections::HashSet<u32>> = if !is_chain {
                Some(pred.eval_sel(&batch).iter().collect())
            } else {
                None
            };
            let kc = &batch.cols[order_bi];
            let nchunks = par_chunk_count(vis.len());
            let chunk_len = vis.len().div_ceil(nchunks).max(1);
            let parts: Vec<Vec<(u64, u32, u32)>> = vis
                .par_chunks(chunk_len)
                .map(|chunk| {
                    topk_chunk(chunk, sidx as u32, k, kc, desc, |r| {
                        if is_chain {
                            chain
                                .iter()
                                .all(|l| leaf_tv_leaf(&batch.cols, l, r as usize) == TV::True)
                        } else {
                            mixed_set.as_ref().is_some_and(|s| s.contains(&r))
                        }
                    })
                })
                .collect();
            let total: usize = parts.iter().map(|p| p.len()).sum();
            entries.reserve(total);
            for p in parts {
                entries.extend(p);
            }
            continue;
        }
        let mut chain: Vec<&VecPredLeaf> = Vec::new();
        let kc = &batch.cols[order_bi];
        if pred.as_and_chain(&mut chain) {
            entries.extend(topk_chunk(&vis, sidx as u32, k, kc, desc, |r| {
                chain
                    .iter()
                    .all(|l| leaf_tv_leaf(&batch.cols, l, r as usize) == TV::True)
            }));
        } else {
            let set: std::collections::HashSet<u32> = pred.eval_sel(&batch).iter().collect();
            entries.extend(topk_chunk(&vis, sidx as u32, k, kc, desc, |r| {
                set.contains(&r)
            }));
        }
    }
    // the transaction's rows: the same keys, the batch after the segments
    if let Some(batch) = &ov_batch {
        let kc = &batch.cols[order_bi];
        let n = overlay
            .expect("ov_batch is only built for an overlay")
            .added
            .len();
        for i in 0..n {
            if !overlay_row_passes(pred.as_ref(), batch, i) {
                continue;
            }
            entries.push((topk_ord_key(kc, i, desc), segments.len() as u32, i as u32));
        }
    }
    if entries.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let k_actual = k.min(entries.len());
    if k_actual < entries.len() {
        entries.select_nth_unstable_by(k_actual - 1, Ord::cmp);
    }
    entries.truncate(k_actual);
    entries.sort_unstable_by(Ord::cmp);

    // 只对 K 行拼装（read_column_batch 已入段缓存，二次读取零解压）。
    let mut rows_out: Vec<Vec<Value>> = Vec::with_capacity(page.min(k_actual));
    let mut batches: Vec<Option<ColumnBatch>> = vec![None; segments.len() + 1];
    for idx in offset..k_actual {
        let (_, sidx, r) = entries[idx];
        let si = sidx as usize;
        if si < segments.len() && batches[si].is_none() {
            let seg = &segments[si];
            let mut cols: Vec<std::sync::Arc<ColumnVector>> = Vec::with_capacity(needed.len());
            for &c in &needed {
                let Some(cv) = seg.read_column_batch(c, &cts[c]) else {
                    return Ok(None);
                };
                cols.push(cv);
            }
            batches[si] = Some(ColumnBatch::new_shared(cols));
        }
        // the overlay's batch is laid out like a segment's: the same projection
        let batch = if si == segments.len() {
            ov_batch
                .as_ref()
                .expect("an overlay entry comes with its batch")
        } else {
            batches[si].as_ref().expect("just set")
        };
        let i = r as usize;
        let row: Vec<Value> = proj_meta
            .iter()
            .map(|&(bi, is_ts, is_date)| {
                let cv = &batch.cols[bi];
                if is_ts {
                    crate::storage::colbatch::i64_vec_as_timestamp(cv, i)
                } else if is_date {
                    crate::storage::colbatch::i64_vec_get(cv, i)
                        .map(|d| Value::Date(crate::types::Date::from_days(d as i32)))
                        .unwrap_or(Value::Null)
                } else {
                    cv.get(i)
                }
            })
            .collect();
        rows_out.push(row);
    }
    Ok(Some(rows_out))
}
