//! 复合聚合查询（聚合外面还包着运算: `SUM(a) + 1`、`COALESCE(SUM(x), 0)`、
//! `SELECT k, SUM(a) * 2 … GROUP BY k`）的拆分执行。
//!
//! 这类形状此前整条走通用路径 —— 把全部输入行物化再逐组累加。现在底层聚合
//! 交给各条快路径，表达式 / HAVING / ORDER BY / LIMIT 在聚合结果上做
//! （`QueryExecutor::split_compound_aggregates`）。这个文件是它的正确性守卫:
//! 期望值由测试里的 Rust 代码从原始行算出，不依赖引擎; 写缓冲里、CHECKPOINT
//! 后、建了列索引三种布局都要一致。
//!
//! 覆盖的形状: 整表聚合与分组聚合、WHERE、HAVING 里的复合聚合、HAVING /
//! ORDER BY 引用 SELECT 别名、序号 ORDER BY、显式 NULLS FIRST / LAST、并列项
//! 的次序、LIMIT / OFFSET、带表前缀的列、表达式分组键、DISTINCT 聚合、同一个
//! 复合表达式出现两次、复合项与单个聚合项并列、空结果集、绑定参数。
#![allow(clippy::type_complexity, clippy::too_many_arguments)]

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

type Row = Vec<Value>;
/// 分组键: 一行 → 键值
type KeyFn = Box<dyn Fn(&Row) -> Value>;
/// 输出列: 一组的行 → 这一列的值
type ColFn = Box<dyn Fn(&[&Row]) -> Value>;
/// HAVING / 排序键: (一组的行, 输出行) → 值
type RowFn = Box<dyn Fn(&[&Row], &[Value]) -> Value>;

struct Case {
    sql: &'static str,
    cols: Vec<&'static str>,
    where_pred: Option<Box<dyn Fn(&Row) -> bool>>,
    /// `None` = 整表聚合（一组）
    key: Option<KeyFn>,
    select: Vec<ColFn>,
    having: Option<Box<dyn Fn(&[&Row], &[Value]) -> bool>>,
    /// (排序键, 是否升序, NULLS FIRST / LAST)
    order: Vec<(RowFn, bool, Option<bool>)>,
    offset: usize,
    limit: Option<usize>,
}

// ───── oracle ─────

const ID: usize = 0;
const G: usize = 1;
const V: usize = 2;
const F: usize = 3;
const S: usize = 4;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null)
}

fn as_i64(v: &Value) -> i64 {
    match v {
        Value::Integer(i) => *i,
        other => panic!("oracle: integer expected, got {other:?}"),
    }
}

fn as_f64(v: &Value) -> f64 {
    match v {
        Value::Integer(i) => *i as f64,
        Value::Float(f) => *f,
        other => panic!("oracle: number expected, got {other:?}"),
    }
}

fn non_null<'a>(rows: &[&'a Row], col: usize) -> Vec<&'a Value> {
    rows.iter()
        .filter_map(|r| r.get(col))
        .filter(|v| !is_null(v))
        .collect()
}

/// 整数列的和; 一组里没有非空值时是 NULL
fn sum(rows: &[&Row], col: usize) -> Value {
    let vals = non_null(rows, col);
    if vals.is_empty() {
        return Value::Null;
    }
    Value::Integer(vals.iter().map(|v| as_i64(v)).sum())
}

/// `col == None` 是 `COUNT(*)`
fn count(rows: &[&Row], col: Option<usize>) -> Value {
    Value::Integer(
        rows.iter()
            .filter(|r| col.is_none_or(|c| r.get(c).is_some_and(|v| !is_null(v))))
            .count() as i64,
    )
}

fn minv(rows: &[&Row], col: usize) -> Value {
    non_null(rows, col)
        .into_iter()
        .min_by_key(|v| as_i64(v))
        .cloned()
        .unwrap_or(Value::Null)
}

fn maxv(rows: &[&Row], col: usize) -> Value {
    non_null(rows, col)
        .into_iter()
        .max_by_key(|v| as_i64(v))
        .cloned()
        .unwrap_or(Value::Null)
}

/// 整数列的平均值（浮点）
fn avg(rows: &[&Row], col: usize) -> Value {
    let vals = non_null(rows, col);
    if vals.is_empty() {
        return Value::Null;
    }
    Value::Float(vals.iter().map(|v| as_i64(v)).sum::<i64>() as f64 / vals.len() as f64)
}

fn distinct_count(rows: &[&Row], col: usize) -> Value {
    let mut vals: Vec<String> = non_null(rows, col)
        .iter()
        .map(|v| format!("{v:?}"))
        .collect();
    vals.sort();
    vals.dedup();
    Value::Integer(vals.len() as i64)
}

fn sum_distinct(rows: &[&Row], col: usize) -> Value {
    let mut vals: Vec<i64> = non_null(rows, col).iter().map(|v| as_i64(v)).collect();
    vals.sort();
    vals.dedup();
    if vals.is_empty() {
        return Value::Null;
    }
    Value::Integer(vals.into_iter().sum())
}

fn add(a: Value, b: Value) -> Value {
    if is_null(&a) || is_null(&b) {
        return Value::Null;
    }
    match (&a, &b) {
        (Value::Float(_), _) | (_, Value::Float(_)) => Value::Float(as_f64(&a) + as_f64(&b)),
        _ => Value::Integer(as_i64(&a) + as_i64(&b)),
    }
}

fn sub(a: Value, b: Value) -> Value {
    if is_null(&a) || is_null(&b) {
        return Value::Null;
    }
    match (&a, &b) {
        (Value::Float(_), _) | (_, Value::Float(_)) => Value::Float(as_f64(&a) - as_f64(&b)),
        _ => Value::Integer(as_i64(&a) - as_i64(&b)),
    }
}

fn mul(a: Value, k: i64) -> Value {
    if is_null(&a) {
        return Value::Null;
    }
    match &a {
        Value::Float(_) => Value::Float(as_f64(&a) * k as f64),
        _ => Value::Integer(as_i64(&a) * k),
    }
}

/// `ROUND(AVG(f), 2)`，f 是整数列 v 的四分之一: 平均值 = T / (4n)（T 是 v 的和、
/// n 是非空个数），按这个精确的有理数做远离零的四舍五入
/// （`avg * 100 = 25T / n`）。
fn round_avg2(rows: &[&Row]) -> Value {
    let vals = non_null(rows, V);
    let n = vals.len() as i64;
    if n == 0 {
        return Value::Null;
    }
    let t: i64 = vals.iter().map(|v| as_i64(v)).sum();
    let q = (2 * (25 * t).abs() + n) / (2 * n);
    let q = if t < 0 { -q } else { q };
    Value::Float(q as f64 / 100.0)
}

fn oracle(rows: &[Row], case: &Case) -> Vec<Vec<Value>> {
    let selected: Vec<&Row> = rows
        .iter()
        .filter(|r| case.where_pred.as_ref().is_none_or(|p| p(r)))
        .collect();
    // 分组后按键升序、NULL 在最前（引擎的默认分组序）—— 并列的排序键保持这个次序
    let mut groups: Vec<(Value, Vec<&Row>)> = Vec::new();
    for r in selected {
        let k = case.key.as_ref().map(|f| f(r)).unwrap_or(Value::Null);
        match groups
            .iter_mut()
            .find(|(gk, _)| key_cmp(gk, &k) == std::cmp::Ordering::Equal)
        {
            Some((_, g)) => g.push(r),
            None => groups.push((k, vec![r])),
        }
    }
    // 不分组的聚合恒有一行（空集上是 SUM = NULL、COUNT = 0）
    if case.key.is_none() && groups.is_empty() {
        groups.push((Value::Null, Vec::new()));
    }
    groups.sort_by(|a, b| key_cmp(&a.0, &b.0));

    let mut out: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
    for (_, grows) in &groups {
        let row: Vec<Value> = case.select.iter().map(|f| f(grows)).collect();
        if case.having.as_ref().is_some_and(|h| !h(grows, &row)) {
            continue;
        }
        let keys: Vec<Value> = case.order.iter().map(|(f, _, _)| f(grows, &row)).collect();
        out.push((keys, row));
    }
    // 稳定排序; NULL 的位置: 显式 NULLS FIRST / LAST，否则升序在前、降序在后
    out.sort_by(|a, b| {
        for (i, (_, asc, nulls_first)) in case.order.iter().enumerate() {
            let (x, y) = (&a.0[i], &b.0[i]);
            let c = match (is_null(x), is_null(y)) {
                (true, true) => std::cmp::Ordering::Equal,
                (true, false) | (false, true) => {
                    let nf = nulls_first.unwrap_or(*asc);
                    return if is_null(x) == nf {
                        std::cmp::Ordering::Less
                    } else {
                        std::cmp::Ordering::Greater
                    };
                }
                _ => as_f64(x).partial_cmp(&as_f64(y)).unwrap(),
            };
            if c != std::cmp::Ordering::Equal {
                return if *asc { c } else { c.reverse() };
            }
        }
        std::cmp::Ordering::Equal
    });
    out.into_iter()
        .map(|(_, row)| row)
        .skip(case.offset)
        .take(case.limit.unwrap_or(usize::MAX))
        .collect()
}

fn key_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (is_null(a), is_null(b)) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        _ => as_f64(a).partial_cmp(&as_f64(b)).unwrap(),
    }
}

// ───── 数据 ─────

/// 300 行: g 在 id 是 11 的倍数时为 NULL，否则 `id % 7`; v 在 id 是 13 的倍数时
/// 为 NULL，否则落在 -50 ～ 50; f = v / 4; s 是 5 种文本。
fn raw_rows() -> Vec<Row> {
    (0..300i64)
        .map(|id| {
            let g = if id % 11 == 0 {
                Value::Null
            } else {
                Value::Integer(id % 7)
            };
            let v = if id % 13 == 0 {
                Value::Null
            } else {
                Value::Integer((id * 37) % 101 - 50)
            };
            let f = match &v {
                Value::Integer(x) => Value::Float(*x as f64 / 4.0),
                _ => Value::Null,
            };
            vec![
                Value::Integer(id),
                g,
                v,
                f,
                Value::text(format!("s{}", id % 5)),
            ]
        })
        .collect()
}

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT, f REAL, s TEXT)")
        .unwrap();
    let mut chunk = String::new();
    for r in raw_rows() {
        if !chunk.is_empty() {
            chunk.push(',');
        }
        let g = if is_null(&r[G]) {
            "NULL".into()
        } else {
            format!("{}", as_i64(&r[G]))
        };
        let v = if is_null(&r[V]) {
            "NULL".into()
        } else {
            format!("{}", as_i64(&r[V]))
        };
        let f = if is_null(&r[F]) {
            "NULL".into()
        } else {
            format!("{}", as_f64(&r[F]))
        };
        let Value::Text(s) = &r[S] else {
            panic!("text expected")
        };
        chunk.push_str(&format!("({}, {g}, {v}, {f}, '{s}')", as_i64(&r[ID])));
    }
    db.execute(&format!("INSERT INTO t VALUES {chunk}"))
        .unwrap();
    (dir, db)
}

// ───── 用例 ─────

fn key_g() -> KeyFn {
    Box::new(|r| r[G].clone())
}

fn g_mod(m: i64) -> KeyFn {
    Box::new(move |r| match &r[G] {
        Value::Null => Value::Null,
        g => Value::Integer(as_i64(g) % m),
    })
}

fn key_of_group() -> ColFn {
    Box::new(|rows| rows[0][G].clone())
}

fn key_mod3() -> ColFn {
    Box::new(|rows| match &rows[0][G] {
        Value::Null => Value::Null,
        g => Value::Integer(as_i64(g) % 3),
    })
}

fn sum_v_times2() -> ColFn {
    Box::new(|rows| mul(sum(rows, V), 2))
}

fn sum_v_plus1() -> ColFn {
    Box::new(|rows| add(sum(rows, V), Value::Integer(1)))
}

fn count_all() -> ColFn {
    Box::new(|rows| count(rows, None))
}

/// 输出行第 `i` 列
fn out(i: usize) -> RowFn {
    Box::new(move |_, row: &[Value]| row[i].clone())
}

/// 输出行第 `i` 列非空且（数值）大于 `n`
fn gt(i: usize, n: i64) -> Box<dyn Fn(&[&Row], &[Value]) -> bool> {
    Box::new(move |_, row: &[Value]| !is_null(&row[i]) && as_f64(&row[i]) > n as f64)
}

fn case(
    sql: &'static str,
    cols: &[&'static str],
    key: Option<KeyFn>,
    select: Vec<ColFn>,
    having: Option<Box<dyn Fn(&[&Row], &[Value]) -> bool>>,
    order: Vec<(RowFn, bool, Option<bool>)>,
    offset: usize,
    limit: Option<usize>,
) -> Case {
    Case {
        sql,
        cols: cols.to_vec(),
        where_pred: None,
        key,
        select,
        having,
        order,
        offset,
        limit,
    }
}

fn cases() -> Vec<Case> {
    vec![
        // ── 整表聚合 ──
        case(
            "SELECT SUM(v) + 1 FROM t",
            &["SUM(v) + 1"],
            None,
            vec![Box::new(|rows| add(sum(rows, V), Value::Integer(1)))],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT COALESCE(SUM(v), 0) FROM t",
            &["COALESCE(SUM(v), 0)"],
            None,
            vec![Box::new(|rows| {
                if is_null(&sum(rows, V)) {
                    Value::Integer(0)
                } else {
                    sum(rows, V)
                }
            })],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT SUM(v) * 2, MAX(v) - MIN(v), COUNT(*) * 10 FROM t",
            &["SUM(v) * 2", "MAX(v) - MIN(v)", "COUNT(*) * 10"],
            None,
            vec![
                Box::new(|rows| mul(sum(rows, V), 2)),
                Box::new(|rows| sub(maxv(rows, V), minv(rows, V))),
                Box::new(|rows| mul(count(rows, None), 10)),
            ],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT ROUND(AVG(f), 2) FROM t",
            &["ROUND(AVG(f), 2)"],
            None,
            vec![Box::new(round_avg2)],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT CASE WHEN SUM(v) > 0 THEN SUM(v) ELSE -SUM(v) END AS x FROM t",
            &["x"],
            None,
            vec![Box::new(|rows| {
                let s = sum(rows, V);
                if is_null(&s) {
                    Value::Null
                } else {
                    Value::Integer(as_i64(&s).abs())
                }
            })],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT COUNT(DISTINCT g) + COUNT(DISTINCT s) FROM t",
            &["COUNT(DISTINCT g) + COUNT(DISTINCT s)"],
            None,
            vec![Box::new(|rows| add(distinct_count(rows, G), distinct_count(rows, S)))],
            None,
            vec![],
            0,
            None,
        ),
        // ── 分组聚合 ──
        case(
            "SELECT g, SUM(v) * 2 AS d FROM t GROUP BY g",
            &["g", "d"],
            Some(key_g()),
            vec![key_of_group(), sum_v_times2()],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT g, SUM(v) * 2 AS d FROM t GROUP BY g ORDER BY d DESC NULLS LAST, g LIMIT 3 OFFSET 1",
            &["g", "d"],
            Some(key_g()),
            vec![key_of_group(), sum_v_times2()],
            None,
            vec![(out(1), false, Some(false)), (out(0), true, None)],
            1,
            Some(3),
        ),
        case(
            "SELECT g, COUNT(*) * 10 + g AS x FROM t GROUP BY g HAVING COUNT(*) * 10 + g > 40 ORDER BY x, g",
            &["g", "x"],
            Some(key_g()),
            vec![
                key_of_group(),
                Box::new(|rows| add(mul(count(rows, None), 10), rows[0][G].clone())),
            ],
            Some(gt(1, 40)),
            vec![(out(1), true, None), (out(0), true, None)],
            0,
            None,
        ),
        // HAVING 引用 SELECT 别名
        case(
            "SELECT g, SUM(v) * 2 AS d FROM t GROUP BY g HAVING d > 100 ORDER BY d DESC",
            &["g", "d"],
            Some(key_g()),
            vec![key_of_group(), sum_v_times2()],
            Some(gt(1, 100)),
            vec![(out(1), false, None)],
            0,
            None,
        ),
        // ORDER BY 引用 SELECT 别名（两个输出列都是起过别名的）
        case(
            "SELECT g AS k, SUM(v) + 1 AS s FROM t GROUP BY g ORDER BY s DESC NULLS FIRST, k LIMIT 4",
            &["k", "s"],
            Some(key_g()),
            vec![key_of_group(), sum_v_plus1()],
            None,
            vec![(out(1), false, Some(true)), (out(0), true, None)],
            0,
            Some(4),
        ),
        // 序号 ORDER BY
        case(
            "SELECT g, SUM(v) * 2 AS d FROM t GROUP BY g ORDER BY 2 DESC, 1",
            &["g", "d"],
            Some(key_g()),
            vec![key_of_group(), sum_v_times2()],
            None,
            vec![(out(1), false, None), (out(0), true, None)],
            0,
            None,
        ),
        // 带表前缀的列
        case(
            "SELECT t.g, SUM(t.v) + 1 FROM t GROUP BY t.g ORDER BY t.g LIMIT 2",
            &["t.g", "SUM(t.v) + 1"],
            Some(key_g()),
            vec![key_of_group(), sum_v_plus1()],
            None,
            vec![(out(0), true, None)],
            0,
            Some(2),
        ),
        // 表达式分组键
        case(
            "SELECT g % 3 AS k, COUNT(*) * 2 FROM t GROUP BY g % 3 ORDER BY k",
            &["k", "COUNT(*) * 2"],
            Some(g_mod(3)),
            vec![key_mod3(), Box::new(|rows| mul(count(rows, None), 2))],
            None,
            vec![(out(0), true, None)],
            0,
            None,
        ),
        case(
            "SELECT g, AVG(v) * 2 - MIN(v) FROM t GROUP BY g HAVING AVG(v) * 2 - MIN(v) > 20 ORDER BY g",
            &["g", "AVG(v) * 2 - MIN(v)"],
            Some(key_g()),
            vec![
                key_of_group(),
                Box::new(|rows| sub(mul(avg(rows, V), 2), minv(rows, V))),
            ],
            Some(gt(1, 20)),
            vec![(out(0), true, None)],
            0,
            None,
        ),
        // 聚合只出现在 ORDER BY 里（不在 SELECT 里）
        case(
            "SELECT g FROM t GROUP BY g ORDER BY SUM(v) * 2 DESC, g LIMIT 3",
            &["g"],
            Some(key_g()),
            vec![key_of_group()],
            None,
            vec![(Box::new(|rows, _| mul(sum(rows, V), 2)), false, None), (out(0), true, None)],
            0,
            Some(3),
        ),
        case(
            "SELECT COUNT(DISTINCT s) * 2 + MAX(DISTINCT g) FROM t GROUP BY g % 2 ORDER BY 1",
            &["COUNT(DISTINCT s) * 2 + MAX(DISTINCT g)"],
            Some(g_mod(2)),
            vec![Box::new(|rows| add(mul(distinct_count(rows, S), 2), maxv(rows, G)))],
            None,
            vec![(out(0), true, None)],
            0,
            None,
        ),
        case(
            "SELECT g, SUM(DISTINCT v) * 2 FROM t GROUP BY g ORDER BY g",
            &["g", "SUM(DISTINCT v) * 2"],
            Some(key_g()),
            vec![key_of_group(), Box::new(|rows| mul(sum_distinct(rows, V), 2))],
            None,
            vec![(out(0), true, None)],
            0,
            None,
        ),
        // 同一个复合表达式出现两次
        case(
            "SELECT g, SUM(v) + 1 AS d, SUM(v) + 1 AS e FROM t GROUP BY g ORDER BY d, g",
            &["g", "d", "e"],
            Some(key_g()),
            vec![key_of_group(), sum_v_plus1(), sum_v_plus1()],
            None,
            vec![(out(1), true, None), (out(0), true, None)],
            0,
            None,
        ),
        // 复合项与单个聚合项并列
        case(
            "SELECT g, SUM(v), SUM(v) * 2, COUNT(*) FROM t GROUP BY g ORDER BY g",
            &["g", "SUM(v)", "SUM(v) * 2", "COUNT(*)"],
            Some(key_g()),
            vec![
                key_of_group(),
                Box::new(|rows| sum(rows, V)),
                sum_v_times2(),
                count_all(),
            ],
            None,
            vec![(out(0), true, None)],
            0,
            None,
        ),
        // 并列项: 由第二个排序键定; 没有第二个键时保持分组键升序
        case(
            "SELECT g, COUNT(*) * 5 AS c FROM t GROUP BY g ORDER BY c DESC, g LIMIT 5",
            &["g", "c"],
            Some(key_g()),
            vec![key_of_group(), Box::new(|rows| mul(count(rows, None), 5))],
            None,
            vec![(out(1), false, None), (out(0), true, None)],
            0,
            Some(5),
        ),
        case(
            "SELECT g, COUNT(*) * 5 AS c FROM t GROUP BY g ORDER BY c DESC LIMIT 5",
            &["g", "c"],
            Some(key_g()),
            vec![key_of_group(), Box::new(|rows| mul(count(rows, None), 5))],
            None,
            vec![(out(1), false, None)],
            0,
            Some(5),
        ),
    ]
}

fn materialize(r: motedb::StreamingQueryResult, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    let m = r
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (cols, rows) = m
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a row result"));
    for row in rows {
        assert_eq!(row.len(), cols.len(), "{sql}: row width vs column count");
    }
    (cols.to_vec(), rows.to_vec())
}

fn run(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    let r = db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    materialize(r, sql)
}

fn assert_same(engine: &[Vec<Value>], expect: &[Vec<Value>], what: &str) {
    assert_eq!(
        engine.len(),
        expect.len(),
        "{what}: row count\n engine: {engine:?}\n expect: {expect:?}"
    );
    for (i, (e, x)) in engine.iter().zip(expect).enumerate() {
        assert_eq!(e.len(), x.len(), "{what}: row {i} width");
        for (j, (a, b)) in e.iter().zip(x).enumerate() {
            match (a, b) {
                (Value::Float(x), Value::Float(y)) => assert!(
                    (x - y).abs() <= 1e-9 * (1.0 + x.abs().max(y.abs())),
                    "{what}: row {i} col {j}: {x} vs {y}"
                ),
                _ => assert_eq!(a, b, "{what}: row {i} col {j}"),
            }
        }
    }
}

#[test]
fn compound_aggregates_match_the_oracle() {
    let (_dir, db) = setup();
    let rows = raw_rows();
    let mut with_where = cases();
    with_where.extend(vec![
        // WHERE
        Case {
            sql: "SELECT SUM(v) + 1 FROM t WHERE g > 3",
            cols: vec!["SUM(v) + 1"],
            where_pred: Some(Box::new(|r| !is_null(&r[G]) && as_i64(&r[G]) > 3)),
            key: None,
            select: vec![Box::new(|rows| add(sum(rows, V), Value::Integer(1)))],
            having: None,
            order: vec![],
            offset: 0,
            limit: None,
        },
        // 空结果集: SUM 是 NULL，COUNT 是 0
        Case {
            sql: "SELECT SUM(v) + 1, COUNT(*) * 2 FROM t WHERE id > 1000",
            cols: vec!["SUM(v) + 1", "COUNT(*) * 2"],
            where_pred: Some(Box::new(|r| as_i64(&r[ID]) > 1000)),
            key: None,
            select: vec![
                Box::new(|rows| add(sum(rows, V), Value::Integer(1))),
                Box::new(|rows| mul(count(rows, None), 2)),
            ],
            having: None,
            order: vec![],
            offset: 0,
            limit: None,
        },
        Case {
            sql: "SELECT g, SUM(v) * 2 AS d FROM t WHERE v >= 0 GROUP BY g ORDER BY d DESC, g LIMIT 4",
            cols: vec!["g", "d"],
            where_pred: Some(Box::new(|r| !is_null(&r[V]) && as_i64(&r[V]) >= 0)),
            key: Some(key_g()),
            select: vec![key_of_group(), sum_v_times2()],
            having: None,
            order: vec![(out(1), false, None), (out(0), true, None)],
            offset: 0,
            limit: Some(4),
        },
    ]);
    let phases: [(&str, fn(&Database)); 3] = [
        ("write buffer", |_| {}),
        ("after checkpoint", |db| {
            db.execute("CHECKPOINT").unwrap();
        }),
        ("with a column index", |db| {
            db.execute("CREATE INDEX idx_g ON t (g) USING COLUMN")
                .unwrap();
        }),
    ];
    for (phase, step) in phases {
        step(&db);
        for c in &with_where {
            let expected = oracle(&rows, c);
            let (cols, got) = run(&db, c.sql);
            let want_cols: Vec<String> = c.cols.iter().map(|s| s.to_string()).collect();
            assert_eq!(cols, want_cols, "[{phase}] `{}`: columns", c.sql);
            assert_same(&got, &expected, &format!("[{phase}] `{}`", c.sql));
        }
    }
}

/// 绑定参数的形状: 参数替换在拆分之前完成，拆分后各处的参数都已是字面量。
#[test]
fn with_bound_parameters() {
    let (_dir, db) = setup();
    let rows = raw_rows();
    let sql = "SELECT g, SUM(v) * 2 AS d FROM t WHERE v >= ? GROUP BY g HAVING SUM(v) * 2 > ? ORDER BY d DESC, g LIMIT ?";
    let c = Case {
        sql: "SELECT g, SUM(v) * 2 AS d FROM t WHERE v >= 0 GROUP BY g HAVING SUM(v) * 2 > 100 ORDER BY d DESC, g LIMIT 4",
        cols: vec!["g", "d"],
        where_pred: Some(Box::new(|r| !is_null(&r[V]) && as_i64(&r[V]) >= 0)),
        key: Some(key_g()),
        select: vec![key_of_group(), sum_v_times2()],
        having: Some(gt(1, 100)),
        order: vec![(out(1), false, None), (out(0), true, None)],
        offset: 0,
        limit: Some(4),
    };
    let expected = oracle(&rows, &c);
    for phase in ["write buffer", "after checkpoint"] {
        let r = db
            .execute_prepared(
                sql,
                vec![Value::Integer(0), Value::Integer(100), Value::Integer(4)],
            )
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let (cols, got) = materialize(r, sql);
        assert_eq!(cols, vec!["g", "d"], "[{phase}] columns");
        assert_same(&got, &expected, &format!("[{phase}] `{sql}`"));
        db.execute("CHECKPOINT").unwrap();
    }
}
