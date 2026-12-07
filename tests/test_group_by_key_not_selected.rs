//! 🔴 `GROUP BY` 的分组键不在 SELECT 列表里（两种执行器模式下都有，已发布的
//! 0.18.5 上同样复现）。
//!
//! * **不是列的表达式直接报错**: `SELECT COUNT(*) FROM t GROUP BY g % 2` →
//!   "Column not found"。分组项只按文本去对 SELECT 里的表达式，对不上就当成
//!   列名去找 —— 按桶计数（`GROUP BY ts / 86400`、`GROUP BY UPPER(name)`）这种
//!   最常见的写法用不了
//! * **是列但不输出**（`SELECT COUNT(*) FROM t GROUP BY g`）时，默认顺序退化成按
//!   全部输出列排 —— 不是"按分组键升序"，而且输出列有并列时（两组行数相同）
//!   并列项之间还是哈希序
//! * **`GROUP BY 1` 被当成常量 1**: `SELECT g, COUNT(*) FROM t GROUP BY 1` 把整张
//!   表合成一组（SQL 里 `1` 指第 1 个 SELECT 项）
//!
//! 现在: 不在 SELECT 列表里的分组键（列、表达式、序号）作为隐藏列参与执行
//! （`QueryExecutor::hoist_group_by_keys`），返回前去掉; 结果按分组键升序，与
//! `SELECT k, COUNT(*) … GROUP BY k` 同一套路径。`GROUP BY <序号>` 指向聚合、
//! `*` 或超出范围时报错，信息里写明是哪一项。
//!
//! 期望值由测试里的 Rust 代码从原始行算出，不依赖引擎; 写缓冲里、CHECKPOINT
//! 后、建了列索引三种布局都要一致。
#![allow(clippy::type_complexity, clippy::too_many_arguments)]

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

type Row = Vec<Value>;
type KeyFn = Box<dyn Fn(&Row) -> Vec<Value>>;
type Key1 = Box<dyn Fn(&Row) -> Value>;
type ColFn = Box<dyn Fn(&[&Row]) -> Value>;
type RowFn = Box<dyn Fn(&[&Row], &[Value]) -> Value>;

struct Case {
    sql: &'static str,
    cols: Vec<&'static str>,
    where_pred: Option<Box<dyn Fn(&Row) -> bool>>,
    /// 每行的分组键（可以有多列）
    key: KeyFn,
    select: Vec<ColFn>,
    having: Option<Box<dyn Fn(&[&Row], &[Value]) -> bool>>,
    /// (排序键, 是否升序)
    order: Vec<(RowFn, bool)>,
    offset: usize,
    limit: Option<usize>,
}

// ───── oracle ─────

const ID: usize = 0;
const G: usize = 1;
const V: usize = 2;
const S: usize = 3;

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

fn as_text(v: &Value) -> String {
    match v {
        Value::Text(s) => s.to_string(),
        other => panic!("oracle: text expected, got {other:?}"),
    }
}

fn non_null<'a>(rows: &[&'a Row], col: usize) -> Vec<&'a Value> {
    rows.iter()
        .filter_map(|r| r.get(col))
        .filter(|v| !is_null(v))
        .collect()
}

fn count(rows: &[&Row]) -> Value {
    Value::Integer(rows.len() as i64)
}

fn sum(rows: &[&Row], col: usize) -> Value {
    let vals = non_null(rows, col);
    if vals.is_empty() {
        return Value::Null;
    }
    Value::Integer(vals.iter().map(|v| as_i64(v)).sum())
}

fn avg(rows: &[&Row], col: usize) -> Value {
    let vals = non_null(rows, col);
    if vals.is_empty() {
        return Value::Null;
    }
    Value::Float(vals.iter().map(|v| as_i64(v)).sum::<i64>() as f64 / vals.len() as f64)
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

fn distinct_count(rows: &[&Row], col: usize) -> Value {
    let mut vals: Vec<String> = non_null(rows, col)
        .iter()
        .map(|v| format!("{v:?}"))
        .collect();
    vals.sort();
    vals.dedup();
    Value::Integer(vals.len() as i64)
}

fn cmp_vals(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Text(_), Value::Text(_)) => as_text(a).cmp(&as_text(b)),
        _ => as_f64(a).partial_cmp(&as_f64(b)).unwrap(),
    }
}

/// NULL 在最前（升序的方言默认）
fn key_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (is_null(a), is_null(b)) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        _ => cmp_vals(a, b),
    }
}

fn oracle(rows: &[Row], case: &Case) -> Vec<Vec<Value>> {
    let selected: Vec<&Row> = rows
        .iter()
        .filter(|r| case.where_pred.as_ref().is_none_or(|p| p(r)))
        .collect();
    let mut groups: Vec<(Vec<Value>, Vec<&Row>)> = Vec::new();
    for r in selected {
        let k = (case.key)(r);
        let i = match groups.iter().position(|(gk, _)| gk == &k) {
            Some(i) => i,
            None => {
                groups.push((k, Vec::new()));
                groups.len() - 1
            }
        };
        groups[i].1.push(r);
    }
    groups.sort_by(|a, b| {
        for (x, y) in a.0.iter().zip(&b.0) {
            let c = key_cmp(x, y);
            if c != std::cmp::Ordering::Equal {
                return c;
            }
        }
        std::cmp::Ordering::Equal
    });
    let mut out: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
    for (_, grows) in &groups {
        let row: Vec<Value> = case.select.iter().map(|f| f(grows)).collect();
        if case.having.as_ref().is_some_and(|h| !h(grows, &row)) {
            continue;
        }
        let keys: Vec<Value> = case.order.iter().map(|(f, _)| f(grows, &row)).collect();
        out.push((keys, row));
    }
    // 稳定排序: 排序键并列的组保持分组键升序; NULL 同升序的方言默认在最前
    out.sort_by(|a, b| {
        for (i, (_, asc)) in case.order.iter().enumerate() {
            let (x, y) = (&a.0[i], &b.0[i]);
            let c = match (is_null(x), is_null(y)) {
                (true, true) => std::cmp::Ordering::Equal,
                (true, false) | (false, true) => {
                    return if is_null(x) {
                        std::cmp::Ordering::Less
                    } else {
                        std::cmp::Ordering::Greater
                    };
                }
                _ => cmp_vals(x, y),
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

// ───── 数据 ─────

/// 300 行: g 在 id 是 11 的倍数时为 NULL，否则 `id % 7`; v 在 id 是 13 的倍数时
/// 为 NULL，否则落在 -50 ～ 50; s 是 `a` / `A` / `b` / `c` 四种（大小写不同的
/// `a` / `A`）。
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
            let s = ["a", "A", "b", "c"][(id % 4) as usize];
            vec![Value::Integer(id), g, v, Value::text(s.to_string())]
        })
        .collect()
}

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT, s TEXT)")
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
        chunk.push_str(&format!(
            "({}, {g}, {v}, '{}')",
            as_i64(&r[ID]),
            as_text(&r[S])
        ));
    }
    db.execute(&format!("INSERT INTO t VALUES {chunk}"))
        .unwrap();
    db.execute("CREATE TABLE d (k INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.execute("INSERT INTO d VALUES (1, 'x'), (2, 'y'), (3, 'z')")
        .unwrap();
    (dir, db)
}

// ───── 分组键 ─────

fn keys(fns: Vec<Key1>) -> KeyFn {
    Box::new(move |r: &Row| fns.iter().map(|f| f(r)).collect())
}

fn g(r: &Row) -> Value {
    r[G].clone()
}

fn g_mod(m: i64) -> Key1 {
    Box::new(move |r| match &r[G] {
        Value::Null => Value::Null,
        g => Value::Integer(as_i64(g) % m),
    })
}

fn upper_s(r: &Row) -> Value {
    Value::text(as_text(&r[S]).to_uppercase())
}

fn s(r: &Row) -> Value {
    r[S].clone()
}

// ───── 输出列 ─────

fn count_star() -> ColFn {
    Box::new(count)
}

fn sum_v() -> ColFn {
    Box::new(|rows| sum(rows, V))
}

/// 输出一个分组键本身（用在键同时是输出列的形状上）: 取一组的代表行
fn key_col(pick: impl Fn(&Row) -> Value + 'static) -> ColFn {
    Box::new(move |rows| pick(rows[0]))
}

fn out(i: usize) -> RowFn {
    Box::new(move |_, row: &[Value]| row[i].clone())
}

fn gt(i: usize, n: i64) -> Box<dyn Fn(&[&Row], &[Value]) -> bool> {
    Box::new(move |_, row: &[Value]| !is_null(&row[i]) && as_f64(&row[i]) > n as f64)
}

fn case(
    sql: &'static str,
    cols: &[&'static str],
    key: KeyFn,
    select: Vec<ColFn>,
    having: Option<Box<dyn Fn(&[&Row], &[Value]) -> bool>>,
    order: Vec<(RowFn, bool)>,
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
        // 列做分组键、不输出
        case(
            "SELECT COUNT(*) FROM t GROUP BY g",
            &["COUNT(*)"],
            keys(vec![Box::new(g)]),
            vec![count_star()],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT SUM(v) FROM t GROUP BY g",
            &["SUM(v)"],
            keys(vec![Box::new(g)]),
            vec![sum_v()],
            None,
            vec![],
            0,
            None,
        ),
        // 表达式做分组键
        case(
            "SELECT COUNT(*) FROM t GROUP BY g % 3",
            &["COUNT(*)"],
            keys(vec![g_mod(3)]),
            vec![count_star()],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT AVG(v), MIN(v), MAX(v) FROM t GROUP BY g % 2",
            &["AVG(v)", "MIN(v)", "MAX(v)"],
            keys(vec![g_mod(2)]),
            vec![
                Box::new(|rows| avg(rows, V)),
                Box::new(|rows| minv(rows, V)),
                Box::new(|rows| maxv(rows, V)),
            ],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT COUNT(*) FROM t GROUP BY UPPER(s)",
            &["COUNT(*)"],
            keys(vec![Box::new(upper_s)]),
            vec![count_star()],
            None,
            vec![],
            0,
            None,
        ),
        // 两个分组键: 一个表达式、一个列，都不输出
        case(
            "SELECT SUM(v), COUNT(*) FROM t GROUP BY g % 2, s",
            &["SUM(v)", "COUNT(*)"],
            keys(vec![g_mod(2), Box::new(s)]),
            vec![sum_v(), count_star()],
            None,
            vec![],
            0,
            None,
        ),
        // 带表前缀
        case(
            "SELECT COUNT(*) FROM t GROUP BY t.g",
            &["COUNT(*)"],
            keys(vec![Box::new(g)]),
            vec![count_star()],
            None,
            vec![],
            0,
            None,
        ),
        // HAVING
        case(
            "SELECT COUNT(*) FROM t GROUP BY g HAVING COUNT(*) > 30",
            &["COUNT(*)"],
            keys(vec![Box::new(g)]),
            vec![count_star()],
            Some(gt(0, 30)),
            vec![],
            0,
            None,
        ),
        // ORDER BY 聚合值: 有并列的组保持分组键升序
        case(
            "SELECT COUNT(*) FROM t GROUP BY g % 3 ORDER BY COUNT(*) DESC",
            &["COUNT(*)"],
            keys(vec![g_mod(3)]),
            vec![count_star()],
            None,
            vec![(out(0), false)],
            0,
            None,
        ),
        // 分页作用在按分组键排好的组上
        case(
            "SELECT COUNT(*) FROM t GROUP BY g LIMIT 3 OFFSET 2",
            &["COUNT(*)"],
            keys(vec![Box::new(g)]),
            vec![count_star()],
            None,
            vec![],
            2,
            Some(3),
        ),
        case(
            "SELECT COUNT(*) FROM t GROUP BY g % 3 LIMIT 1",
            &["COUNT(*)"],
            keys(vec![g_mod(3)]),
            vec![count_star()],
            None,
            vec![],
            0,
            Some(1),
        ),
        case(
            "SELECT COUNT(DISTINCT s) FROM t GROUP BY g % 2",
            &["COUNT(DISTINCT s)"],
            keys(vec![g_mod(2)]),
            vec![Box::new(|rows| distinct_count(rows, S))],
            None,
            vec![],
            0,
            None,
        ),
        // 作为派生表
        case(
            "SELECT c FROM (SELECT COUNT(*) AS c FROM t GROUP BY g % 3) AS x ORDER BY c",
            &["c"],
            keys(vec![g_mod(3)]),
            vec![count_star()],
            None,
            vec![(out(0), true)],
            0,
            None,
        ),
        // ── 序号 ──
        case(
            "SELECT g % 2 AS k, COUNT(*) FROM t GROUP BY 1",
            &["k", "COUNT(*)"],
            keys(vec![g_mod(2)]),
            vec![key_col(g_mod(2)), count_star()],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT COUNT(*), g FROM t GROUP BY 2",
            &["COUNT(*)", "g"],
            keys(vec![Box::new(g)]),
            vec![count_star(), key_col(g)],
            None,
            vec![],
            0,
            None,
        ),
        // 输出次序与分组键次序都和 SELECT 列表不同
        case(
            "SELECT s, g, COUNT(*) FROM t GROUP BY 2, 1",
            &["s", "g", "COUNT(*)"],
            keys(vec![Box::new(g), Box::new(s)]),
            vec![key_col(s), key_col(g), count_star()],
            None,
            vec![],
            0,
            None,
        ),
        case(
            "SELECT g, COUNT(*) FROM t GROUP BY 1 ORDER BY 2 DESC",
            &["g", "COUNT(*)"],
            keys(vec![Box::new(g)]),
            vec![key_col(g), count_star()],
            None,
            vec![(out(1), false)],
            0,
            None,
        ),
    ]
}

fn run(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (cols, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a row result"));
    for row in rows {
        assert_eq!(row.len(), cols.len(), "{sql}: row width vs column count");
    }
    (cols.to_vec(), rows.to_vec())
}

fn assert_same(engine: &[Vec<Value>], expect: &[Vec<Value>], what: &str) {
    assert_eq!(
        engine.len(),
        expect.len(),
        "{what}: row count\n engine: {engine:?}\n expect: {expect:?}"
    );
    for (i, (e, x)) in engine.iter().zip(expect).enumerate() {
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
fn a_group_key_that_is_not_selected() {
    let (_dir, db) = setup();
    let rows = raw_rows();
    let mut all = cases();
    // WHERE
    all.push(Case {
        sql: "SELECT COUNT(*) FROM t WHERE v > 0 GROUP BY g % 2",
        cols: vec!["COUNT(*)"],
        where_pred: Some(Box::new(|r| !is_null(&r[V]) && as_i64(&r[V]) > 0)),
        key: keys(vec![g_mod(2)]),
        select: vec![count_star()],
        having: None,
        order: vec![],
        offset: 0,
        limit: None,
    });
    // JOIN: 按另一张表的列分组，不输出它
    all.push(Case {
        sql: "SELECT COUNT(*) FROM t JOIN d ON d.k = t.g GROUP BY d.label",
        cols: vec!["COUNT(*)"],
        where_pred: Some(Box::new(|r| {
            !is_null(&r[G]) && (1..=3).contains(&as_i64(&r[G]))
        })),
        key: keys(vec![Box::new(|r| {
            let label = (b'x' + as_i64(&r[G]) as u8 - 1) as char;
            Value::text(label.to_string())
        })]),
        select: vec![count_star()],
        having: None,
        order: vec![],
        offset: 0,
        limit: None,
    });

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
        for c in &all {
            let expected = oracle(&rows, c);
            let (cols, got) = run(&db, c.sql);
            let want_cols: Vec<String> = c.cols.iter().map(|s| s.to_string()).collect();
            assert_eq!(cols, want_cols, "[{phase}] `{}`: columns", c.sql);
            assert_same(&got, &expected, &format!("[{phase}] `{}`", c.sql));
        }
    }
}

/// 默认顺序就是"显式 `ORDER BY <分组键>`"的顺序（两条路径互为对照）。
#[test]
fn default_order_is_the_group_key_order() {
    let (_dir, db) = setup();
    for (plain, ordered) in [
        (
            "SELECT COUNT(*) FROM t GROUP BY g",
            "SELECT COUNT(*) FROM t GROUP BY g ORDER BY g",
        ),
        (
            "SELECT COUNT(*) FROM t GROUP BY g % 2",
            "SELECT COUNT(*) FROM t GROUP BY g % 2 ORDER BY g % 2",
        ),
        (
            "SELECT COUNT(*), g FROM t GROUP BY 2",
            "SELECT COUNT(*), g FROM t GROUP BY 2 ORDER BY g",
        ),
    ] {
        assert_eq!(run(&db, plain).1, run(&db, ordered).1, "`{plain}`");
    }
}

/// 输出列有并列的组（行数相同的组）: 重复执行结果不变 —— 此前并列项之间是
/// 哈希序。
#[test]
fn groups_that_tie_on_the_output_keep_a_fixed_order() {
    let (_dir, db) = setup();
    for sql in [
        "SELECT COUNT(*) FROM t GROUP BY g",
        "SELECT COUNT(*) FROM t GROUP BY UPPER(s)",
        "SELECT COUNT(*) FROM t GROUP BY g % 3 ORDER BY COUNT(*)",
    ] {
        let first = run(&db, sql).1;
        assert!(
            first
                .iter()
                .enumerate()
                .any(|(i, a)| first[i + 1..].iter().any(|b| a == b)),
            "`{sql}`: data has no ties"
        );
        for _ in 0..50 {
            assert_eq!(run(&db, sql).1, first, "`{sql}`");
        }
    }
}

#[test]
fn ordinals_that_point_nowhere_useful_are_errors() {
    let (_dir, db) = setup();
    for (sql, needle) in [
        (
            "SELECT COUNT(*) FROM t GROUP BY 1",
            "GROUP BY 1 refers to an aggregate",
        ),
        (
            "SELECT COUNT(*) FROM t GROUP BY 0",
            "GROUP BY 0: positions start at 1",
        ),
        (
            "SELECT g, COUNT(*) FROM t GROUP BY 3",
            "GROUP BY 3: the SELECT list has 2 item(s)",
        ),
    ] {
        let e = db
            .execute(sql)
            .err()
            .unwrap_or_else(|| panic!("{sql}: expected an error"));
        assert!(e.to_string().contains(needle), "`{sql}`: {e}");
    }
    // 不存在的列仍然是错误，信息里是那个名字
    let e = db
        .execute("SELECT COUNT(*) FROM t GROUP BY nosuch")
        .err()
        .unwrap_or_else(|| panic!("expected an error"));
    assert!(e.to_string().contains("nosuch"), "{e}");
    let e = db
        .execute("SELECT COUNT(*) FROM t GROUP BY g + nosuch")
        .err()
        .unwrap_or_else(|| panic!("expected an error"));
    assert!(e.to_string().contains("nosuch"), "{e}");
}
