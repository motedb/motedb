//! 🔴 GROUP BY 查询的 `ORDER BY <表达式>` 一律报错 —— 只要这个表达式不是
//! 列名 / 序号，也没有一字不差地出现在 SELECT 列表里。两种执行器模式下
//! 都是如此，已发布的 0.18.5 上同样复现:
//!
//! * 对聚合再做运算: `ORDER BY SUM(v) * 2`、`ORDER BY MAX(v) - MIN(v)`
//! * 标量函数包着聚合: `ORDER BY ROUND(AVG(v), 2)`、`ORDER BY LOWER(MAX(h))`
//! * 对分组列做运算: `ORDER BY g * 2`、`ORDER BY -g`
//! * 对 SELECT 别名做运算: `ORDER BY s * 2`
//! * `ORDER BY SUM(v) IS NULL`、`ORDER BY CASE WHEN SUM(v) > … END`、
//!   `ORDER BY SUM(v) BETWEEN …`、`ORDER BY … IN (…)`、`ORDER BY … LIKE …`
//! * 不在 SELECT 列表里的单个聚合，在 JOIN 后分组的查询上:
//!   `… FROM a JOIN b … GROUP BY x ORDER BY SUM(v)`
//!
//! 报的是 "ORDER BY expression … is not in the GROUP BY or SELECT list of the
//! grouped result"。
//!
//! 同一族里的另一半: SELECT 列表里聚合与分组列混在同一个表达式里
//! （`COUNT(*) * 10 + g`）报 "Column not found: g"。
//!
//! 还有一处同源的错: 分组键在 SELECT 里改了名（`SELECT g AS k … GROUP BY g`），
//! 而 ORDER BY 写的是它原本的列名 —— 这个名字对不上任何输出列，排序键取自
//! "配对的那一行输入"（第 i 个输出组配第 i 行输入，属于别的组）。结果不有序;
//! `ORDER BY COUNT(*) DESC, g LIMIT 3` 的并列项每次取到不同的组。
//!
//! 现在这样的 ORDER BY 表达式作为隐藏列跟着 SELECT 一起求值，排完序再摘掉 ——
//! 结果的列名、列数都与不写 ORDER BY 时相同。期望顺序由测试里的 Rust 代码
//! 从原始行算出来（每组的 SUM / AVG / MIN / MAX / COUNT），不依赖引擎。

use motedb::types::Value;
use motedb::Database;
use std::cmp::Ordering;
use std::collections::BTreeSet;
use tempfile::TempDir;

/// 一个分组的统计量（Rust 侧从原始行算出）。
#[derive(Clone, Debug, Default)]
struct G {
    g: Option<i64>,
    n: i64,
    nn_v: i64,
    sum: i64,
    min_v: Option<i64>,
    max_v: Option<i64>,
    h_seen: BTreeSet<String>,
}

impl G {
    fn sum(&self) -> Option<i64> {
        (self.nn_v > 0).then_some(self.sum)
    }
    fn avg(&self) -> Option<f64> {
        (self.nn_v > 0).then_some(self.sum as f64 / self.nn_v as f64)
    }
    fn max_h(&self) -> Option<String> {
        self.h_seen.last().cloned()
    }
    fn g_value(&self) -> Value {
        self.g.map_or(Value::Null, Value::Integer)
    }
}

/// 排序键。同一形状里所有组的键类型相同。
#[derive(Clone, Debug, PartialEq)]
enum Key {
    Null,
    Int(i64),
    Float(f64),
    Text(String),
    Bool(bool),
}

fn key_cmp(a: &Key, b: &Key) -> Ordering {
    match (a, b) {
        (Key::Null, Key::Null) => Ordering::Equal,
        (Key::Null, _) => Ordering::Less,
        (_, Key::Null) => Ordering::Greater,
        (Key::Int(x), Key::Int(y)) => x.cmp(y),
        (Key::Float(x), Key::Float(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        (Key::Text(x), Key::Text(y)) => x.cmp(y),
        (Key::Bool(x), Key::Bool(y)) => x.cmp(y),
        _ => unreachable!("mixed key types"),
    }
}

fn g_key(g: &G) -> Key {
    g.g.map_or(Key::Null, Key::Int)
}

fn sum_key(g: &G) -> Key {
    g.sum().map_or(Key::Null, Key::Int)
}

/// `ROUND(AVG(v), 2)` —— 与 SQL 同样先保留两位小数再比。
fn rounded_avg_key(g: &G) -> Key {
    g.avg()
        .map(|a| Key::Float((a * 100.0).round() / 100.0))
        .unwrap_or(Key::Null)
}

fn max_h_key(g: &G) -> Key {
    g.max_h().map_or(Key::Null, Key::Text)
}

type Pred = Box<dyn Fn(&G) -> bool>;

/// 每条 SQL 是 `SELECT <select> FROM <from> GROUP BY g [HAVING …] ORDER BY
/// <order> [DESC], g [tail]` —— 末尾的 `g` 是确定的次序键。
struct Shape {
    select: &'static str,
    cols: &'static [&'static str],
    from: &'static str,
    /// 是否 INNER JOIN d（只留下 g 在 0..=5 的组）
    join: bool,
    order: &'static str,
    key: fn(&G) -> Key,
    desc: bool,
    having_sql: &'static str,
    having: Option<Pred>,
    tail: &'static str,
    /// 每组的期望输出行（跟随 SELECT 列表）。
    out: fn(&G) -> Vec<Value>,
}

fn just_g(g: &G) -> Vec<Value> {
    vec![g.g_value()]
}

fn g_and_sum(g: &G) -> Vec<Value> {
    vec![g.g_value(), g.sum().map_or(Value::Null, Value::Integer)]
}

fn g_count(g: &G) -> Vec<Value> {
    vec![g.g_value(), Value::Integer(g.n)]
}

fn g_and_double_sum(g: &G) -> Vec<Value> {
    vec![
        g.g_value(),
        g.sum().map_or(Value::Null, |s| Value::Integer(s * 2)),
    ]
}

fn int(v: Option<i64>) -> Value {
    v.map_or(Value::Null, Value::Integer)
}

macro_rules! shape {
    ($select:expr, $cols:expr, $join:expr, $order:expr, $key:expr, $desc:expr, $tail:expr, $out:expr) => {
        Shape {
            select: $select,
            cols: $cols,
            from: if $join { "t JOIN d ON t.g = d.k" } else { "t" },
            join: $join,
            order: $order,
            key: $key,
            desc: $desc,
            having_sql: "",
            having: None,
            tail: $tail,
            out: $out,
        }
    };
}

fn shapes() -> Vec<Shape> {
    vec![
        shape!("g", &["g"], false, "SUM(v) * 2", sum_key, true, "", just_g),
        shape!(
            "g",
            &["g"],
            false,
            "MAX(v) - MIN(v)",
            |g| match (g.max_v, g.min_v) {
                (Some(hi), Some(lo)) => Key::Int(hi - lo),
                _ => Key::Null,
            },
            true,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "SUM(v) + COUNT(*)",
            |g| g.sum().map_or(Key::Null, |s| Key::Int(s + g.n)),
            true,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "ROUND(AVG(v), 2)",
            rounded_avg_key,
            true,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "LOWER(MAX(h))",
            max_h_key,
            true,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "CAST(SUM(v) AS TEXT)",
            |g| g.sum().map_or(Key::Null, |s| Key::Text(s.to_string())),
            true,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "ABS(SUM(v))",
            |g| g.sum().map_or(Key::Null, |s| Key::Int(s.abs())),
            true,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "SUM(v) IS NULL",
            |g| Key::Bool(g.sum().is_none()),
            false,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "CASE WHEN SUM(v) > 100 THEN 1 ELSE 0 END",
            |g| Key::Int(i64::from(g.sum().is_some_and(|s| s > 100))),
            false,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "COUNT(DISTINCT h) * 2",
            |g| Key::Int(g.h_seen.len() as i64 * 2),
            true,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "SUM(v) BETWEEN 100 AND 500",
            |g| g
                .sum()
                .map_or(Key::Null, |s| Key::Bool((100..=500).contains(&s))),
            true,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "SUM(v) IN (7, 42)",
            |g| g.sum().map_or(Key::Null, |s| Key::Bool(s == 7 || s == 42)),
            false,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "MAX(h) LIKE 'h3%'",
            |g| g
                .max_h()
                .map_or(Key::Null, |s| Key::Bool(s.starts_with("h3"))),
            true,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "g * 2",
            |g| g.g.map_or(Key::Null, |x| Key::Int(x * 2)),
            true,
            "",
            just_g
        ),
        shape!(
            "g",
            &["g"],
            false,
            "-g",
            |g| g.g.map_or(Key::Null, |x| Key::Int(-x)),
            false,
            "",
            just_g
        ),
        // 不在 SELECT 列表里的单个聚合 —— JOIN 后分组的查询
        shape!("g", &["g"], true, "SUM(v)", sum_key, true, "", just_g),
        shape!(
            "g",
            &["g"],
            true,
            "AVG(v)",
            |g| g.avg().map_or(Key::Null, Key::Float),
            true,
            "",
            just_g
        ),
        shape!("g", &["g"], true, "SUM(v) * 2", sum_key, true, "", just_g),
        // 对 SELECT 别名做运算
        shape!(
            "g, SUM(v) AS s",
            &["g", "s"],
            false,
            "s * 2",
            sum_key,
            true,
            "",
            g_and_sum
        ),
        shape!(
            "g AS k, SUM(v) AS s",
            &["k", "s"],
            false,
            "s * 10 + k",
            |g| match (g.sum(), g.g) {
                (Some(s), Some(k)) => Key::Int(s * 10 + k),
                _ => Key::Null,
            },
            true,
            "",
            g_and_sum
        ),
        shape!(
            "g, COUNT(*) AS c",
            &["g", "c"],
            false,
            "c * 10 + g",
            |g| g.g.map_or(Key::Null, |x| Key::Int(g.n * 10 + x)),
            true,
            "",
            g_count
        ),
        // SELECT 列表里聚合与分组列混在同一个表达式里
        Shape {
            select: "g, COUNT(*) * 10 + g AS x",
            cols: &["g", "x"],
            from: "t",
            join: false,
            order: "g",
            key: g_key,
            desc: false,
            having_sql: "",
            having: None,
            tail: "",
            out: |g| vec![g.g_value(), int(g.g.map(|x| g.n * 10 + x))],
        },
        shape!(
            "g, SUM(v) * 2 AS d",
            &["g", "d"],
            false,
            "d + g",
            |g| match (g.sum(), g.g) {
                (Some(s), Some(x)) => Key::Int(s * 2 + x),
                _ => Key::Null,
            },
            true,
            "",
            g_and_double_sum
        ),
        // 分页
        shape!(
            "g",
            &["g"],
            false,
            "SUM(v) * 2",
            sum_key,
            true,
            "LIMIT 2 OFFSET 1",
            just_g
        ),
        // 分组键在 SELECT 里改了名，ORDER BY 写的是它原本的列名 —— 这个列名
        // 对不上任何输出列，排序键此前取自"配对的那一行输入"（属于别的组）
        shape!("g AS k", &["k"], false, "g", g_key, false, "", just_g),
        shape!("g AS k", &["k"], false, "t.g", g_key, true, "", just_g),
        shape!(
            "g AS k, COUNT(*) AS c",
            &["k", "c"],
            false,
            "c",
            |g| Key::Int(g.n),
            true,
            "",
            g_count
        ),
        shape!(
            "g AS k, COUNT(*) AS c",
            &["k", "c"],
            false,
            "c",
            |g| Key::Int(g.n),
            true,
            "LIMIT 3",
            g_count
        ),
        Shape {
            select: "COUNT(*) AS c",
            cols: &["c"],
            from: "t",
            join: false,
            order: "g",
            key: g_key,
            desc: false,
            having_sql: "",
            having: None,
            tail: "",
            out: |g| vec![Value::Integer(g.n)],
        },
        // HAVING 里也是复合聚合表达式
        Shape {
            having_sql: "HAVING SUM(v) * 2 > 60",
            having: Some(Box::new(|g: &G| g.sum().is_some_and(|s| s * 2 > 60))),
            ..shape!("g", &["g"], false, "SUM(v) * 2", sum_key, true, "", just_g)
        },
        Shape {
            having_sql: "HAVING COUNT(*) > 0",
            having: Some(Box::new(|_: &G| true)),
            ..shape!(
                "g",
                &["g"],
                false,
                "COUNT(DISTINCT h) * 2",
                |g| Key::Int(g.h_seen.len() as i64 * 2),
                true,
                "",
                just_g
            )
        },
    ]
}

fn build_sql(shape: &Shape) -> String {
    format!(
        "SELECT {} FROM {} GROUP BY g {} ORDER BY {}{}, g {}",
        shape.select,
        shape.from,
        shape.having_sql,
        shape.order,
        if shape.desc { " DESC" } else { "" },
        shape.tail
    )
}

/// 原始行 → 每组统计量 → 期望行序。
fn expected(raw: &[(Option<i64>, Option<String>, Option<i64>)], shape: &Shape) -> Vec<Vec<Value>> {
    let mut groups: Vec<G> = Vec::new();
    for (g, h, v) in raw {
        if shape.join && !g.is_some_and(|x| (0..=5).contains(&x)) {
            continue;
        }
        let stats = match groups.iter_mut().find(|s| &s.g == g) {
            Some(s) => s,
            None => {
                groups.push(G {
                    g: *g,
                    ..G::default()
                });
                groups.last_mut().unwrap()
            }
        };
        stats.n += 1;
        if let Some(x) = v {
            stats.nn_v += 1;
            stats.sum += x;
            stats.min_v = Some(stats.min_v.map_or(*x, |m| m.min(*x)));
            stats.max_v = Some(stats.max_v.map_or(*x, |m| m.max(*x)));
        }
        if let Some(s) = h {
            stats.h_seen.insert(s.clone());
        }
    }
    if let Some(having) = &shape.having {
        groups.retain(|s| having(s));
    }
    // NULL 的位置: 升序在最前，降序在最后（与引擎的方言默认一致）
    let rank = |k: &Key| match k {
        Key::Null => {
            if shape.desc {
                2
            } else {
                0
            }
        }
        _ => 1,
    };
    groups.sort_by(|a, b| {
        let (ka, kb) = ((shape.key)(a), (shape.key)(b));
        let r = rank(&ka).cmp(&rank(&kb));
        if r != Ordering::Equal {
            return r;
        }
        let c = if matches!(ka, Key::Null) {
            Ordering::Equal
        } else {
            key_cmp(&ka, &kb)
        };
        let c = if shape.desc { c.reverse() } else { c };
        c.then_with(|| key_cmp(&g_key(a), &g_key(b)))
    });
    let out: Vec<Vec<Value>> = groups.iter().map(shape.out).collect();
    // 尾部的 LIMIT / OFFSET
    let (offset, limit) = match shape.tail {
        "" => (0, usize::MAX),
        t if t.starts_with("LIMIT ") && t.contains(" OFFSET ") => {
            let (l, o) = t["LIMIT ".len()..].split_once(" OFFSET ").unwrap();
            (o.parse().unwrap(), l.parse().unwrap())
        }
        t if t.starts_with("LIMIT ") => (0, t["LIMIT ".len()..].parse().unwrap()),
        other => panic!("unsupported tail {other}"),
    };
    out.into_iter().skip(offset).take(limit).collect()
}

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, h TEXT, v INT)")
        .unwrap();
    let mut chunk = String::new();
    for i in 0..600 {
        if !chunk.is_empty() {
            chunk.push(',');
        }
        let g = if i % 97 == 0 {
            "NULL".to_string()
        } else {
            (i % 6).to_string()
        };
        let h = if i % 23 == 0 {
            "NULL".to_string()
        } else {
            format!("'h{}'", i % 37)
        };
        let v = if i % 11 == 0 {
            "NULL".to_string()
        } else {
            ((i * 7) % 13).to_string()
        };
        chunk.push_str(&format!("({}, {g}, {h}, {v})", 1000 + i));
    }
    db.execute(&format!("INSERT INTO t VALUES {chunk}"))
        .unwrap();
    // 一个 SUM(v) 为 NULL 的组（v 全为 NULL）
    db.execute("INSERT INTO t VALUES (1, 99, 'hz', NULL), (2, 99, 'hz', NULL)")
        .unwrap();
    db.execute("CREATE TABLE d (k INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.execute("INSERT INTO d VALUES (0, 'a'), (1, 'b'), (2, 'c'), (3, 'd'), (4, 'e'), (5, 'f')")
        .unwrap();
    (dir, db)
}

type Raw = (Option<i64>, Option<String>, Option<i64>);

fn opt_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Null => None,
        Value::Integer(i) => Some(*i),
        other => panic!("not an integer: {other:?}"),
    }
}

fn opt_text(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::Text(s) => Some(s.as_str().to_string()),
        other => panic!("not text: {other:?}"),
    }
}

/// 原始行（`SELECT g, h, v FROM t`）—— oracle 的输入。
fn raw_rows(db: &Database) -> Vec<Raw> {
    db.query("SELECT g, h, v FROM t")
        .unwrap()
        .iter()
        .map(|r| (opt_i64(&r[0]), opt_text(&r[1]), opt_i64(&r[2])))
        .collect()
}

fn rows(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (cols, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a row result"));
    (cols.to_vec(), rows.to_vec())
}

fn check(db: &Database, raw: &[Raw], phase: &str) {
    for shape in shapes() {
        let sql = build_sql(&shape);
        let want = expected(raw, &shape);
        let (cols, got) = rows(db, &sql);
        // 隐藏列不能出现在结果里
        let want_cols: Vec<String> = shape.cols.iter().map(|c| c.to_string()).collect();
        assert_eq!(cols, want_cols, "[{phase}] `{sql}`: column names");
        assert_eq!(got, want, "[{phase}] `{sql}`: rows");
    }
    // 作为子查询
    let sql = "SELECT * FROM (SELECT g FROM t GROUP BY g ORDER BY SUM(v) * 2 DESC, g LIMIT 2 OFFSET 1) AS x";
    let want: Vec<Vec<Value>> = expected(
        raw,
        &shape!("g", &["g"], false, "SUM(v) * 2", sum_key, true, "", just_g),
    )
    .into_iter()
    .skip(1)
    .take(2)
    .collect();
    assert_eq!(
        rows(db, sql),
        (vec!["g".to_string()], want),
        "[{phase}] `{sql}`"
    );
}

#[test]
fn order_by_an_expression_on_a_grouped_query() {
    let (dir, db) = setup();
    let raw = raw_rows(&db);
    assert!(raw.len() >= 602, "{} raw rows", raw.len());

    check(&db, &raw, "write buffer");

    db.execute("CHECKPOINT").unwrap();
    check(&db, &raw, "after checkpoint");

    db.execute("CREATE INDEX idx_g ON t (g) USING COLUMN")
        .unwrap();
    check(&db, &raw, "with a column index");

    db.execute("BEGIN").unwrap();
    check(&db, &raw, "in a transaction");
    db.execute("COMMIT").unwrap();

    drop(db);
    let db = Database::open(dir.path()).unwrap();
    check(&db, &raw, "reopened");
}
