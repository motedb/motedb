//! 🔴 JOIN 上的聚合（逐行路径）曾经与引擎其余聚合路径语义不一致。
//!
//! `JOIN + GROUP BY` / `JOIN + 聚合` 在向量化路径不接手时走逐行累加器
//! （`executor/join.rs`）: 聚合落在 build 侧表、WHERE 同时涉及两张表、或
//! `MOTE_VEC=off`（默认配置下同样可达）。它曾经只维护 f64 一种状态:
//! * `SUM(int_col)` 返回 `Float`（其余路径返回 `Integer`），整数和超过
//!   2^53 时丢精度
//! * `MIN` / `MAX` 对 TEXT、DATE、TIMESTAMP 列恒为 `NULL`（非数值只累加
//!   非空计数）—— 值是错的，不只是类型
//! * `SUM(bool_col)` 返回 `Float(0.0)`（其余路径返回 true 的个数）
//!
//! oracle: 手算的期望值，带类型标签（`Integer(80)` 与 `Float(80.0)` 必须可
//! 区分）; 日期 / 时间戳的期望值取自基表行，不取自单表聚合。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

fn q(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn cell(db: &Database, sql: &str) -> Value {
    let rows = q(db, sql);
    assert_eq!(rows.len(), 1, "{sql}: expected exactly one row");
    rows[0][0].clone()
}

fn canon(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Integer(i) => format!("I:{i}"),
        Value::Float(f) => format!("F:{f}"),
        Value::Text(s) => format!("S:{}", s.as_str()),
        Value::Bool(b) => format!("B:{b}"),
        Value::Date(d) => format!("D:{}", d.days()),
        Value::Timestamp(t) => format!("T:{}", t.as_micros()),
        other => format!("{other:?}"),
    }
}

fn canon_row(r: &[Value]) -> String {
    r.iter().map(canon).collect::<Vec<_>>().join(" | ")
}

fn days_of(db: &Database, id: i64) -> i64 {
    match cell(db, &format!("SELECT made_on FROM items WHERE id = {id}")) {
        Value::Date(d) => d.days() as i64,
        other => panic!("items.made_on for id {id} is not a DATE: {other:?}"),
    }
}

/// items 6 行（label / 日期含 NULL），orders 7 行: item 1 被下单两次、
/// item 6 从未被下单、order 7 指向不存在的 item。
fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute(
        "CREATE TABLE items (
            id INT PRIMARY KEY, tier TEXT, label TEXT, made_on DATE, seen_at TIMESTAMP,
            amount INT, price REAL, flag BOOLEAN)",
    )
    .unwrap();
    db.execute(
        "INSERT INTO items VALUES
            (1, 'gold',   NULL,    '2026-01-05', '2026-01-05 08:00:00', 10,   1.5,  TRUE),
            (2, 'gold',   'beta',  '2026-02-01', '2026-02-01 09:30:00', 70,   2.5,  FALSE),
            (3, 'gold',   'alpha', '2026-03-09', '2026-03-09 23:59:59', 0,    0.25, TRUE),
            (4, 'silver', 'delta', '2026-01-20', '2026-01-20 00:00:01', 13,   4.0,  TRUE),
            (5, 'silver', 'gamma', '2026-04-11', '2026-04-11 12:00:00', 20,   1.0,  FALSE),
            (6, 'bronze', 'eps',   NULL,         NULL,                  NULL, NULL, NULL)",
    )
    .unwrap();
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, item_id INT, qty INT)")
        .unwrap();
    db.execute(
        "INSERT INTO orders VALUES
            (1, 1, 5), (2, 2, 1), (3, 3, 2), (4, 1, 4), (5, 4, 7), (6, 5, 3), (7, 99, 9)",
    )
    .unwrap();
    (dir, db)
}

/// gold 三件各出现一次（`o.id <> 4` 去掉 item 1 的第二次下单）:
/// amount 10 + 70 + 0、label {NULL, beta, alpha}、price 1.5 + 2.5 + 0.25、
/// flag {true, false, true}。
#[test]
fn ungrouped_aggregates_keep_their_value_types() {
    let (_dir, db) = setup();
    let d_min = canon(&cell(&db, "SELECT made_on FROM items WHERE id = 1"));
    let d_max = canon(&cell(&db, "SELECT made_on FROM items WHERE id = 3"));
    let t_min = canon(&cell(&db, "SELECT seen_at FROM items WHERE id = 1"));
    let t_max = canon(&cell(&db, "SELECT seen_at FROM items WHERE id = 3"));
    assert!(
        d_min.starts_with("D:") && t_max.starts_with("T:"),
        "{d_min} / {t_max}"
    );
    let days_sum = days_of(&db, 1) + days_of(&db, 2) + days_of(&db, 3);

    // WHERE 同时涉及两张表 → 向量化路径不接手
    let got = q(
        &db,
        "SELECT SUM(i.amount), MIN(i.amount), MAX(i.amount), AVG(i.amount), \
         MIN(i.label), MAX(i.label), COUNT(i.label), \
         MIN(i.made_on), MAX(i.made_on), MIN(i.seen_at), MAX(i.seen_at), \
         SUM(i.price), SUM(i.flag), SUM(i.made_on) \
         FROM orders o JOIN items i ON o.item_id = i.id \
         WHERE i.tier = 'gold' AND o.id <> 4",
    );
    assert_eq!(got.len(), 1);
    assert_eq!(
        canon_row(&got[0]),
        format!(
            "I:80 | I:0 | I:70 | F:{} | S:alpha | S:beta | I:2 | \
             {d_min} | {d_max} | {t_min} | {t_max} | F:4.25 | I:2 | I:{days_sum}",
            80.0 / 3.0
        ),
        "SUM(int) must be Integer, MIN/MAX must keep TEXT/DATE/TIMESTAMP"
    );
}

/// 分组键与聚合都在 build 侧（items）→ 向量化路径不接手。无订单的
/// bronze 组不出现。
#[test]
fn grouped_aggregates_over_the_build_side() {
    let (_dir, db) = setup();
    let d_gold = canon(&cell(&db, "SELECT made_on FROM items WHERE id = 3"));
    let d_silver = canon(&cell(&db, "SELECT made_on FROM items WHERE id = 5"));
    let t_gold = canon(&cell(&db, "SELECT seen_at FROM items WHERE id = 3"));
    let t_silver = canon(&cell(&db, "SELECT seen_at FROM items WHERE id = 5"));

    let got = q(
        &db,
        "SELECT i.tier, SUM(i.amount), MIN(i.label), MAX(i.made_on), MAX(i.seen_at) \
         FROM orders o JOIN items i ON o.item_id = i.id \
         WHERE o.id <> 4 GROUP BY i.tier ORDER BY i.tier",
    );
    let got: Vec<String> = got.iter().map(|r| canon_row(r)).collect();
    assert_eq!(
        got,
        vec![
            format!("S:gold | I:80 | S:alpha | {d_gold} | {t_gold}"),
            format!("S:silver | I:33 | S:delta | {d_silver} | {t_silver}"),
        ],
        "SUM(int) must be Integer, MIN/MAX must keep TEXT/DATE/TIMESTAMP"
    );
}

/// 带 HAVING 的同类查询（回归守卫: 这条形状不走逐行累加器）。
/// item 1 下单两次: 5 + 4。
#[test]
fn having_on_an_integer_sum() {
    let (_dir, db) = setup();
    let got = q(
        &db,
        "SELECT o.item_id, SUM(o.qty) FROM orders o JOIN items i ON o.item_id = i.id \
         GROUP BY o.item_id HAVING SUM(o.qty) > 4 ORDER BY o.item_id",
    );
    let got: Vec<String> = got.iter().map(|r| canon_row(r)).collect();
    assert_eq!(got, vec!["I:1 | I:9", "I:4 | I:7"]);
}

/// 连接结果为空 → 无分组聚合返回一行: COUNT 为 0，其余为 NULL。
#[test]
fn empty_join_product_returns_one_row() {
    let (_dir, db) = setup();
    let got = q(
        &db,
        "SELECT SUM(i.amount), AVG(i.amount), MIN(i.label), MAX(i.made_on), COUNT(i.label), COUNT(*) \
         FROM orders o JOIN items i ON o.item_id = i.id WHERE o.id < 0",
    );
    assert_eq!(got.len(), 1);
    assert_eq!(canon_row(&got[0]), "NULL | NULL | NULL | NULL | I:0 | I:0");
}

/// 非数值列上的 SUM / AVG（与默认模式下单表聚合一致: 文本计为 0）。
#[test]
fn sum_and_avg_of_text_fold_to_zero() {
    let (_dir, db) = setup();
    let got = q(
        &db,
        "SELECT SUM(i.label), AVG(i.label) FROM orders o JOIN items i ON o.item_id = i.id",
    );
    assert_eq!(canon_row(&got[0]), "I:0 | F:0");
    let grouped = q(
        &db,
        "SELECT i.tier, SUM(i.label), AVG(i.label) \
         FROM orders o JOIN items i ON o.item_id = i.id GROUP BY i.tier ORDER BY i.tier",
    );
    let grouped: Vec<String> = grouped.iter().map(|r| canon_row(r)).collect();
    assert_eq!(grouped, vec!["S:gold | I:0 | F:0", "S:silver | I:0 | F:0"]);
}

/// 整数和按整数累加: 3 × (2^52 + 1) = 13510798882111491（奇数且 > 2^53，
/// f64 无法精确表示）。build 侧表更小、聚合落在 build 侧。
#[test]
fn sum_of_integers_is_exact_beyond_f64_precision() {
    let (_dir, db) = setup();
    db.execute("CREATE TABLE big (id INT PRIMARY KEY, g INT, v INT)")
        .unwrap();
    db.execute("CREATE TABLE grp (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    for k in 0..12 {
        db.execute(&format!("INSERT INTO grp VALUES ({k}, 'g{k}')"))
            .unwrap();
    }
    db.execute(
        "INSERT INTO big VALUES \
         (1, 0, 4503599627370497), (2, 0, 4503599627370497), (3, 0, 4503599627370497)",
    )
    .unwrap();
    let got = q(
        &db,
        "SELECT g.name, SUM(b.v), MIN(b.v), MAX(b.v) \
         FROM big b JOIN grp g ON b.g = g.id WHERE g.id < 4 GROUP BY g.name",
    );
    assert_eq!(got.len(), 1);
    assert_eq!(
        canon_row(&got[0]),
        "S:g0 | I:13510798882111491 | I:4503599627370497 | I:4503599627370497"
    );
}
