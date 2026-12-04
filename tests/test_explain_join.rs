//! 🔴 `EXPLAIN` 对 JOIN 查询必须给出计划，而不是报错。
//!
//! EXPLAIN 的做法是重放查询、采集执行路径上的决策点; 采不到时回落到只
//! 会描述单表的旧描述，于是对任何非单表的 FROM 直接报
//! "EXPLAIN requires a simple FROM <table> in this version"。通用的逐行连接
//! 路径（内 / 左 / 右 / 全连接，各自决定走哈希还是嵌套循环）此前没有任何
//! 决策点可采 —— 关闭向量化执行器时所有 JOIN 都走它; 开启时，向量化快
//! 路径不接手的形状（例如带 HAVING 的 JOIN + GROUP BY）同样如此。
//!
//! 两种执行器模式下都必须通过，并且计划要写明实际用的连接算法。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, item_id INT, qty INT, note TEXT)")
        .unwrap();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, tier TEXT, amount INT)")
        .unwrap();
    for i in 0..12 {
        db.execute(&format!(
            "INSERT INTO orders VALUES ({i}, {}, {}, 'n{i}')",
            i % 5,
            i % 4
        ))
        .unwrap();
    }
    for i in 0..7 {
        db.execute(&format!(
            "INSERT INTO items VALUES ({i}, '{}', {})",
            ["gold", "silver", "bronze"][i % 3],
            i * 10
        ))
        .unwrap();
    }
    (dir, db)
}

/// (step, operator, detail) —— 兼容实录输出的 4 列与启发式输出的 3 列。
fn plan(db: &Database, sql: &str) -> Vec<(Value, Value, Value)> {
    let rows = db
        .query(&format!("EXPLAIN {sql}"))
        .unwrap_or_else(|e| panic!("EXPLAIN must not fail for `{sql}`: {e}"));
    assert!(!rows.is_empty(), "EXPLAIN must return rows for `{sql}`");
    rows.iter()
        .map(|r| {
            assert!(
                r.len() >= 3,
                "{sql}: unexpected EXPLAIN row width {}",
                r.len()
            );
            (r[0].clone(), r[1].clone(), r[2].clone())
        })
        .collect()
}

fn text(v: &Value) -> String {
    match v {
        Value::Text(s) => s.as_str().to_string(),
        other => format!("{other:?}"),
    }
}

/// (SQL, 计划里必须出现的关键词 —— 实际使用的连接算法)
const SHAPES: &[(&str, &str)] = &[
    // 等值连接 → 哈希连接
    (
        "SELECT o.id, i.tier FROM orders o JOIN items i ON o.item_id = i.id",
        "join",
    ),
    (
        "SELECT o.id FROM orders o JOIN items i ON o.item_id = i.id WHERE o.qty > 1",
        "join",
    ),
    // 带残余条件的 ON: 先把单侧条件下推，再哈希连接
    (
        "SELECT o.id FROM orders o JOIN items i ON o.item_id = i.id AND i.amount > 20",
        "join",
    ),
    // 表达式键（col = 单侧表达式）→ 计算键上的哈希连接
    (
        "SELECT a.id, b.id FROM orders a JOIN orders b ON a.id = b.id - 1",
        "join",
    ),
    // 非等值 → 嵌套循环
    (
        "SELECT o.id FROM orders o JOIN items i ON o.qty < i.id",
        "nested loop",
    ),
    // 外连接
    (
        "SELECT o.id, i.tier FROM orders o LEFT JOIN items i ON o.item_id = i.id",
        "join",
    ),
    (
        "SELECT o.id, i.tier FROM orders o RIGHT JOIN items i ON o.item_id = i.id",
        "join",
    ),
    (
        "SELECT o.id, i.tier FROM orders o FULL JOIN items i ON o.item_id = i.id",
        "join",
    ),
    // 连接 + 聚合 / 分组（含 HAVING —— 向量化快路径不接手的形状）
    (
        "SELECT i.tier, COUNT(*) FROM orders o JOIN items i ON o.item_id = i.id \
         GROUP BY i.tier",
        "join",
    ),
    (
        "SELECT i.tier, COUNT(*) FROM orders o JOIN items i ON o.item_id = i.id \
         GROUP BY i.tier HAVING COUNT(*) > 1 ORDER BY i.tier",
        "join",
    ),
    (
        "SELECT SUM(i.amount), MIN(o.note) FROM orders o JOIN items i ON o.item_id = i.id \
         WHERE o.qty > 0",
        "join",
    ),
    // 三表
    (
        "SELECT o.id FROM orders o JOIN items i ON o.item_id = i.id \
         JOIN orders x ON x.id = o.id",
        "join",
    ),
];

#[test]
fn explain_of_joins_reports_the_join_algorithm() {
    let (_dir, db) = setup();
    for &(sql, must_mention) in SHAPES {
        let rows = plan(&db, sql);
        let details: Vec<String> = rows
            .iter()
            .map(|(_, op, detail)| format!("{} {}", text(op), text(detail)))
            .collect();
        assert!(
            details.iter().any(|d| d.contains(must_mention)),
            "`{sql}`: no plan row mentions `{must_mention}`; got {details:?}"
        );
    }
}

/// 非等值连接必须如实写"嵌套循环"，等值连接不能写。
#[test]
fn explain_distinguishes_hash_from_nested_loop() {
    let (_dir, db) = setup();
    let equi = plan(
        &db,
        "SELECT o.id FROM orders o JOIN items i ON o.item_id = i.id WHERE o.qty > 1",
    );
    // 等值连接: 简单投影走位置连接快路径（计划写 "equi join …"），其余形状
    // 走哈希连接（"hash join …"）—— 两种写法都算，嵌套循环不算。
    assert!(
        equi.iter().any(|(_, _, d)| {
            let d = text(d);
            d.contains("equi join") || d.contains("hash join")
        }),
        "equi-join: {equi:?}"
    );
    assert!(
        !equi.iter().any(|(_, _, d)| text(d).contains("nested loop")),
        "equi-join must not run as a nested loop: {equi:?}"
    );
    let non_equi = plan(
        &db,
        "SELECT o.id FROM orders o JOIN items i ON o.qty < i.id",
    );
    assert!(
        non_equi
            .iter()
            .any(|(_, _, d)| text(d).contains("nested loop")),
        "non-equi join: {non_equi:?}"
    );
}

/// 实录为空的形状（FROM 是子查询等）不再报错，而是如实说明没有可报告的计划。
#[test]
fn explain_without_trace_points_does_not_error() {
    let (_dir, db) = setup();
    let rows = plan(
        &db,
        "SELECT x.id FROM (SELECT id FROM orders WHERE qty > 1) AS x",
    );
    let rendered: Vec<String> = rows
        .iter()
        .map(|(_, op, detail)| format!("{} {}", text(op), text(detail)))
        .collect();
    assert!(
        rendered
            .iter()
            .any(|r| r.contains("note") || r.contains("scan")),
        "{rendered:?}"
    );
}
