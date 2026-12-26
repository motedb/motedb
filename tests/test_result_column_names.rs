//! 🔴 结果列名此前随执行路径变，而且有几处是错的（两种执行器模式下都有）:
//!
//! * `COUNT(DISTINCT g)` 叫 `COUNT(g)` —— `SELECT COUNT(g), COUNT(DISTINCT g)`
//!   返回两个同名列
//! * 向量化分组路径把 `t.g AS gg` 的别名丢掉（列名成了 `g`），并把 `t.g` 的
//!   表前缀剥掉; 逐行路径保留别名与前缀 —— 同一条查询开着 / 关着向量化
//!   执行器列名不同
//! * 含聚合的复合表达式用 Debug 转储当列名: `SUM(v) + 1` 叫
//!   `SUM(v) Add Integer(1)`，`CASE …` 叫 `Case { whens: [(BinaryOp { … })] … }`
//! * 无 FROM 的 SELECT、JOIN 的通用投影路径、派生表上: 普通表达式也叫 Debug
//!   转储（`BinaryOp { left: Column("t.id"), op: Add, … }`），而单表路径叫
//!   `expr_N`
//! * JOIN 快路径上 SELECT 列表里的表达式一律叫 `expr`、值恒为 NULL（见
//!   test_projection_expression_semantics）
//! * JOIN 的各条路径列名不一致: 哈希连接 / 主键连接 / 向量化分组 / 逐行聚合给
//!   不带表前缀的列名，通用路径（SELECT 里带表达式、计算键连接）留着表前缀 ——
//!   `SELECT t.g, d.label FROM t JOIN d ON t.g % 2 + 1 = d.k` 是 `[t.g, d.label]`，
//!   把 ON 换成 `t.g = d.k` 就是 `[g, label]`
//! * 单表分组路径与逐行路径对 `SELECT t.g, COUNT(*) … GROUP BY t.g` 的第一列也
//!   叫法不同（`g` 与 `t.g`）
//!
//! 约定（见 `QueryExecutor::default_select_column_name`）:
//! * 列 —— 照 SELECT 里书写的名字; 起了别名就是别名。FROM 是 JOIN 时列名不带
//!   表前缀（`SELECT t.id, d.label FROM t JOIN d …` → `id`, `label`）; 单表查询
//!   照书写的来（`SELECT t.id FROM t` → `t.id`）
//! * 含聚合的表达式 —— SQL 文本，DISTINCT 照写
//! * 其余表达式 —— `expr_<SELECT 序号>`
//!
//! 期望值逐条写死; 写缓冲里、CHECKPOINT 后、建了列索引三种布局，两种执行器
//! 模式下都必须一致。

use motedb::Database;
use tempfile::TempDir;

/// (SQL, 期望的列名)
const SHAPES: &[(&str, &[&str])] = &[
    // 聚合调用
    ("SELECT COUNT(*) FROM t", &["COUNT(*)"]),
    (
        "SELECT COUNT(id), SUM(v), AVG(f), MIN(h), MAX(ts) FROM t",
        &["COUNT(id)", "SUM(v)", "AVG(f)", "MIN(h)", "MAX(ts)"],
    ),
    (
        "SELECT COUNT(g), COUNT(DISTINCT g), SUM(DISTINCT v), AVG(DISTINCT v) FROM t",
        &[
            "COUNT(g)",
            "COUNT(DISTINCT g)",
            "SUM(DISTINCT v)",
            "AVG(DISTINCT v)",
        ],
    ),
    ("SELECT COUNT(DISTINCT g) AS nd FROM t", &["nd"]),
    ("SELECT COUNT(*) FROM t WHERE g = 1", &["COUNT(*)"]),
    (
        "SELECT COUNT(*) FROM t JOIN d ON t.g % 3 + 1 = d.k",
        &["COUNT(*)"],
    ),
    (
        "SELECT SUM(v), COUNT(*) FROM t WHERE h LIKE 'h1%'",
        &["SUM(v)", "COUNT(*)"],
    ),
    (
        "SELECT MIN(ts), MAX(ts), COUNT(DISTINCT ts) FROM t",
        &["MIN(ts)", "MAX(ts)", "COUNT(DISTINCT ts)"],
    ),
    // 含聚合的复合表达式: SQL 文本
    ("SELECT SUM(v) + 1 FROM t", &["SUM(v) + 1"]),
    ("SELECT SUM(v) + 1 AS s FROM t", &["s"]),
    (
        "SELECT SUM(v) * 2, MAX(v) - MIN(v), -SUM(v) FROM t",
        &["SUM(v) * 2", "MAX(v) - MIN(v)", "-SUM(v)"],
    ),
    ("SELECT ROUND(AVG(f), 2) FROM t", &["ROUND(AVG(f), 2)"]),
    (
        "SELECT COALESCE(SUM(v), 0) FROM t",
        &["COALESCE(SUM(v), 0)"],
    ),
    (
        "SELECT CASE WHEN SUM(v) > 0 THEN 1 ELSE 0 END FROM t",
        &["CASE WHEN SUM(v) > 0 THEN 1 ELSE 0 END"],
    ),
    (
        "SELECT CASE WHEN COUNT(*) > 0 THEN 'a' ELSE 'b' END AS x FROM t",
        &["x"],
    ),
    ("SELECT SUM(v) + 1 FROM t WHERE g = 1", &["SUM(v) + 1"]),
    (
        "SELECT COALESCE(SUM(v), 0), COUNT(DISTINCT h) FROM t GROUP BY g LIMIT 1",
        &["COALESCE(SUM(v), 0)", "COUNT(DISTINCT h)"],
    ),
    (
        "SELECT g, SUM(v + 1) FROM t GROUP BY g LIMIT 1",
        &["g", "SUM(v + 1)"],
    ),
    (
        "SELECT g, COUNT(*) * 10 + g AS x FROM t GROUP BY g LIMIT 1",
        &["g", "x"],
    ),
    // 普通表达式: expr_N
    ("SELECT ABS(v) FROM t LIMIT 1", &["expr_0"]),
    ("SELECT v + 1 AS a, g FROM t LIMIT 1", &["a", "g"]),
    ("SELECT 1 + 2", &["expr_0"]),
    ("SELECT -NULL", &["expr_0"]),
    ("SELECT UPPER('a')", &["expr_0"]),
    ("SELECT 2.5, 'txt'", &["expr_0", "expr_1"]),
    (
        "SELECT +g, -g, NOT g FROM t LIMIT 1",
        &["expr_0", "expr_1", "expr_2"],
    ),
    ("SELECT id + 1 FROM (SELECT id FROM t) AS x", &["expr_0"]),
    // 列: 照书写的名字
    ("SELECT t.id, t.h FROM t LIMIT 1", &["t.id", "t.h"]),
    ("SELECT DISTINCT g FROM t LIMIT 1", &["g"]),
    ("SELECT DISTINCT t.g FROM t LIMIT 1", &["t.g"]),
    (
        "SELECT DISTINCT COUNT(DISTINCT g), COUNT(g) FROM t",
        &["COUNT(DISTINCT g)", "COUNT(g)"],
    ),
    // 分组: 分组键的名字照 SELECT 里写的来
    ("SELECT g, COUNT(*) FROM t GROUP BY g", &["g", "COUNT(*)"]),
    (
        "SELECT g, COUNT(*) FROM t GROUP BY g LIMIT 1",
        &["g", "COUNT(*)"],
    ),
    (
        "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY g LIMIT 1",
        &["g", "COUNT(*)"],
    ),
    (
        "SELECT g, COUNT(*) FROM t GROUP BY g HAVING COUNT(*) > 0 LIMIT 1",
        &["g", "COUNT(*)"],
    ),
    (
        "SELECT t.g, COUNT(*) FROM t GROUP BY t.g",
        &["t.g", "COUNT(*)"],
    ),
    (
        "SELECT t.g, COUNT(*) FROM t GROUP BY t.g LIMIT 1",
        &["t.g", "COUNT(*)"],
    ),
    (
        "SELECT t.g, COUNT(*) FROM t GROUP BY t.g ORDER BY t.g LIMIT 1",
        &["t.g", "COUNT(*)"],
    ),
    (
        "SELECT t.g, COUNT(*) FROM t GROUP BY t.g HAVING COUNT(*) > 0 LIMIT 1",
        &["t.g", "COUNT(*)"],
    ),
    (
        "SELECT t.g, COUNT(*) FROM t GROUP BY g LIMIT 1",
        &["t.g", "COUNT(*)"],
    ),
    (
        "SELECT g, COUNT(*) FROM t GROUP BY t.g LIMIT 1",
        &["g", "COUNT(*)"],
    ),
    (
        "SELECT t.g, COUNT(*) FROM t WHERE t.v > 1 GROUP BY t.g LIMIT 1",
        &["t.g", "COUNT(*)"],
    ),
    (
        "SELECT t.g, SUM(t.v) FROM t GROUP BY t.g LIMIT 1",
        &["t.g", "SUM(t.v)"],
    ),
    (
        "SELECT t.h, COUNT(*) FROM t GROUP BY t.h LIMIT 1",
        &["t.h", "COUNT(*)"],
    ),
    (
        "SELECT t.ts, COUNT(*) FROM t GROUP BY t.ts LIMIT 1",
        &["t.ts", "COUNT(*)"],
    ),
    (
        "SELECT t.g AS gg, COUNT(*) FROM t GROUP BY t.g LIMIT 1",
        &["gg", "COUNT(*)"],
    ),
    (
        "SELECT t.g AS gg, COUNT(*) FROM t GROUP BY t.g",
        &["gg", "COUNT(*)"],
    ),
    (
        "SELECT g AS gg, SUM(v) AS s FROM t GROUP BY g",
        &["gg", "s"],
    ),
    (
        "SELECT g AS gg, SUM(v) AS s FROM t GROUP BY g LIMIT 1",
        &["gg", "s"],
    ),
    (
        "SELECT g AS gg, SUM(v) AS s FROM t GROUP BY gg LIMIT 1",
        &["gg", "s"],
    ),
    ("SELECT COUNT(*) FROM t GROUP BY t.g LIMIT 1", &["COUNT(*)"]),
    (
        "SELECT t.g, t.v, COUNT(*) FROM t GROUP BY t.g, t.v LIMIT 1",
        &["t.g", "t.v", "COUNT(*)"],
    ),
    (
        "SELECT g, COUNT(DISTINCT h) FROM t GROUP BY g LIMIT 1",
        &["g", "COUNT(DISTINCT h)"],
    ),
    (
        "SELECT g, COUNT(DISTINCT h) FROM t GROUP BY g",
        &["g", "COUNT(DISTINCT h)"],
    ),
    (
        "SELECT h, COUNT(DISTINCT g), COUNT(g) FROM t GROUP BY h",
        &["h", "COUNT(DISTINCT g)", "COUNT(g)"],
    ),
    (
        "SELECT SUM(DISTINCT v) FROM t GROUP BY g",
        &["SUM(DISTINCT v)"],
    ),
    (
        "SELECT g % 3 AS k, COUNT(*) FROM t GROUP BY k LIMIT 2",
        &["k", "COUNT(*)"],
    ),
    (
        "SELECT g % 3, COUNT(*) FROM t GROUP BY g % 3",
        &["g % 3", "COUNT(*)"],
    ),
    // 复合聚合旁边的分组键表达式 —— 同一个名字（拆分路径的内外两层）
    (
        "SELECT g % 3, SUM(v) + 1 FROM t GROUP BY g % 3",
        &["g % 3", "SUM(v) + 1"],
    ),
    (
        "SELECT g, SUM(v) + 1, 1 FROM t GROUP BY g",
        &["g", "SUM(v) + 1", "expr_2"],
    ),
    (
        "SELECT COUNT(DISTINCT h) FROM t GROUP BY v ORDER BY COUNT(DISTINCT h) DESC LIMIT 1",
        &["COUNT(DISTINCT h)"],
    ),
    (
        "SELECT v, COUNT(DISTINCT h) AS dh FROM t GROUP BY v HAVING COUNT(DISTINCT h) > 30 \
         ORDER BY dh DESC LIMIT 1",
        &["v", "dh"],
    ),
    (
        "SELECT v, COUNT(DISTINCT h) AS dh, COUNT(h) AS c FROM t GROUP BY v \
         ORDER BY COUNT(DISTINCT h) DESC, COUNT(h) LIMIT 1",
        &["v", "dh", "c"],
    ),
    (
        "SELECT v FROM t GROUP BY v HAVING SUM(v) * 2 > 100 ORDER BY SUM(v) * 2 DESC LIMIT 1",
        &["v"],
    ),
    // ORDER BY 表达式变成的隐藏列不能出现在结果里
    (
        "SELECT g FROM t GROUP BY g ORDER BY SUM(v) * 2 DESC LIMIT 1",
        &["g"],
    ),
    (
        "SELECT g AS k FROM t GROUP BY g ORDER BY g DESC LIMIT 1",
        &["k"],
    ),
    ("SELECT g FROM t GROUP BY g ORDER BY -g LIMIT 1", &["g"]),
    // 连接
    (
        "SELECT d.label, COUNT(*) FROM t JOIN d ON t.g % 3 + 1 = d.k GROUP BY d.label LIMIT 1",
        &["label", "COUNT(*)"],
    ),
    (
        "SELECT d.label AS l, COUNT(*) AS c FROM t JOIN d ON t.g % 3 + 1 = d.k GROUP BY d.label \
         LIMIT 1",
        &["l", "c"],
    ),
    (
        "SELECT label AS l, COUNT(*) AS c FROM t JOIN d ON t.g % 3 + 1 = d.k GROUP BY l LIMIT 1",
        &["l", "c"],
    ),
    (
        "SELECT t.g, d.label FROM t JOIN d ON t.g % 3 + 1 = d.k LIMIT 1",
        &["g", "label"],
    ),
    (
        // 等值连接走哈希连接快路径，计算键连接走通用路径: 列名相同
        "SELECT t.g, d.label FROM t JOIN d ON t.g = d.k LIMIT 1",
        &["g", "label"],
    ),
    (
        "SELECT t.g, d.label, SUM(t.v) FROM t JOIN d ON t.g % 3 + 1 = d.k GROUP BY t.g, d.label \
         LIMIT 1",
        &["g", "label", "SUM(t.v)"],
    ),
    (
        "SELECT g, label, SUM(v) FROM t JOIN d ON t.g % 3 + 1 = d.k GROUP BY g, label LIMIT 1",
        &["g", "label", "SUM(v)"],
    ),
    (
        "SELECT d.label, COUNT(DISTINCT t.g) FROM t JOIN d ON t.g % 3 + 1 = d.k GROUP BY d.label \
         LIMIT 1",
        &["label", "COUNT(DISTINCT t.g)"],
    ),
    (
        "SELECT t.id, d.label FROM t JOIN d ON t.g % 3 + 1 = d.k LIMIT 1",
        &["id", "label"],
    ),
    (
        "SELECT id, label FROM t JOIN d ON t.g % 3 + 1 = d.k LIMIT 1",
        &["id", "label"],
    ),
    (
        "SELECT h, COUNT(*) FROM t JOIN d ON t.g % 3 + 1 = d.k GROUP BY h LIMIT 1",
        &["h", "COUNT(*)"],
    ),
    (
        "SELECT h AS x, COUNT(*) FROM t JOIN d ON t.g % 3 + 1 = d.k GROUP BY h LIMIT 1",
        &["x", "COUNT(*)"],
    ),
    (
        "SELECT SUM(t.v), MIN(d.label) FROM t JOIN d ON t.g % 3 + 1 = d.k",
        &["SUM(t.v)", "MIN(d.label)"],
    ),
    (
        "SELECT x.g, COUNT(*) AS c FROM t AS x GROUP BY x.g LIMIT 1",
        &["x.g", "c"],
    ),
    (
        "SELECT x.g AS gg, SUM(x.v) AS s FROM t AS x GROUP BY x.g LIMIT 1",
        &["gg", "s"],
    ),
    // JOIN 上 SELECT 列表里的表达式（此前叫 `expr`、值恒为 NULL）
    (
        "SELECT t.id + 1, d.label FROM t JOIN d ON t.g % 3 + 1 = d.k LIMIT 1",
        &["expr_0", "label"],
    ),
    (
        "SELECT b.id, t.id * 2 FROM t JOIN t AS b ON b.id = t.id LIMIT 1",
        &["id", "expr_1"],
    ),
    (
        "SELECT t.id + u.amt FROM t JOIN u ON u.k = t.id LIMIT 1",
        &["expr_0"],
    ),
    (
        "SELECT t.id + u.amt AS s, ABS(u.amt) FROM t JOIN u ON u.k = t.id LIMIT 1",
        &["s", "expr_1"],
    ),
];

fn columns(db: &Database, sql: &str) -> Vec<String> {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (cols, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a row result"));
    // 列名隐藏列不能泄漏到结果里; 每行的值个数必须等于列数
    for row in rows {
        assert_eq!(row.len(), cols.len(), "{sql}: row width vs column count");
    }
    cols.to_vec()
}

#[test]
fn result_column_names_follow_one_convention_on_every_path() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, h TEXT, v INT, f REAL, ts TIMESTAMP)")
        .unwrap();
    db.execute("CREATE TABLE d (k INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.execute("CREATE TABLE u (k INT PRIMARY KEY, amt INT)")
        .unwrap();
    let mut chunk = String::new();
    for i in 0..600 {
        if !chunk.is_empty() {
            chunk.push(',');
        }
        let g = if i % 23 == 0 {
            "NULL".to_string()
        } else {
            (i % 200).to_string()
        };
        let h = if i % 41 == 0 {
            "NULL".to_string()
        } else {
            format!("'h{}'", i % 37)
        };
        chunk.push_str(&format!(
            "({}, {g}, {h}, {}, 0.5, '2026-01-01T00:00:00')",
            i,
            i % 7
        ));
    }
    db.execute(&format!("INSERT INTO t VALUES {chunk}"))
        .unwrap();
    db.execute("INSERT INTO d VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .unwrap();
    let mut u = String::new();
    for k in 0..200 {
        if k > 0 {
            u.push(',');
        }
        u.push_str(&format!("({k}, {})", k * 10));
    }
    db.execute(&format!("INSERT INTO u VALUES {u}")).unwrap();

    check(&db, "write buffer");
    db.execute("CHECKPOINT").unwrap();
    check(&db, "after checkpoint");
    db.execute("CREATE INDEX idx_g ON t (g) USING COLUMN")
        .unwrap();
    check(&db, "with a column index");
}

fn check(db: &Database, phase: &str) {
    for &(sql, want) in SHAPES {
        let want: Vec<String> = want.iter().map(|s| s.to_string()).collect();
        assert_eq!(columns(db, sql), want, "[{phase}] `{sql}`");
    }
}
