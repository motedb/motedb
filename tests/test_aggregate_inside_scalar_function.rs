//! 🔴 聚合嵌在标量函数里的查询 —— `COALESCE(SUM(x), 0)`、`ROUND(AVG(x), 2)`、
//! `ABS(SUM(x))`、`CAST(SUM(x) AS TEXT)`、`IFNULL(SUM(x), 0)`、
//! `LENGTH(MAX(s))` …
//!
//! 此前这些形状全部报 "Aggregate function SUM not yet implemented"（两种
//! 执行器模式下都是如此），带不带 GROUP BY 都一样: 按组求值的那个函数只把
//! CASE / 二元 / 一元运算当作"包着聚合的复合表达式"，标量函数包着聚合时
//! 被当成"分组键表达式"在代表行上逐行求值，求值器于是碰到了 SUM。
//! `SUM(x) IS NULL` 这类形式则被判成逐行表达式 —— 每个输入行返回一行。
//!
//! `COALESCE(SUM(x), 0)` 是"空表要 0 而不是 NULL"的标准写法。两种模式下
//! 都必须通过。
//!
//! 同一类问题的另外两处:
//! * `WHERE col = 字面量` + 复合聚合表达式（`SUM(a) + 1`、`SUM(a) IS NULL`）
//!   落到存储层的聚合快路径上，那条路径只认 `FUNC(col)` 形状的 SELECT 项，
//!   其余形状一个值都不产出 —— 返回一行零列（`[[]]`）;
//! * `HAVING SUM(a) IS NOT NULL` / `IN` / `BETWEEN` / `LIKE` 里的聚合不在
//!   SELECT 列表里时没被收集，求值失败后整组被丢掉（空结果）。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, k INT, a INT, f REAL, s TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO t VALUES
            (1, 1, 10, 0.25, 'x'),
            (2, 1, 20, 0.59, 'y'),
            (3, 2, 5, 1.5, 'x'),
            (4, 3, NULL, NULL, NULL)",
    )
    .unwrap();
    (dir, db)
}

fn canon(v: &Value) -> String {
    format!("{v:?}")
}

/// 每行 → 各列的 Debug 字符串（带类型标签: `Integer(0)` 与 `Float(0.0)` 可区分）。
fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| r.iter().map(canon).collect())
        .collect()
}

fn cols(db: &Database, sql: &str) -> Vec<String> {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (cols, _) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a row result"));
    cols.to_vec()
}

#[test]
fn scalar_functions_wrapping_an_aggregate() {
    let (_dir, db) = setup();
    for (expr, want) in [
        // (SELECT 表达式, 期望值)
        ("COALESCE(SUM(a), 0)", "Integer(35)"),
        ("IFNULL(SUM(a), 0)", "Integer(35)"),
        ("NVL(SUM(a), 0)", "Integer(35)"),
        ("ROUND(AVG(f), 2)", "Float(0.78)"),
        ("ABS(SUM(a))", "Integer(35)"),
        ("CAST(SUM(a) AS TEXT)", r#"Text(ArcString("35"))"#),
        ("UPPER(CAST(MAX(s) AS TEXT))", r#"Text(ArcString("Y"))"#),
        ("LENGTH(MAX(s))", "Integer(1)"),
        ("COALESCE(AVG(a), 0.0)", "Float(11.666666666666666)"),
        ("COALESCE(MAX(s), 'none')", r#"Text(ArcString("y"))"#),
        ("COALESCE(COUNT(*), 0)", "Integer(4)"),
        ("SUM(a) IS NULL", "Bool(false)"),
        ("MAX(s) IS NOT NULL", "Bool(true)"),
        ("SUM(a) IN (35, 36)", "Bool(true)"),
        ("SUM(a) BETWEEN 30 AND 40", "Bool(true)"),
        ("SUM(a) NOT BETWEEN 40 AND 50", "Bool(true)"),
        ("COALESCE(SUM(a) * 2, -1)", "Integer(70)"),
    ] {
        assert_eq!(
            rows(&db, &format!("SELECT {expr} FROM t")),
            vec![vec![want.to_string()]],
            "SELECT {expr} FROM t"
        );
    }
}

/// 空集上 COALESCE 给出替代值; 聚合整体只返回一行（不是每个输入行一行）。
#[test]
fn over_an_empty_set() {
    let (_dir, db) = setup();
    for (expr, want) in [
        ("COALESCE(SUM(a), 0)", "Integer(0)"),
        ("COALESCE(AVG(a), 0.0)", "Float(0.0)"),
        ("COALESCE(MAX(s), 'none')", r#"Text(ArcString("none"))"#),
        ("IFNULL(MIN(a), -1)", "Integer(-1)"),
        ("SUM(a) IS NULL", "Bool(true)"),
        ("COALESCE(SUM(a), 0) IS NULL", "Bool(false)"),
        ("ROUND(AVG(f), 2)", "Null"),
    ] {
        assert_eq!(
            rows(&db, &format!("SELECT {expr} FROM t WHERE k = 99")),
            vec![vec![want.to_string()]],
            "SELECT {expr} FROM t WHERE k = 99"
        );
    }
}

/// 带 WHERE、带 GROUP BY（组内全为 NULL 的组也算）、带 HAVING。
#[test]
fn with_where_group_by_and_having() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT COALESCE(SUM(a), 0), ROUND(AVG(f), 1) FROM t WHERE k = 1"
        ),
        vec![vec!["Integer(30)".to_string(), "Float(0.4)".to_string()]]
    );
    // k = 3 的组里 a / f / s 全是 NULL → COALESCE 给替代值。
    assert_eq!(
        rows(
            &db,
            "SELECT k, COALESCE(SUM(a), 0), ROUND(AVG(f), 1), COALESCE(MAX(s), 'none') \
             FROM t GROUP BY k ORDER BY k"
        ),
        vec![
            vec![
                "Integer(1)".to_string(),
                "Integer(30)".to_string(),
                "Float(0.4)".to_string(),
                r#"Text(ArcString("y"))"#.to_string(),
            ],
            vec![
                "Integer(2)".to_string(),
                "Integer(5)".to_string(),
                "Float(1.5)".to_string(),
                r#"Text(ArcString("x"))"#.to_string(),
            ],
            vec![
                "Integer(3)".to_string(),
                "Integer(0)".to_string(),
                "Null".to_string(),
                r#"Text(ArcString("none"))"#.to_string(),
            ],
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT k, COALESCE(SUM(a), 0) FROM t GROUP BY k HAVING SUM(a) IS NOT NULL ORDER BY k"
        ),
        vec![
            vec!["Integer(1)".to_string(), "Integer(30)".to_string()],
            vec!["Integer(2)".to_string(), "Integer(5)".to_string()],
        ]
    );
    assert_eq!(
        rows(&db, "SELECT COALESCE(SUM(a), 0) FROM t HAVING SUM(a) > 0"),
        vec![vec!["Integer(35)".to_string()]]
    );
    // 列名: 别名照常生效。
    assert_eq!(
        cols(
            &db,
            "SELECT COALESCE(SUM(a), 0) AS total, ROUND(AVG(f), 2) AS mean FROM t"
        ),
        vec!["total".to_string(), "mean".to_string()]
    );
    // ORDER BY 一个复合聚合表达式: NULL 组（k = 3）照常排在末尾。
    assert_eq!(
        rows(
            &db,
            "SELECT k, SUM(a) + 1 FROM t GROUP BY k ORDER BY SUM(a) + 1 DESC"
        ),
        vec![
            vec!["Integer(1)".to_string(), "Integer(31)".to_string()],
            vec!["Integer(2)".to_string(), "Integer(6)".to_string()],
            vec!["Integer(3)".to_string(), "Null".to_string()],
        ]
    );
}

/// HAVING 里聚合藏在 `IS NULL` / `IN` / `BETWEEN` / `LIKE` 之内，而且不在
/// SELECT 列表里。
#[test]
fn having_with_aggregates_inside_other_expressions() {
    let (_dir, db) = setup();
    let keys = |ks: &[i64]| -> Vec<Vec<String>> {
        ks.iter().map(|k| vec![format!("Integer({k})")]).collect()
    };
    for (having, want) in [
        ("HAVING SUM(a) IS NOT NULL", keys(&[1, 2])),
        ("HAVING SUM(a) IS NULL", keys(&[3])),
        ("HAVING SUM(a) IN (30, 5)", keys(&[1, 2])),
        ("HAVING SUM(a) NOT IN (5)", keys(&[1])),
        ("HAVING SUM(a) BETWEEN 6 AND 40", keys(&[1])),
        ("HAVING MAX(s) LIKE 'y'", keys(&[1])),
        ("HAVING MAX(s) LIKE 'x%'", keys(&[2])),
        ("HAVING MIN(s) IS NOT NULL", keys(&[1, 2])),
        ("HAVING COALESCE(SUM(a), 0) > 0", keys(&[1, 2])),
    ] {
        assert_eq!(
            rows(
                &db,
                &format!("SELECT k FROM t GROUP BY k {having} ORDER BY k")
            ),
            want,
            "{having}"
        );
    }
    // 没有 GROUP BY: 整表一组。
    assert_eq!(
        rows(
            &db,
            "SELECT COALESCE(SUM(a), 0) FROM t HAVING MAX(s) IS NOT NULL"
        ),
        vec![vec!["Integer(35)".to_string()]]
    );
    assert!(rows(
        &db,
        "SELECT COALESCE(SUM(a), 0) FROM t HAVING MAX(s) IS NULL"
    )
    .is_empty());
}

/// `WHERE col = 字面量` + 复合聚合表达式: 此前返回一行零列（`[[]]`）——
/// 写缓冲里的小表、落盘之后、重新打开之后都要给出同样的值。
#[test]
fn compound_aggregates_with_an_equality_where() {
    let (dir, db) = setup();
    check_compound_with_equality_where(&db);

    db.execute("CHECKPOINT").unwrap();
    check_compound_with_equality_where(&db);

    drop(db);
    let db = Database::open(dir.path()).unwrap();
    check_compound_with_equality_where(&db);
    // 过滤列上有列索引时走的是另一条快路径。
    db.execute("CREATE INDEX idx_k ON t (k) USING COLUMN")
        .unwrap();
    check_compound_with_equality_where(&db);
}

fn check_compound_with_equality_where(db: &Database) {
    for (expr, want) in [
        ("SUM(a) + 1", "Integer(31)"),
        ("1 + SUM(a)", "Integer(31)"),
        ("SUM(a) * 2", "Integer(60)"),
        ("-SUM(a)", "Integer(-30)"),
        ("COUNT(*) + SUM(a)", "Integer(32)"),
        ("COUNT(a) + COUNT(*)", "Integer(4)"),
        ("AVG(a) * 1.1", "Float(16.5)"),
        ("SUM(a) IS NULL", "Bool(false)"),
        ("MAX(s) IS NOT NULL", "Bool(true)"),
        ("SUM(a) IN (35, 36)", "Bool(false)"),
        ("SUM(a) IN (30, 36)", "Bool(true)"),
        ("SUM(a) BETWEEN 30 AND 40", "Bool(true)"),
        (
            "CASE WHEN SUM(a) > 20 THEN 'big' ELSE 'small' END",
            r#"Text(ArcString("big"))"#,
        ),
        ("MAX(s) || '!'", r#"Text(ArcString("y!"))"#),
        ("ROUND(SUM(f), 2)", "Float(0.84)"),
        ("COALESCE(SUM(a) * 2, -1)", "Integer(60)"),
    ] {
        assert_eq!(
            rows(db, &format!("SELECT {expr} FROM t WHERE k = 1")),
            vec![vec![want.to_string()]],
            "SELECT {expr} FROM t WHERE k = 1"
        );
    }
    // 空集、全 NULL 的组、复合 WHERE
    for (filter, expr, want) in [
        ("k = 99", "SUM(a) + 1", "Null"),
        ("k = 99", "SUM(a) + COUNT(*)", "Null"),
        ("k = 99", "COALESCE(SUM(a), 0)", "Integer(0)"),
        ("k = 3", "SUM(a) IS NULL", "Bool(true)"),
        ("k = 3", "MAX(s) IS NOT NULL", "Bool(false)"),
        ("k = 3", "COALESCE(SUM(a), 0) + 1", "Integer(1)"),
        ("k > 1", "SUM(a) + 1", "Integer(6)"),
        ("k = 1 AND id > 1", "SUM(a) + 1", "Integer(21)"),
    ] {
        assert_eq!(
            rows(db, &format!("SELECT {expr} FROM t WHERE {filter}")),
            vec![vec![want.to_string()]],
            "SELECT {expr} FROM t WHERE {filter}"
        );
    }
    // 多个复合项
    assert_eq!(
        rows(db, "SELECT SUM(a) + 1, MAX(s) || '!' FROM t WHERE k = 1"),
        vec![vec![
            "Integer(31)".to_string(),
            r#"Text(ArcString("y!"))"#.to_string()
        ]]
    );
    // 别名、排序、分页
    assert_eq!(
        rows(db, "SELECT SUM(a) + 1 AS x FROM t WHERE k = 1 ORDER BY x"),
        vec![vec!["Integer(31)".to_string()]]
    );
    assert_eq!(
        rows(db, "SELECT SUM(a) + 1 FROM t WHERE k = 1 LIMIT 1"),
        vec![vec!["Integer(31)".to_string()]]
    );
    assert!(rows(db, "SELECT SUM(a) + 1 FROM t WHERE k = 1 LIMIT 1 OFFSET 1").is_empty());
    // 绑定参数
    let r = db
        .execute_prepared(
            "SELECT SUM(a) + 1 FROM t WHERE k = ?",
            vec![Value::Integer(2)],
        )
        .unwrap()
        .materialize()
        .unwrap();
    assert_eq!(
        r.select_rows().map(|(_, rows)| rows.to_vec()),
        Some(vec![vec![Value::Integer(6)]])
    );
}

/// JOIN 上同样成立（连接 + 聚合的几条路径各自处理复合表达式）。
#[test]
fn on_a_join() {
    let (_dir, db) = setup();
    db.execute("CREATE TABLE g (k INT PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO g VALUES (1, 'one'), (2, 'two'), (9, 'nine')")
        .unwrap();
    let name = |v: &str| format!(r#"Text(ArcString("{v}"))"#);
    assert_eq!(
        rows(
            &db,
            "SELECT g.name, COALESCE(SUM(t.a), 0), ROUND(AVG(t.f), 2) \
             FROM t JOIN g ON t.k = g.k GROUP BY g.name ORDER BY g.name"
        ),
        vec![
            vec![
                name("one"),
                "Integer(30)".to_string(),
                "Float(0.42)".to_string()
            ],
            vec![
                name("two"),
                "Integer(5)".to_string(),
                "Float(1.5)".to_string()
            ],
        ]
    );
    // LEFT JOIN: g.k = 9 没有事实行 —— 一个全 NULL 的组，COALESCE 给出 0。
    assert_eq!(
        rows(
            &db,
            "SELECT g.name, COALESCE(SUM(t.a), 0) \
             FROM g LEFT JOIN t ON t.k = g.k GROUP BY g.name ORDER BY g.name"
        ),
        vec![
            vec![name("nine"), "Integer(0)".to_string()],
            vec![name("one"), "Integer(30)".to_string()],
            vec![name("two"), "Integer(5)".to_string()],
        ]
    );
}
