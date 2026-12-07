//! 🔴 `*` 与别的项并列时的结果（两种执行器模式下都有，已发布的 0.18.5 上
//! 同样复现）。
//!
//! `SELECT *, id + 1 AS n FROM t`、`SELECT *, BM25_SCORE(…) AS score FROM …
//! ORDER BY score DESC`（文档 docs/06 里的写法）、`SELECT *, ROW_NUMBER()
//! OVER (…) AS rn FROM t`。此前没有哪条执行路径展开这样的 `*`:
//!
//! * 结果的列名是 `["*", "n"]`，而每行的值只有星号覆盖的那几列 —— `n` 整列
//!   丢失，`SELECT *, 1 / 0 AS x` 里的表达式根本不求值
//! * 当成派生表再取 `n`（`SELECT n FROM (SELECT *, id + 1 AS n FROM t) x`），
//!   取到的是第一列的值
//! * JOIN 上 `SELECT *, d.label FROM t JOIN d …` 的 `*` 是一列 NULL
//! * `SELECT *, COUNT(*) … GROUP BY g` 报错之外，其余形状都是静默的错误数据
//!
//! `t.*` 则是解析错误（"Expected identifier"）。
//!
//! 现在 SELECT 的两个入口（`execute_select_internal` /
//! `execute_select_streaming_ref`）把与其他项并列的 `*` 和每个 `t.*` 按 FROM
//! 里的顺序换成具体的列（`QueryExecutor::expand_stars`）; 单独一个 `*` 保持
//! 原样。列名: FROM 只有一个数据源时与 `SELECT *` 相同（不带前缀），JOIN 上
//! 与 JOIN 的约定相同（不带表前缀）。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

type Rows = Vec<Vec<Value>>;

fn i(v: i64) -> Value {
    Value::Integer(v)
}

fn text(v: &str) -> Value {
    Value::text(v.to_string())
}

fn query(db: &Database, sql: &str) -> Result<Rows, motedb::MoteDBError> {
    let r = db.execute(sql)?.materialize()?;
    let (cols, rows) = r
        .select_rows()
        .ok_or_else(|| motedb::MoteDBError::Query("not a row result".to_string()))?;
    for row in rows {
        assert_eq!(
            row.len(),
            cols.len(),
            "{sql}: row width vs column count: {cols:?} vs {row:?}"
        );
    }
    Ok(rows.to_vec())
}

fn run(db: &Database, sql: &str) -> (Vec<String>, Rows) {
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

fn err(db: &Database, sql: &str) -> String {
    match query(db, sql) {
        Ok(rows) => panic!("{sql}: expected an error, got {rows:?}"),
        Err(e) => e.to_string(),
    }
}

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT, s TEXT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 1, 10, 'a'), (2, 2, 20, 'b'), (3, 3, NULL, NULL)")
        .unwrap();
    db.execute("CREATE TABLE d (k INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.execute("INSERT INTO d VALUES (1, 'x'), (2, 'y')")
        .unwrap();
    (dir, db)
}

/// 写缓冲里、CHECKPOINT 后、建了列索引 —— 三种布局结果相同。
fn phases(db: &Database, check: impl Fn(&Database, &str)) {
    check(db, "write buffer");
    db.execute("CHECKPOINT").unwrap();
    check(db, "after checkpoint");
    db.execute("CREATE INDEX idx_g ON t (g) USING COLUMN")
        .unwrap();
    check(db, "with a column index");
}

/// `t` 的三行，`SELECT * FROM t ORDER BY id` 的结果。
fn rows_1_2_3() -> Rows {
    vec![
        vec![i(1), i(1), i(10), text("a")],
        vec![i(2), i(2), i(20), text("b")],
        vec![i(3), i(3), Value::Null, Value::Null],
    ]
}

/// `rows_1_2_3()` 的每一行后面接上该行第 `col` 列的值（`SELECT *, c FROM t`）。
fn star_plus(col: usize) -> Rows {
    rows_1_2_3()
        .into_iter()
        .map(|r| {
            let mut row = r.clone();
            row.push(r[col].clone());
            row
        })
        .collect()
}

#[test]
fn a_star_next_to_other_items_expands_to_the_table_columns() {
    let (_dir, db) = setup();
    phases(&db, |db, phase| {
        for (sql, want_cols, want_rows) in [
            // 此前: 列名 ["*", "n"], 每行 4 个值 —— n 整列丢失
            (
                "SELECT *, id + 1 AS n FROM t ORDER BY id",
                vec!["id", "g", "v", "s", "n"],
                vec![
                    vec![i(1), i(1), i(10), text("a"), i(2)],
                    vec![i(2), i(2), i(20), text("b"), i(3)],
                    vec![i(3), i(3), Value::Null, Value::Null, i(4)],
                ],
            ),
            // 文档里的形状: ORDER BY 别名列
            (
                "SELECT *, id * 10 AS score FROM t ORDER BY score DESC LIMIT 2",
                vec!["id", "g", "v", "s", "score"],
                vec![
                    vec![i(3), i(3), Value::Null, Value::Null, i(30)],
                    vec![i(2), i(2), i(20), text("b"), i(20)],
                ],
            ),
            // 星号不在最前面
            (
                "SELECT id, * FROM t ORDER BY id",
                vec!["id", "id", "g", "v", "s"],
                vec![
                    vec![i(1), i(1), i(1), i(10), text("a")],
                    vec![i(2), i(2), i(2), i(20), text("b")],
                    vec![i(3), i(3), i(3), Value::Null, Value::Null],
                ],
            ),
            (
                "SELECT g, *, id FROM t WHERE id = 1",
                vec!["g", "id", "g", "v", "s", "id"],
                vec![vec![i(1), i(1), i(1), i(10), text("a"), i(1)]],
            ),
            // 序号 ORDER BY 指向展开后的列
            (
                "SELECT *, id FROM t ORDER BY 1 DESC",
                vec!["id", "g", "v", "s", "id"],
                vec![
                    vec![i(3), i(3), Value::Null, Value::Null, i(3)],
                    vec![i(2), i(2), i(20), text("b"), i(2)],
                    vec![i(1), i(1), i(10), text("a"), i(1)],
                ],
            ),
            (
                "SELECT DISTINCT *, g FROM t ORDER BY id",
                vec!["id", "g", "v", "s", "g"],
                vec![
                    vec![i(1), i(1), i(10), text("a"), i(1)],
                    vec![i(2), i(2), i(20), text("b"), i(2)],
                    vec![i(3), i(3), Value::Null, Value::Null, i(3)],
                ],
            ),
            // 窗口函数 —— 最常见的混合星号写法
            (
                "SELECT *, ROW_NUMBER() OVER (ORDER BY id DESC) AS rn FROM t ORDER BY rn",
                vec!["id", "g", "v", "s", "rn"],
                vec![
                    vec![i(3), i(3), Value::Null, Value::Null, i(1)],
                    vec![i(2), i(2), i(20), text("b"), i(2)],
                    vec![i(1), i(1), i(10), text("a"), i(3)],
                ],
            ),
            // 派生表里: 此前取到的 n 是第一列的值
            (
                "SELECT n FROM (SELECT *, id + 1 AS n FROM t) AS x ORDER BY n",
                vec!["n"],
                vec![vec![i(2)], vec![i(3)], vec![i(4)]],
            ),
            (
                "SELECT * FROM (SELECT *, id FROM t) x ORDER BY id",
                vec!["id", "g", "v", "s", "id"],
                star_plus(0),
            ),
            (
                "SELECT COUNT(*) FROM (SELECT *, id FROM t) x",
                vec!["COUNT(*)"],
                vec![vec![i(3)]],
            ),
            (
                "SELECT *, g FROM (SELECT id, g FROM t WHERE g < 3) AS s ORDER BY id",
                vec!["id", "g", "g"],
                vec![vec![i(1), i(1), i(1)], vec![i(2), i(2), i(2)]],
            ),
            // CTE 引用在执行前已改写成派生表
            (
                "WITH c AS (SELECT id, g FROM t) SELECT *, 1 AS c FROM c ORDER BY id",
                vec!["id", "g", "c"],
                vec![
                    vec![i(1), i(1), i(1)],
                    vec![i(2), i(2), i(1)],
                    vec![i(3), i(3), i(1)],
                ],
            ),
            // 表别名
            (
                "SELECT *, g AS g2 FROM t AS x WHERE g > 1 ORDER BY id",
                vec!["id", "g", "v", "s", "g2"],
                vec![
                    vec![i(2), i(2), i(20), text("b"), i(2)],
                    vec![i(3), i(3), Value::Null, Value::Null, i(3)],
                ],
            ),
            (
                "SELECT *, id FROM t UNION ALL SELECT *, id + 100 AS n FROM t ORDER BY 1, 5",
                vec!["id", "g", "v", "s", "id"],
                vec![
                    vec![i(1), i(1), i(10), text("a"), i(1)],
                    vec![i(1), i(1), i(10), text("a"), i(101)],
                    vec![i(2), i(2), i(20), text("b"), i(2)],
                    vec![i(2), i(2), i(20), text("b"), i(102)],
                    vec![i(3), i(3), Value::Null, Value::Null, i(3)],
                    vec![i(3), i(3), Value::Null, Value::Null, i(103)],
                ],
            ),
        ] {
            let (cols, rows) = run(db, sql);
            let want_cols: Vec<String> = want_cols.into_iter().map(String::from).collect();
            assert_eq!(cols, want_cols, "[{phase}] `{sql}`: columns");
            assert_eq!(rows, want_rows, "[{phase}] `{sql}`: rows");
        }

        // 此前表达式根本不求值（列名 ["*", "x"]，3 行 NULL 以外的值都没有）
        let e = err(db, "SELECT *, 1 / 0 AS x FROM t");
        assert!(e.to_lowercase().contains("zero"), "[{phase}] `{e}`");
        let e = err(db, "SELECT *, nosuch FROM t");
        assert!(e.contains("not found"), "[{phase}] `{e}`");
        // GROUP BY 查询保持原样: 仍然是错误，而不是带着非聚合列的结果
        let e = err(db, "SELECT *, COUNT(*) FROM t GROUP BY g");
        assert!(e.contains("not allowed with GROUP BY"), "[{phase}] `{e}`");
        // 单独一个星号不受影响
        assert_eq!(
            query(db, "SELECT * FROM t ORDER BY id").unwrap(),
            rows_1_2_3()
        );
        assert_eq!(
            query(db, "SELECT * FROM t WHERE id = 1").unwrap(),
            rows_1_2_3()[..1].to_vec()
        );
    });
}

/// `INSERT INTO … SELECT *, expr`: 插进去的是展开后的列。
#[test]
fn insert_from_a_mixed_star_select() {
    let (_dir, db) = setup();
    db.execute("CREATE TABLE t2 (id INT PRIMARY KEY, g INT, v INT, s TEXT, n INT)")
        .unwrap();
    db.execute("INSERT INTO t2 SELECT *, id + 1 AS n FROM t")
        .unwrap();
    assert_eq!(
        query(&db, "SELECT * FROM t2 ORDER BY id").unwrap(),
        vec![
            vec![i(1), i(1), i(10), text("a"), i(2)],
            vec![i(2), i(2), i(20), text("b"), i(3)],
            vec![i(3), i(3), Value::Null, Value::Null, i(4)],
        ]
    );
}

#[test]
fn a_qualified_star_lists_that_tables_columns() {
    let (_dir, db) = setup();
    phases(&db, |db, phase| {
        for (sql, want_cols, want_rows) in [
            // 此前: Parse error "Expected identifier"
            (
                "SELECT t.* FROM t ORDER BY id",
                vec!["id", "g", "v", "s"],
                rows_1_2_3(),
            ),
            (
                "SELECT t.*, g FROM t ORDER BY id",
                vec!["id", "g", "v", "s", "g"],
                star_plus(1),
            ),
            (
                "SELECT x.*, g FROM t AS x ORDER BY id",
                vec!["id", "g", "v", "s", "g"],
                star_plus(1),
            ),
            // JOIN: 列名不带表前缀（JOIN 的约定）
            (
                "SELECT t.*, d.label FROM t JOIN d ON d.k = t.g ORDER BY t.id",
                vec!["id", "g", "v", "s", "label"],
                vec![
                    vec![i(1), i(1), i(10), text("a"), text("x")],
                    vec![i(2), i(2), i(20), text("b"), text("y")],
                ],
            ),
            (
                "SELECT t.*, d.* FROM t JOIN d ON d.k = t.g ORDER BY t.id",
                vec!["id", "g", "v", "s", "k", "label"],
                vec![
                    vec![i(1), i(1), i(10), text("a"), i(1), text("x")],
                    vec![i(2), i(2), i(20), text("b"), i(2), text("y")],
                ],
            ),
            // 自连接: 两边各自的列
            (
                "SELECT a.*, b.id FROM t AS a JOIN t AS b ON b.id = a.id ORDER BY a.id",
                vec!["id", "g", "v", "s", "id"],
                star_plus(0),
            ),
            (
                "SELECT b.*, a.id FROM t AS a JOIN t AS b ON b.id = a.id ORDER BY a.id",
                vec!["id", "g", "v", "s", "id"],
                star_plus(0),
            ),
            // JOIN 上的混合星号: 此前 `*` 是一列 NULL
            (
                "SELECT *, d.label FROM t JOIN d ON d.k = t.g ORDER BY t.id",
                vec!["id", "g", "v", "s", "k", "label", "label"],
                vec![
                    vec![i(1), i(1), i(10), text("a"), i(1), text("x"), text("x")],
                    vec![i(2), i(2), i(20), text("b"), i(2), text("y"), text("y")],
                ],
            ),
            (
                "SELECT * FROM t JOIN d ON d.k = t.g ORDER BY t.id",
                vec!["id", "g", "v", "s", "k", "label"],
                vec![
                    vec![i(1), i(1), i(10), text("a"), i(1), text("x")],
                    vec![i(2), i(2), i(20), text("b"), i(2), text("y")],
                ],
            ),
            (
                "SELECT t.id, d.* FROM t JOIN d ON d.k = t.g ORDER BY t.id",
                vec!["id", "k", "label"],
                vec![vec![i(1), i(1), text("x")], vec![i(2), i(2), text("y")]],
            ),
        ] {
            let (cols, rows) = run(db, sql);
            let want_cols: Vec<String> = want_cols.into_iter().map(String::from).collect();
            assert_eq!(cols, want_cols, "[{phase}] `{sql}`: columns");
            assert_eq!(rows, want_rows, "[{phase}] `{sql}`: rows");
        }

        // FROM 里没有这个表 / 别名
        for sql in [
            "SELECT x.* FROM t",
            "SELECT z.* FROM t JOIN d ON d.k = t.g",
            "SELECT d.* FROM t",
        ] {
            let e = err(db, sql);
            assert!(e.contains("no table or alias"), "[{phase}] `{sql}`: {e}");
        }
    });
}

/// docs/06 里的两个示例就是这个形状。
#[test]
fn the_documented_full_text_and_spatial_examples() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE articles (id INT PRIMARY KEY, title TEXT, content TEXT)")
        .unwrap();
    db.execute("INSERT INTO articles VALUES (1, 'a', 'rust database engine'), (2, 'b', 'web framework'), (3, 'c', 'vector database for robots')").unwrap();
    db.execute("CREATE TEXT INDEX articles_content ON articles(content)")
        .unwrap();
    let (cols, rows) = run(
        &db,
        "SELECT *, BM25_SCORE(content, 'database') AS score
         FROM articles
         WHERE MATCH(content, 'database')
         ORDER BY score DESC
         LIMIT 20",
    );
    assert_eq!(cols, vec!["id", "title", "content", "score"]);
    assert_eq!(rows.len(), 2, "{rows:?}");
    let mut last = f64::INFINITY;
    for row in &rows {
        match &row[3] {
            Value::Float(score) => {
                assert!(*score >= 0.0 && *score <= last, "{rows:?}");
                last = *score;
            }
            other => panic!("score column holds {other:?}: {rows:?}"),
        }
        // 星号展开的三列与显式投影一致
        let Value::Integer(id) = row[0] else {
            panic!("id column holds {:?}: {rows:?}", row[0]);
        };
        let explicit = query(
            &db,
            &format!("SELECT id, title, content FROM articles WHERE id = {id}"),
        )
        .unwrap()
        .remove(0);
        assert_eq!(&row[..3], explicit.as_slice());
    }

    db.execute("CREATE TABLE locations (id INT PRIMARY KEY, name TEXT, coords GEOMETRY)")
        .unwrap();
    db.execute("INSERT INTO locations VALUES (1, 'p', POINT3D(3, 4, 0))")
        .unwrap();
    db.execute("INSERT INTO locations VALUES (2, 'q', POINT3D(0, 0, 0))")
        .unwrap();
    let (cols, rows) = run(
        &db,
        "SELECT *, ST_DISTANCE(coords, 0, 0) AS distance
         FROM locations
         WHERE ST_DISTANCE(coords, 0, 0) < 10.0
         ORDER BY distance ASC",
    );
    assert_eq!(cols, vec!["id", "name", "coords", "distance"]);
    // 距离: (0,0,0) → 0, (3,4,0) → 5
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0][0], i(2), "{rows:?}");
    assert_eq!(rows[1][0], i(1), "{rows:?}");
    match (rows[0][3].clone(), rows[1][3].clone()) {
        (Value::Float(a), Value::Float(b)) => {
            assert!((a - 0.0).abs() < 1e-9 && (b - 5.0).abs() < 1e-6, "{rows:?}");
        }
        (a, b) => panic!("distance column holds {a:?}, {b:?}"),
    }
}
