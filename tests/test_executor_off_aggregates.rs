//! 🔴 向量化执行器关闭时（`MOTE_VEC=off`）聚合快路径的三类缺陷。三种都
//! 在 0.18.5 上复现; 开启模式走别的路径，不受影响。本文件在两种模式下都
//! 必须通过 —— 期望值与执行器无关。
//!
//! * **布尔列对数值字面量**: `SELECT COUNT(*) FROM t WHERE flag = 1` 恒为 0。
//!   三份过滤聚合扫描（count_filtered / aggregate_filtered /
//!   aggregate_multi_filtered）各带一套不完整的布尔判定: 一份只认
//!   `TRUE` / `FALSE` 字面量，一份把整数"非零即真"映射后再比（`flag <> 2`、
//!   `flag > 0` 因此算错），浮点字面量一份都不认
//! * **BLOB 过滤**: `WHERE payload = X'0a0b0c'` 在聚合快路径里没有对应分支，
//!   `COUNT(*)` 为 0、`SUM(id)` 为 NULL —— 同一条件取行是对的
//! * **结果列名**: 通用路径给未起别名的表达式一律命名 `expr_N`，
//!   `SELECT COUNT(*) FROM t` 的列名随执行器开关在 `COUNT(*)` 与 `expr_0`
//!   之间变化（Python 绑定把列名原样返回）

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

fn ints(db: &Database, sql: &str) -> Vec<i64> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{sql}: expected Integer, got {other:?}"),
        })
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

/// `flag` 三行: TRUE / FALSE / NULL。oracle 是同一条件取行的路径 —— 它在
/// 两种模式下都是对的。
#[test]
fn boolean_column_against_numeric_literals() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, flag BOOL)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, TRUE), (2, FALSE), (3, NULL)")
        .unwrap();

    for pred in [
        "= TRUE", "= FALSE", "= 1", "= 1.0", "= 0", "= 0.0", "= 2", "<> 1.0", "<> 0", "<> 2",
        "> 0", ">= 1", "< 1", "<= 0.5",
    ] {
        let sql = format!("SELECT id FROM t WHERE flag {pred}");
        let rows = db
            .query(&sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .len() as i64;
        assert_eq!(
            ints(&db, &format!("SELECT COUNT(*) FROM t WHERE flag {pred}")),
            vec![rows],
            "COUNT(*) disagrees with the row path for `flag {pred}`"
        );
    }
    // 手算的锚点（行路径本身错了也能发现）: TRUE=1 / FALSE=0，NULL 不参与。
    for (pred, want) in [
        ("= 1", 1),
        ("= 1.0", 1),
        ("= 0", 1),
        ("= 2", 0),
        ("<> 1.0", 1),
        ("<> 2", 2),
        ("> 0", 1),
        ("< 1", 1),
    ] {
        assert_eq!(
            ints(&db, &format!("SELECT COUNT(*) FROM t WHERE flag {pred}")),
            vec![want],
            "`flag {pred}`"
        );
    }
    // 同一谓词经 SUM / COUNT(col) 聚合（aggregate_filtered）。
    assert_eq!(ints(&db, "SELECT SUM(id) FROM t WHERE flag = 1"), vec![1]);
    assert_eq!(ints(&db, "SELECT COUNT(id) FROM t WHERE flag = 1"), vec![1]);
    assert_eq!(ints(&db, "SELECT SUM(id) FROM t WHERE flag <> 2"), vec![3]);
    assert_eq!(ints(&db, "SELECT SUM(id) FROM t WHERE flag = 1.0"), vec![1]);
    // 多谓词（aggregate_multi_filtered）。
    assert_eq!(
        ints(&db, "SELECT COUNT(*) FROM t WHERE flag <> 2 AND id > 0"),
        vec![2]
    );
    assert_eq!(
        ints(&db, "SELECT COUNT(*) FROM t WHERE flag > 0 AND id > 0"),
        vec![1]
    );
}

#[test]
fn blob_column_filter() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE f (id INT PRIMARY KEY, name TEXT, payload BLOB)")
        .unwrap();
    // 非 UTF-8 字节、空 BLOB、NULL 都要有。
    db.execute("INSERT INTO f VALUES (1, 'a', X'0a0b0c'), (2, 'b', X'ff00fe'), (3, 'c', X''), (4, 'd', NULL)").unwrap();

    for (pred, want) in [
        // X'ff00fe' 的首字节 0xff 大于 0x0a; 空 BLOB 小于一切非空 BLOB。
        ("= X'0a0b0c'", vec![1]),
        ("= X''", vec![3]),
        ("<> X'0a0b0c'", vec![2, 3]),
        ("<> X''", vec![1, 2]),
        ("> X'0a'", vec![1, 2]),
        ("< X'0a'", vec![3]),
    ] {
        let sql = format!("SELECT id FROM f WHERE payload {pred}");
        let rows: Vec<i64> = db
            .query(&sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(i) => *i,
                other => panic!("{sql}: {other:?}"),
            })
            .collect();
        assert_eq!(rows, want, "row path: `payload {pred}`");
        assert_eq!(
            ints(&db, &format!("SELECT COUNT(*) FROM f WHERE payload {pred}")).len(),
            1
        );
        assert_eq!(
            ints(&db, &format!("SELECT COUNT(*) FROM f WHERE payload {pred}")),
            vec![want.len() as i64],
            "COUNT(*): `payload {pred}`"
        );
    }
    assert_eq!(
        ints(&db, "SELECT COUNT(*) FROM f WHERE payload = X'0a0b0c'"),
        vec![1]
    );
    assert_eq!(
        ints(&db, "SELECT COUNT(id) FROM f WHERE payload = X'0a0b0c'"),
        vec![1]
    );
    assert_eq!(
        ints(&db, "SELECT SUM(id) FROM f WHERE payload = X'0a0b0c'"),
        vec![1]
    );
    assert_eq!(
        ints(
            &db,
            "SELECT SUM(id) FROM f WHERE payload <> X'0a0b0c' AND id > 1"
        ),
        vec![5]
    );
    assert_eq!(
        ints(&db, "SELECT COUNT(*) FROM f WHERE payload IS NULL"),
        vec![1]
    );
}

/// 列与字面量类型不可比（TEXT 列对数字、INT 列对文本、BLOB 列对文本）:
/// 引擎的规则是非空单元格满足 `<>`，不满足其它任何比较; NULL 字面量永不
/// 匹配。三份聚合快路径此前一律判 false —— `c <> 3` 的 COUNT 为 0，而同一
/// 条件取行得到全部非空行。
#[test]
fn incomparable_types_follow_the_engine_rule() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, c TEXT, payload BLOB, price REAL)")
        .unwrap();
    db.execute(
        "INSERT INTO t VALUES (1, 'w3', X'0a', 1.0), (2, 'w0', NULL, 2.5), (3, NULL, X'0b', 0.5)",
    )
    .unwrap();

    let preds = [
        "c <> 3",
        "c = 3",
        "c > 3",
        "c <> NULL",
        "c = NULL",
        "id <> '7'",
        "id = '7'",
        "id > '7'",
        "payload <> 'abc'",
        "payload = 'abc'",
        "price <> TRUE",
        "price = TRUE",
        "price = 1.0",
    ];
    for pred in preds {
        let rows = db
            .query(&format!("SELECT id FROM t WHERE {pred}"))
            .unwrap_or_else(|e| panic!("SELECT id FROM t WHERE {pred}: {e}"))
            .len() as i64;
        assert_eq!(
            ints(&db, &format!("SELECT COUNT(*) FROM t WHERE {pred}")),
            vec![rows],
            "COUNT(*) disagrees with the row path for `{pred}`"
        );
        // 多谓词路径（aggregate_multi_filtered）。
        assert_eq!(
            ints(
                &db,
                &format!("SELECT COUNT(*) FROM t WHERE {pred} AND id > 0")
            ),
            vec![rows],
            "multi-predicate COUNT(*) disagrees for `{pred}`"
        );
    }
    // 手算的锚点（取行路径本身错了也能发现）。
    for (pred, want) in [
        ("c <> 3", 2), // 两行非空 c
        ("c = 3", 0),
        ("c > 3", 0),
        ("c <> NULL", 0),
        ("id <> '7'", 3),
        ("id = '7'", 0),
        ("payload <> 'abc'", 2), // 两行非空 BLOB
        ("payload = 'abc'", 0),
        ("price <> TRUE", 2), // 2.5 与 0.5 都不等于 1
        ("price = TRUE", 1),
        ("price = 1.0", 1),
    ] {
        assert_eq!(
            ints(&db, &format!("SELECT COUNT(*) FROM t WHERE {pred}")),
            vec![want],
            "`{pred}`"
        );
    }
}

/// 顶层聚合列按 SQL 文本命名，与执行器开关无关; 普通表达式的 `expr_N`
/// 约定不变。
#[test]
fn aggregate_result_columns_are_named_after_the_call() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, flag BOOL)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, TRUE), (2, FALSE), (3, NULL)")
        .unwrap();
    assert_eq!(cols(&db, "SELECT COUNT(*) FROM t"), vec!["COUNT(*)"]);
    assert_eq!(cols(&db, "SELECT COUNT(flag) FROM t"), vec!["COUNT(flag)"]);
    assert_eq!(
        cols(&db, "SELECT COUNT(*) FROM t WHERE flag = 1"),
        vec!["COUNT(*)"]
    );
    assert_eq!(
        cols(&db, "SELECT SUM(id), AVG(id), MIN(id), MAX(id) FROM t"),
        vec!["SUM(id)", "AVG(id)", "MIN(id)", "MAX(id)"]
    );
    assert_eq!(cols(&db, "SELECT COUNT(*) AS n FROM t"), vec!["n"]);
    assert_eq!(cols(&db, "SELECT id + 1 FROM t LIMIT 1"), vec!["expr_0"]);
    assert_eq!(
        cols(&db, "SELECT UPPER('a') FROM t LIMIT 1"),
        vec!["expr_0"]
    );
}
