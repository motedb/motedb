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

/// 聚合列是非数值类型（TEXT / DATE / BOOLEAN）时走的是"先物化再聚合"的
/// 逐行路径。它的主谓词曾直接拿 `Value` 做 `==` / `partial_cmp`（绕过语义
/// 层）: `WHERE flag = 1` 一行都匹配不上，整条查询返回 NULL; 它的 SUM /
/// AVG / MIN / MAX 又另有一套类型规则（文本被排除在 SUM 外、布尔折成
/// 整数、`i64::MIN` 被当哨兵丢掉），与向量化路径不一致。现在两条逐行路径
/// （单表物化聚合、JOIN 聚合）共用 `ValueAgg`，谓词走 `semantics::eval_cmp`。
///
/// 期望值 = 默认模式（向量化路径）的结果; 两种模式都必须给出同样的值。
#[test]
fn non_numeric_aggregate_columns_share_the_vectorized_rules() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, k INT, s TEXT, b BOOL, d DATE, f REAL)")
        .unwrap();
    db.execute(
        "INSERT INTO t VALUES
            (1, 1, 'beta',  TRUE,  '2026-01-05', 0.5),
            (2, 1, 'alpha', FALSE, '2026-01-03', 1.5),
            (3, 2, NULL,    NULL,  NULL,         2.5),
            (4, 2, 'gamma', TRUE,  '2026-01-09', 3.5)",
    )
    .unwrap();
    let d = |days: i32| format!("Date(Date {{ days: {days} }})");
    let days = |y: i32, m: u32, dd: u32| -> i32 {
        // 1970-01-01 起的天数（与 Date 的存储一致: 探针里 2026-01-05 = 20458）
        let y = if m <= 2 { y - 1 } else { y };
        let era = y.div_euclid(400);
        let yoe = y - era * 400;
        let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) as i32 + 2) / 5 + dd as i32 - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        era * 146097 + doe - 719468
    };
    let (d03, d05, d09) = (days(2026, 1, 3), days(2026, 1, 5), days(2026, 1, 9));

    // 每行 → 各列的 Debug 字符串（带类型标签）。
    let show = |sql: &str| -> Vec<Vec<String>> {
        db.query(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .iter()
            .map(|r| r.iter().map(|v| format!("{v:?}")).collect::<Vec<_>>())
            .collect()
    };
    let text = |s: &str| format!("Text(ArcString(\"{s}\"))");

    // 布尔列对数值字面量: 行必须被选中（此前关闭模式下恒为 NULL）。
    for pred in ["b = 1", "b = TRUE", "b = 1.0"] {
        assert_eq!(
            show(&format!(
                "SELECT MIN(s), MAX(s), MIN(b), MAX(b), MIN(d), MAX(d), SUM(b) \
                 FROM t WHERE {pred}"
            )),
            vec![vec![
                text("beta"),
                text("gamma"),
                "Bool(true)".to_string(),
                "Bool(true)".to_string(),
                d(d05),
                d(d09),
                "Integer(2)".to_string(),
            ]],
            "aggregates over TEXT / BOOLEAN / DATE with `{pred}`"
        );
    }
    // 无 WHERE: 类型规则与向量化路径一致。
    assert_eq!(
        show("SELECT SUM(b), AVG(b), MIN(b), MAX(b), MIN(s), MAX(s) FROM t"),
        vec![vec![
            "Integer(2)".to_string(),
            format!("Float({})", 2.0 / 3.0),
            "Bool(false)".to_string(),
            "Bool(true)".to_string(),
            text("alpha"),
            text("gamma"),
        ]]
    );
    // 文本在 SUM / AVG 里计为 0（非空值仍计入分母）; 日期按天数求和。
    assert_eq!(
        show("SELECT SUM(s), AVG(s), SUM(d), AVG(d) FROM t"),
        vec![vec![
            "Integer(0)".to_string(),
            "Float(0.0)".to_string(),
            format!("Integer({})", d03 + d05 + d09),
            format!("Float({})", (d03 + d05 + d09) as f64 / 3.0),
        ]]
    );
    assert_eq!(
        show("SELECT SUM(s), AVG(s) FROM t WHERE b = 1"),
        vec![vec!["Integer(0)".to_string(), "Float(0.0)".to_string()]]
    );
    // 空集。
    assert_eq!(
        show("SELECT SUM(b), AVG(b), MIN(s), MAX(d) FROM t WHERE b = 0 AND id < 0"),
        vec![vec!["Null".to_string(); 4]]
    );

    // 整数列与文本列一起聚合时也走逐行路径: 整数和必须精确。
    db.execute("CREATE TABLE m (id INT PRIMARY KEY, v INT, s TEXT, b BOOL)")
        .unwrap();
    db.execute(
        "INSERT INTO m VALUES
            (1, -9223372036854775807, 'a', TRUE),
            (2, 5, 'b', TRUE),
            (3, 1, NULL, FALSE)",
    )
    .unwrap();
    assert_eq!(
        show("SELECT SUM(v), MIN(s), MAX(s) FROM m WHERE b = 1"),
        vec![vec![
            "Integer(-9223372036854775802)".to_string(),
            text("a"),
            text("b"),
        ]]
    );
    assert_eq!(
        show("SELECT SUM(v), MIN(s) FROM m"),
        vec![vec!["Integer(-9223372036854775801)".to_string(), text("a")]]
    );
    // 不可比类型的主谓词同样走语义层规则。
    assert_eq!(
        show("SELECT MIN(s), MAX(d) FROM t WHERE s <> 3"),
        vec![vec![text("alpha"), d(d09)]]
    );
}
