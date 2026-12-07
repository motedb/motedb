//! 🔴 GROUP BY 没有 ORDER BY 时，结果顺序每次执行都不同。
//!
//! 分组是用哈希表做的，输出顺序就是哈希表的遍历顺序，而 std 的 HashMap
//! 每次执行都换一个随机哈希种子 —— 同一条查询执行 300 次得到 300 种行序。
//! 各条分组路径又都是先出哈希序的组、再截断 OFFSET / LIMIT，所以
//! `… GROUP BY g LIMIT 5` 每次取到的是不同的 5 个组。关闭向量化执行器时
//! 同样如此。
//!
//! 现在 GROUP BY 没有 ORDER BY 的查询按分组键升序返回（NULL 在最前，同升序
//! ORDER BY 的方言默认），LIMIT / OFFSET 作用在排好序的组上 —— 与同一条查询
//! 显式写 `ORDER BY <分组键>` 的结果逐行相同 —— 分组键不在 SELECT 列表里时
//! （`SELECT COUNT(*) FROM t GROUP BY g`、表达式、序号）也一样: 它作为隐藏列
//! 参与执行。带 ORDER BY 时排序值并列的组按分组键升序（引擎把分组键追加成
//! ORDER BY 最后几项），`LIMIT 3` 每次取到的是同一批组。
//!
//! 两种执行器模式下都必须通过。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, h TEXT, v INT, d DATE)")
        .unwrap();
    // 600 行; g / h / d 里都掺了 NULL（整组 NULL 键）。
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
        let d = if i % 29 == 0 {
            "NULL".to_string()
        } else {
            format!("'2026-01-{:02}'", i % 28 + 1)
        };
        chunk.push_str(&format!("({}, {g}, {h}, {}, {d})", i, i % 7));
    }
    db.execute(&format!("INSERT INTO t VALUES {chunk}"))
        .unwrap();
    db.execute("CREATE TABLE dim (k INT PRIMARY KEY, name TEXT)")
        .unwrap();
    let mut dim = String::new();
    for k in 0..200 {
        if k > 0 {
            dim.push(',');
        }
        dim.push_str(&format!("({k}, 'n{k}')"));
    }
    db.execute(&format!("INSERT INTO dim VALUES {dim}"))
        .unwrap();
    (dir, db)
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// (SELECT … GROUP BY … [HAVING …], 默认序等价于的 ORDER BY, 尾部的 LIMIT / OFFSET)
const SHAPES: &[(&str, &str, &str)] = &[
    ("SELECT g, COUNT(*) FROM t GROUP BY g", "g", ""),
    ("SELECT g, h, COUNT(*) FROM t GROUP BY g, h", "g, h", ""),
    // 输出序与 GROUP BY 项的次序不同: 默认序跟 GROUP BY 项
    ("SELECT h, g, COUNT(*) FROM t GROUP BY g, h", "g, h", ""),
    ("SELECT g, h, COUNT(*) FROM t GROUP BY h, g", "h, g", ""),
    (
        "SELECT g, SUM(v), MIN(h), MAX(v), AVG(v) FROM t WHERE v > 2 GROUP BY g",
        "g",
        "",
    ),
    ("SELECT g, COUNT(*) FROM t GROUP BY g", "g", "LIMIT 5"),
    (
        "SELECT g, COUNT(*) FROM t GROUP BY g",
        "g",
        "LIMIT 5 OFFSET 10",
    ),
    ("SELECT h, COUNT(*) FROM t GROUP BY h", "h", "LIMIT 5"),
    ("SELECT d, COUNT(*) FROM t GROUP BY d", "d", "LIMIT 7"),
    (
        "SELECT g, COUNT(*) FROM t GROUP BY g HAVING COUNT(*) > 2",
        "g",
        "LIMIT 5",
    ),
    ("SELECT g FROM t GROUP BY g HAVING COUNT(*) > 2", "g", ""),
    ("SELECT COUNT(*), g FROM t GROUP BY g", "g", "LIMIT 5"),
    // 分组键不在输出里（列、表达式、序号）: 同样按分组键升序 —— 分组键作为隐藏列
    // 参与执行，返回前去掉
    ("SELECT COUNT(*) FROM t GROUP BY g", "g", ""),
    ("SELECT SUM(v) FROM t GROUP BY g % 3", "g % 3", "LIMIT 2"),
    (
        "SELECT COUNT(*) FROM t GROUP BY g, h HAVING COUNT(*) > 1",
        "g, h",
        "LIMIT 3",
    ),
    // 序号做分组键
    ("SELECT g, COUNT(*) FROM t GROUP BY 1", "g", ""),
    (
        "SELECT g % 3 AS k, COUNT(*) FROM t GROUP BY 1",
        "k",
        "LIMIT 2",
    ),
    ("SELECT h, COUNT(DISTINCT g) FROM t GROUP BY h", "h", ""),
    // 表达式分组键（别名）
    (
        "SELECT g % 3 AS k, COUNT(*) FROM t GROUP BY k",
        "k",
        "LIMIT 2",
    ),
    // 复合聚合表达式
    ("SELECT g, SUM(v) + 1 FROM t GROUP BY g", "g", "LIMIT 3"),
    // 连接 + 分组（等值连接 / 计算键连接）
    (
        "SELECT dim.name, COUNT(*), SUM(t.v) FROM t JOIN dim ON t.g = dim.k \
         GROUP BY dim.name",
        "dim.name",
        "LIMIT 3",
    ),
    (
        "SELECT t.g, COUNT(*) FROM t JOIN dim ON t.g = dim.k GROUP BY t.g",
        "t.g",
        "LIMIT 3",
    ),
    // 计算键上的连接 (col = 单侧表达式)
    (
        "SELECT dim.name, COUNT(*) FROM t JOIN dim ON t.g % 3 + 1 = dim.k \
         GROUP BY dim.name",
        "dim.name",
        "LIMIT 2",
    ),
];

/// 每个形状: 不带 ORDER BY 的结果 == 显式 `ORDER BY <分组键>` 的结果。
fn check_shapes(db: &Database, phase: &str) {
    for &(query, order, tail) in SHAPES {
        let plain = format!("{query} {tail}");
        let ordered = format!("{query} ORDER BY {order} {tail}");
        assert_eq!(
            rows(db, &plain),
            rows(db, &ordered),
            "[{phase}] `{plain}` must come back in `{ordered}` order"
        );
    }
}

/// 🔴 带 ORDER BY 时排序值并列的组: 此前并列项之间是哈希序 ——
/// `… GROUP BY g ORDER BY COUNT(*) DESC LIMIT 3` 每次执行取到的是不同的 3 个组。
/// 现在并列的组按分组键升序，结果与显式写了 `ORDER BY …, <分组键>` 相同，
/// 重复执行不变。
#[test]
fn order_by_ties_fall_back_to_the_group_key_order() {
    let (_dir, db) = setup();
    // (查询, 显式补上分组键的写法)
    // (查询, 显式补上分组键的写法, 排序值所在的输出列)
    let pairs = [
        (
            "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY COUNT(*) DESC",
            "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY COUNT(*) DESC, g",
            1,
        ),
        (
            "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY COUNT(*) DESC LIMIT 3",
            "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY COUNT(*) DESC, g LIMIT 3",
            1,
        ),
        (
            "SELECT h, COUNT(DISTINCT g) FROM t GROUP BY h ORDER BY COUNT(DISTINCT g)",
            "SELECT h, COUNT(DISTINCT g) FROM t GROUP BY h ORDER BY COUNT(DISTINCT g), h",
            1,
        ),
        // 分组键不在输出里
        (
            "SELECT COUNT(*) FROM t GROUP BY g ORDER BY COUNT(*) DESC LIMIT 3",
            "SELECT COUNT(*) FROM t GROUP BY g ORDER BY COUNT(*) DESC, g LIMIT 3",
            0,
        ),
        (
            "SELECT g % 3 AS k, COUNT(*) AS c FROM t GROUP BY k ORDER BY 2, 1 DESC LIMIT 4",
            "SELECT g % 3 AS k, COUNT(*) AS c FROM t GROUP BY k ORDER BY 2, k DESC LIMIT 4",
            1,
        ),
        (
            "SELECT g, SUM(v) * 2 AS x FROM t GROUP BY g ORDER BY x DESC LIMIT 3",
            "SELECT g, SUM(v) * 2 AS x FROM t GROUP BY g ORDER BY x DESC, g LIMIT 3",
            1,
        ),
        (
            "SELECT dim.name, COUNT(*) FROM t JOIN dim ON t.g % 3 + 1 = dim.k \
             GROUP BY dim.name ORDER BY COUNT(*) DESC",
            "SELECT dim.name, COUNT(*) FROM t JOIN dim ON t.g % 3 + 1 = dim.k \
             GROUP BY dim.name ORDER BY COUNT(*) DESC, dim.name",
            1,
        ),
    ];
    for phase in ["write buffer", "after checkpoint"] {
        for (plain, explicit, sort_col) in pairs {
            let want = rows(&db, explicit);
            // 数据里确实有并列的排序值，这个形状才测得到东西
            let values: Vec<&Value> = want.iter().map(|r| &r[sort_col]).collect();
            assert!(
                values
                    .iter()
                    .enumerate()
                    .any(|(i, a)| values[i + 1..].contains(a)),
                "[{phase}] `{explicit}`: no ties in the data"
            );
            for _ in 0..20 {
                assert_eq!(rows(&db, plain), want, "[{phase}] `{plain}`");
            }
        }
        db.execute("CHECKPOINT").unwrap();
    }
}

/// 写缓冲里的小表、落盘之后、重新打开之后、过滤列上有列索引时 —— 各是一条
/// 不同的分组路径。
#[test]
fn grouped_rows_come_back_ordered_by_the_group_key() {
    let (dir, db) = setup();
    check_shapes(&db, "write buffer");

    db.execute("CHECKPOINT").unwrap();
    check_shapes(&db, "after checkpoint");

    db.execute("CREATE INDEX idx_g ON t (g) USING COLUMN")
        .unwrap();
    check_shapes(&db, "with a column index");

    drop(db);
    let db = Database::open(dir.path()).unwrap();
    check_shapes(&db, "reopened");

    // 事务内走的是另一组路径
    db.execute("BEGIN").unwrap();
    check_shapes(&db, "in a transaction");
    db.execute("COMMIT").unwrap();

    // 作为子查询: 同样按分组键升序
    assert_eq!(
        rows(
            &db,
            "SELECT * FROM (SELECT g, COUNT(*) AS c FROM t GROUP BY g LIMIT 3) AS x"
        ),
        rows(
            &db,
            "SELECT * FROM (SELECT g, COUNT(*) AS c FROM t GROUP BY g ORDER BY g LIMIT 3) AS x"
        ),
    );
}

/// 同一条带 LIMIT 的查询重复执行，每次都必须是同一批组 —— 此前每次执行
/// 取到的都是哈希序里碰巧靠前的组。
#[test]
fn limit_takes_the_same_groups_on_every_run() {
    let (_dir, db) = setup();
    for with_index in [false, true] {
        if with_index {
            db.execute("CHECKPOINT").unwrap();
            db.execute("CREATE INDEX idx_g ON t (g) USING COLUMN")
                .unwrap();
        }
        for (plain, ordered) in [
            (
                "SELECT g, COUNT(*) FROM t GROUP BY g LIMIT 5",
                "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY g LIMIT 5",
            ),
            (
                "SELECT h, g, COUNT(*) FROM t GROUP BY g, h LIMIT 7 OFFSET 100",
                "SELECT h, g, COUNT(*) FROM t GROUP BY g, h ORDER BY g, h LIMIT 7 OFFSET 100",
            ),
            (
                "SELECT dim.name, COUNT(*) FROM t JOIN dim ON t.g = dim.k GROUP BY dim.name LIMIT 1",
                "SELECT dim.name, COUNT(*) FROM t JOIN dim ON t.g = dim.k \
                 GROUP BY dim.name ORDER BY dim.name LIMIT 1",
            ),
        ] {
            let want = rows(&db, ordered);
            let mut distinct_results = std::collections::HashSet::new();
            for _ in 0..200 {
                let got = rows(&db, plain);
                distinct_results.insert(format!("{got:?}"));
                assert_eq!(got, want, "index={with_index} `{plain}`");
            }
            assert_eq!(
                distinct_results.len(),
                1,
                "index={with_index} `{plain}`"
            );
        }
    }
}
