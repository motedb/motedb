//! 不关库就退出, 重开之后 COUNT(*) 是整张表 —— 不只是 WAL 带回来的那几行。
//!
//! 向量化执行器关闭时 `COUNT(*)` 读行数计数器。自增表的计数器在 `open()` 时先数 LSM 里的行,
//! 不为 0 就用那个数 —— 而 WAL 重放只把日志里的记录写进 LSM, 那是表的一部分。checkpoint
//! 存下 3 行之后又插 2 行、改 1 行、崩掉: 0.18.7 重开之后 `COUNT(*)` 说 3, 表里是 5 行。
//! 这里每一条（除了标了"守着"的）都先在未修改的 0.18.7 上复现（`MOTE_VEC=off`）。

use motedb::types::Value;
use motedb::Database;
use std::path::Path;
use tempfile::TempDir;

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn count(db: &Database) -> i64 {
    match &db.query("SELECT COUNT(*) FROM g").unwrap()[0][0] {
        Value::Integer(n) => *n,
        other => panic!("{other:?}"),
    }
}

/// `v` of every row, by id.
fn values(db: &Database) -> Vec<i64> {
    db.query("SELECT v FROM g ORDER BY id")
        .unwrap()
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(v) => *v,
            other => panic!("{other:?}"),
        })
        .collect()
}

/// The test binary runs itself: the child writes and exits without closing
/// the database (a crash), the parent opens what it left.
fn child_that_crashes(root: &Path) {
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("row_count_child_mode")
        .arg("--exact")
        .arg("--nocapture")
        .env("MOTEDB_ROWCOUNT_CHILD_DIR", root)
        .status()
        .unwrap();
    assert!(status.success(), "the child that crashes failed");
}

#[test]
fn row_count_child_mode() {
    let Ok(dir) = std::env::var("MOTEDB_ROWCOUNT_CHILD_DIR") else {
        return; // an ordinary run of the suite — not a child invocation
    };
    let db = Database::open(&dir).unwrap();
    exec(&db, "INSERT INTO g (v) VALUES (30)");
    exec(&db, "INSERT INTO g (v) VALUES (31)");
    exec(&db, "UPDATE g SET v = 99 WHERE v = 0");
    std::process::exit(0);
}

/// `g` with the rows v = 0, 1, 2, checkpointed and closed.
fn three_rows(root: &Path, auto: bool) {
    let db = Database::create(root).unwrap();
    if auto {
        exec(
            &db,
            "CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
        );
        for v in 0..3 {
            exec(&db, &format!("INSERT INTO g (v) VALUES ({v})"));
        }
    } else {
        exec(&db, "CREATE TABLE g (id INT PRIMARY KEY, v INT)");
        for v in 0..3 {
            exec(&db, &format!("INSERT INTO g VALUES ({v}, {v})"));
        }
    }
    assert_eq!(count(&db), 3);
    db.checkpoint().unwrap();
    db.close().unwrap();
}

/// 重开之后行数是整张表: 段里的 3 行, 加 WAL 带回来的 2 行。
///
/// 0.18.7（`MOTE_VEC=off`）: `COUNT(*)` 说 3 —— 只有 LSM 里那几行。
#[test]
fn after_a_crash_the_row_count_is_the_whole_table() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    three_rows(root, true);
    child_that_crashes(root);
    let db = Database::open(root).unwrap();
    assert_eq!(values(&db), vec![99, 1, 2, 30, 31]);
    assert_eq!(count(&db), 5);
    // Still the whole table once the replayed rows are in a segment.
    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(count(&db), 5);
    exec(&db, "INSERT INTO g (v) VALUES (40)");
    assert_eq!(count(&db), 6);
    db.close().unwrap();
}

/// 守着: 没有主键的表行数从列存存储恢复, 本来就是整张表。
#[test]
fn a_table_without_a_primary_key_counts_the_whole_table() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    exec(&db, "CREATE TABLE g (v INT)");
    for v in 0..3 {
        exec(&db, &format!("INSERT INTO g (v) VALUES ({v})"));
    }
    db.checkpoint().unwrap();
    db.close().unwrap();
    child_that_crashes(root);
    let db = Database::open(root).unwrap();
    // 这张表没有 `id` 列: 0.18.8 起 `ORDER BY id` 在这里报错（见
    // `test_order_by_unprojected_keys`）, 行本来就按写入的顺序回来。
    let got: Vec<i64> = db
        .query("SELECT v FROM g")
        .unwrap()
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(v) => *v,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(got, vec![99, 1, 2, 30, 31]);
    assert_eq!(count(&db), 5);
    db.close().unwrap();
}
