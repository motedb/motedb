//! 写缓冲什么时候算"满了"。
//!
//! 0.18.6 及更早: 缓冲区占的字节按 Vec 的 capacity 算, 而刷盘（`drain_prefix`）不还
//! 容量。缓冲区只要涨过 8 MB 一次, 之后哪怕只剩一行也永远"满了": 单行 INSERT 每写
//! 一行就刷一次盘, 一行一个段文件。行宽一点的表（一行 4 KB 的文本）单线程就能触发;
//! 行窄的表在几个线程同时写的时候触发 —— 那时吞吐从每秒两万行掉到每秒几十行。

use motedb::config::DBConfig;
use motedb::Database;
use std::path::Path;

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap().materialize().unwrap();
}

fn count(db: &Database, sql: &str) -> i64 {
    match db.execute(sql).unwrap().materialize().unwrap() {
        motedb::QueryResult::Select { rows, .. } => match rows[0][0] {
            motedb::types::Value::Integer(n) => n,
            ref other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

fn segment_files(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .map(|r| {
            r.flatten()
                .filter(|e| e.path().extension().is_some_and(|x| x == "sst"))
                .count()
        })
        .unwrap_or(0)
}

/// 每行约 4.1 KB, 写到第 2,000 行上下缓冲区过 8 MB、刷一次盘。之后的 500 多行不该
/// 再各刷一次。
#[test]
fn a_buffer_that_was_once_full_does_not_flush_after_every_write() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("db.mote");
    let config = DBConfig {
        auto_checkpoint: None,
        ..DBConfig::default()
    };
    let db = Database::create_with_config(&root, config).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, body TEXT)");
    let body = "x".repeat(4096);
    for i in 0..2_600 {
        exec(&db, &format!("INSERT INTO t VALUES ({i}, '{body}')"));
    }
    let files = segment_files(&root.join("columnar_ms").join("t"));
    assert!(files <= 4, "{files} 个段文件: 写缓冲每写一行都在刷盘");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM t"), 2_600);
    db.close().unwrap();

    let db = Database::open(&root).unwrap();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM t"), 2_600);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM t WHERE length(body) = 4096"),
        2_600
    );
}

/// 还在缓冲区里的行: 改过的按新值读, 删掉的读不到, 同一个主键再插回来读得到。
#[test]
fn buffered_rows_read_back_with_their_latest_version() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("db.mote");
    let config = DBConfig {
        auto_checkpoint: None,
        ..DBConfig::default()
    };
    let db = Database::create_with_config(&root, config).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    for i in 0..300 {
        exec(&db, &format!("INSERT INTO t VALUES ({i}, {})", i * 10));
    }
    exec(&db, "UPDATE t SET v = -1 WHERE id = 7");
    exec(&db, "UPDATE t SET v = -2 WHERE id = 7");
    exec(&db, "DELETE FROM t WHERE id = 9");
    exec(&db, "INSERT INTO t VALUES (9, 909)");
    exec(&db, "DELETE FROM t WHERE id = 11");
    exec(&db, "UPDATE t SET v = 5 WHERE id = 12");
    exec(&db, "DELETE FROM t WHERE id = 12");
    exec(&db, "INSERT INTO t VALUES (12, 120)");

    let value = |id: i64| -> String {
        match db
            .execute(&format!("SELECT v FROM t WHERE id = {id}"))
            .unwrap()
            .materialize()
            .unwrap()
        {
            motedb::QueryResult::Select { rows, .. } => format!("{rows:?}"),
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(value(7), "[[Integer(-2)]]");
    assert_eq!(value(9), "[[Integer(909)]]");
    assert_eq!(value(11), "[]");
    assert_eq!(value(12), "[[Integer(120)]]");
    assert_eq!(value(8), "[[Integer(80)]]");
    assert_eq!(value(301), "[]");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM t"), 299);
}
