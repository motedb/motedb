//! TTL 清理之后, 表和它的缓存、索引是一致的。
//!
//! `TIMESERIES(ts) TTL n` 的表, 过期的行在开库和每次 checkpoint 时清掉。0.18.7 和此后的 HEAD
//! 清理时直接往段里写墓碑, 不走 DELETE 的那条路 —— 行缓存、主键缓存、列索引、时间戳索引里,
//! 过期的那一行都还在:
//!
//!     CREATE TABLE readings (id INT PRIMARY KEY, ts TIMESTAMP, device TEXT, v FLOAT)
//!       TIMESERIES(ts) TTL 86400;
//!     INSERT INTO readings VALUES (1, '2020-01-01T00:00:00', 'a', 1.0),
//!                                  (2, '2999-01-01T00:00:00', 'b', 2.0);
//!     SELECT * FROM readings;                     -- 1, 2（两行读进行缓存）
//!     CHECKPOINT;                                 -- 清掉 1
//!     INSERT INTO readings VALUES (1, '2999-01-02T00:00:00', 'c', 3.0);
//!         0.18.7 / HEAD: "Duplicate primary key Integer(1) for table 'readings'" —— 直到重开
//!     db.get_row("readings", 1)                   -- 0.18.7 / HEAD: 清掉的那一行回来了
//!     db.query_timestamp_range(2020 年)            -- 0.18.7 / HEAD: 还有 1
//!
//! 现在: 清理走的正是 DELETE 的那条路（`delete_rows_batch`）—— 墓碑、WAL、行缓存、主键缓存、
//! 每一种索引、行数, 在一处维护。
//!
//! 这里每一条都先在未修改的 0.18.7 上复现。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

/// `readings`（见上）: 过期的 1、不过期的 2, 再把两行读一遍 —— 行缓存里有了它们。
fn readings() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(
        &db,
        "CREATE TABLE readings (id INT PRIMARY KEY, ts TIMESTAMP, device TEXT, v FLOAT) \
         TIMESERIES(ts) TTL 86400",
    );
    exec(
        &db,
        "INSERT INTO readings VALUES (1, '2020-01-01T00:00:00', 'a', 1.0), \
         (2, '2999-01-01T00:00:00', 'b', 2.0)",
    );
    assert_eq!(ids(&db, "SELECT id FROM readings ORDER BY id"), ["1", "2"]);
    assert!(db.get_row("readings", 1).unwrap().is_some());
    (dir, db)
}

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// `id` of every row the statement returns.
fn ids(db: &Database, sql: &str) -> Vec<String> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(id) => id.to_string(),
            other => panic!("{sql}: {other:?}"),
        })
        .collect()
}

/// 2020-01-01 前后一天, in micros.
const OLD: (i64, i64) = (1_577_664_000_000_000, 1_578_380_800_000_000);

#[test]
fn a_purged_primary_key_can_be_inserted_again() {
    let (_dir, db) = readings();
    db.checkpoint().unwrap();
    assert_eq!(ids(&db, "SELECT id FROM readings"), ["2"]);
    exec(
        &db,
        "INSERT INTO readings VALUES (1, '2999-01-02T00:00:00', 'c', 3.0)",
    );
    assert_eq!(ids(&db, "SELECT id FROM readings ORDER BY id"), ["1", "2"]);
    let rows = db.query("SELECT v FROM readings WHERE id = 1").unwrap();
    assert!(matches!(rows[0][0], Value::Float(v) if v == 3.0));
    db.close().unwrap();
}

#[test]
fn a_purged_row_is_not_read_after_the_purge() {
    let (_dir, db) = readings();
    db.checkpoint().unwrap();
    assert!(db.get_row("readings", 1).unwrap().is_none());
    assert_eq!(
        ids(&db, "SELECT id FROM readings WHERE id = 1"),
        Vec::<String>::new()
    );
    assert_eq!(ids(&db, "SELECT COUNT(*) FROM readings"), ["1"]);
    db.close().unwrap();
}

#[test]
fn the_timestamp_index_lets_go_of_purged_rows() {
    let (_dir, db) = readings();
    assert_eq!(db.query_timestamp_range(OLD.0, OLD.1).unwrap(), vec![1]);
    db.checkpoint().unwrap();
    assert_eq!(
        db.query_timestamp_range(OLD.0, OLD.1).unwrap(),
        Vec::<u64>::new()
    );
    db.close().unwrap();
}

#[test]
fn a_column_index_lets_go_of_purged_rows() {
    let (_dir, db) = readings();
    exec(&db, "CREATE INDEX device_idx ON readings(device)");
    assert_eq!(
        db.query_by_column("readings", "device", &Value::text_from("a"))
            .unwrap(),
        vec![1]
    );
    db.checkpoint().unwrap();
    // The key goes to a row of another device.
    exec(
        &db,
        "INSERT INTO readings VALUES (1, '2999-01-02T00:00:00', 'c', 3.0)",
    );
    assert_eq!(
        db.query_by_column("readings", "device", &Value::text_from("a"))
            .unwrap(),
        Vec::<u64>::new()
    );
    assert_eq!(
        ids(&db, "SELECT id FROM readings WHERE device = 'a'"),
        Vec::<String>::new()
    );
    assert_eq!(
        ids(&db, "SELECT id FROM readings WHERE device = 'c'"),
        ["1"]
    );
    db.close().unwrap();
}

/// 守着: 清掉的行在崩溃之后也还在外面（此前靠清完就落盘的墓碑）。
#[test]
fn a_purge_survives_a_crash() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("db.mote");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("ttl_purge_child")
        .arg("--exact")
        .arg("--nocapture")
        .env("MOTEDB_TTL_PURGE_CHILD_DIR", &root)
        .status()
        .unwrap();
    assert!(status.success(), "the child failed");
    let db = Database::open(&root).unwrap();
    assert_eq!(ids(&db, "SELECT id FROM readings ORDER BY id"), ["2", "3"]);
    db.close().unwrap();
}

#[test]
fn ttl_purge_child() {
    let Ok(dir) = std::env::var("MOTEDB_TTL_PURGE_CHILD_DIR") else {
        return; // an ordinary run of the suite — not a child invocation
    };
    let db = Database::create(dir).unwrap();
    exec(
        &db,
        "CREATE TABLE readings (id INT PRIMARY KEY, ts TIMESTAMP, device TEXT, v FLOAT) \
         TIMESERIES(ts) TTL 86400",
    );
    exec(
        &db,
        "INSERT INTO readings VALUES (1, '2020-01-01T00:00:00', 'a', 1.0), \
         (2, '2999-01-01T00:00:00', 'b', 2.0)",
    );
    db.checkpoint().unwrap();
    exec(
        &db,
        "INSERT INTO readings VALUES (3, '2999-01-03T00:00:00', 'd', 4.0)",
    );
    std::process::exit(0); // a crash: no close
}
