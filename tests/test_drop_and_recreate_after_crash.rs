//! 删掉的表、同名的新表、崩溃: WAL 里旧表的记录重放进新表。
//!
//! WAL 记录按**表名**找表。`DROP TABLE t` 之后记录还在日志里, 直到下一次 checkpoint 截断它;
//! 这之前再用同一个名字建表, 崩溃之后重开, 重放把旧表的记录写进新表 —— 同样的 schema 时删掉的
//! 行回来了, 换了 schema 时回来的是按新列型解出来的垃圾行。0.18.7 和此后的 HEAD 都如此:
//!
//!     INSERT INTO t VALUES (1), (2), (3);  DROP TABLE t;  CREATE TABLE t (a TEXT);
//!     INSERT INTO t VALUES ('new');         -- 崩溃
//!     重开:  SELECT a FROM t  →  4 行: '', '', '', 'new'
//!
//! 现在: 自上一次截断 WAL 以来删掉过的表名（以及重开时 WAL 里还有记录、表却已经不在的名字）
//! 记在一个集合里; 用这样的名字建表之前先 checkpoint —— 把 WAL 截掉。建表的两条路都走它:
//! `create_table`, 和 `CREATE CONTINUOUS VIEW` 直接建在目录里的系统表。
//!
//! 这里每一条（除了标了"守着"的）都先在未修改的 0.18.7 上复现。

use motedb::Database;
use std::path::Path;
use tempfile::TempDir;

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// `a` of every row, sorted.
fn values(db: &Database) -> Vec<String> {
    let mut v: Vec<String> = db
        .query("SELECT a FROM t")
        .unwrap()
        .iter()
        .map(|r| format!("{:?}", r[0]))
        .collect();
    v.sort();
    v
}

/// The test binary runs itself: a child does its part and exits without
/// closing the database (a crash), the parent opens what it left.
fn child(mode: &str, root: &Path) {
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg(format!("drop_recreate_child_{mode}"))
        .arg("--exact")
        .arg("--nocapture")
        .env("MOTEDB_DROP_RECREATE_CHILD_DIR", root)
        .status()
        .unwrap();
    assert!(status.success(), "the child ({mode}) failed");
}

/// `t (a INT)`, closed cleanly: nothing in the WAL.
fn int_table(root: &Path) {
    let db = Database::create(root).unwrap();
    exec(&db, "CREATE TABLE t (a INT)");
    db.close().unwrap();
}

fn three_rows(db: &Database) {
    exec(db, "INSERT INTO t VALUES (1), (2), (3)");
}

/// Rows written, the table dropped, made again with the same columns, written
/// into — a crash. The rows of the dropped table do not come back.
#[test]
fn rows_of_a_dropped_table_do_not_come_back_under_a_new_table_of_the_same_name() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("db.mote");
    int_table(&root);
    child("same_schema", &root);
    let db = Database::open(&root).unwrap();
    assert_eq!(values(&db), ["Integer(4)"]);
    db.close().unwrap();
}

#[test]
fn drop_recreate_child_same_schema() {
    let Ok(dir) = std::env::var("MOTEDB_DROP_RECREATE_CHILD_DIR") else {
        return; // an ordinary run of the suite — not a child invocation
    };
    let db = Database::open(&dir).unwrap();
    three_rows(&db);
    exec(&db, "DROP TABLE t");
    exec(&db, "CREATE TABLE t (a INT)");
    exec(&db, "INSERT INTO t VALUES (4)");
    std::process::exit(0); // a crash: no close, no checkpoint
}

/// … made again with other columns: nothing comes back as garbage.
#[test]
fn rows_of_a_dropped_table_do_not_come_back_as_garbage_under_another_schema() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("db.mote");
    int_table(&root);
    child("other_schema", &root);
    let db = Database::open(&root).unwrap();
    assert_eq!(values(&db), ["Text(ArcString(\"new\"))"]);
    db.close().unwrap();
}

#[test]
fn drop_recreate_child_other_schema() {
    let Ok(dir) = std::env::var("MOTEDB_DROP_RECREATE_CHILD_DIR") else {
        return;
    };
    let db = Database::open(&dir).unwrap();
    three_rows(&db);
    exec(&db, "DROP TABLE t");
    exec(&db, "CREATE TABLE t (a TEXT)");
    exec(&db, "INSERT INTO t VALUES ('new')");
    std::process::exit(0);
}

/// 删掉之后崩了, 重开（旧记录留在 WAL 里）, 再用同一个名字建表、写入、又崩。
#[test]
fn a_table_made_again_after_a_reopen_does_not_take_the_records_left_in_the_wal() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("db.mote");
    int_table(&root);
    child("drop_only", &root);
    child("create_after_reopen", &root);
    let db = Database::open(&root).unwrap();
    assert_eq!(values(&db), ["Text(ArcString(\"new\"))"]);
    db.close().unwrap();
}

#[test]
fn drop_recreate_child_drop_only() {
    let Ok(dir) = std::env::var("MOTEDB_DROP_RECREATE_CHILD_DIR") else {
        return;
    };
    let db = Database::open(&dir).unwrap();
    three_rows(&db);
    exec(&db, "DROP TABLE t");
    std::process::exit(0);
}

#[test]
fn drop_recreate_child_create_after_reopen() {
    let Ok(dir) = std::env::var("MOTEDB_DROP_RECREATE_CHILD_DIR") else {
        return;
    };
    let db = Database::open(&dir).unwrap();
    assert!(db.query("SELECT a FROM t").is_err());
    exec(&db, "CREATE TABLE t (a TEXT)");
    exec(&db, "INSERT INTO t VALUES ('new')");
    std::process::exit(0);
}

/// 建表在一个还没提交的事务里: 事务里的行到提交时才进 WAL, 中间那一次 checkpoint
/// 碰不到它们 —— 建出来的表一样干净, 提交之后崩溃也不多不少。
#[test]
fn a_table_made_again_inside_a_transaction_takes_no_record_of_the_old_one() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("db.mote");
    int_table(&root);
    child("in_txn", &root);
    let db = Database::open(&root).unwrap();
    assert_eq!(values(&db), ["Integer(4)"]);
    db.close().unwrap();
}

#[test]
fn drop_recreate_child_in_txn() {
    let Ok(dir) = std::env::var("MOTEDB_DROP_RECREATE_CHILD_DIR") else {
        return;
    };
    let db = Database::open(&dir).unwrap();
    three_rows(&db);
    exec(&db, "DROP TABLE t");
    exec(&db, "BEGIN");
    exec(&db, "CREATE TABLE t (a INT)");
    exec(&db, "INSERT INTO t VALUES (4)");
    exec(&db, "COMMIT");
    std::process::exit(0); // a crash after the commit: the WAL holds what the commit left
}

/// 连续视图的定义在系统表 `_mote_continuous_views` 里, `CREATE CONTINUOUS VIEW` 把这张表
/// 直接建在目录里 —— 不经过 `create_table`。同一条规则也在那里: 删掉系统表之后, 崩溃重开
/// 不多出旧的视图。
#[test]
fn the_table_of_continuous_views_made_again_takes_no_record_of_the_old_one() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("db.mote");
    let db = Database::create(&root).unwrap();
    exec(&db, "CREATE TABLE s (ts TIMESTAMP, device TEXT, v FLOAT)");
    db.close().unwrap(); // nothing of any view in the WAL
    child("continuous_view", &root);
    let db = Database::open(&root).unwrap();
    let mut names: Vec<String> = db
        .query("SELECT name FROM _mote_continuous_views")
        .unwrap()
        .iter()
        .map(|r| format!("{:?}", r[0]))
        .collect();
    names.sort();
    assert_eq!(names, ["Text(ArcString(\"cv_new\"))"]);
    db.close().unwrap();
}

#[test]
fn drop_recreate_child_continuous_view() {
    let Ok(dir) = std::env::var("MOTEDB_DROP_RECREATE_CHILD_DIR") else {
        return;
    };
    let db = Database::open(&dir).unwrap();
    for view in ["cv_old", "cv_new"] {
        exec(
            &db,
            &format!(
                "CREATE CONTINUOUS VIEW {view} AS SELECT TIME_BUCKET('1m', ts) AS b, device, \
                 AVG(v) AS v_avg FROM s GROUP BY b, device"
            ),
        );
        if view == "cv_old" {
            exec(&db, "DROP TABLE _mote_continuous_views");
        }
    }
    std::process::exit(0); // a crash: the WAL has the records of both views
}

/// 守着: 删掉之后 checkpoint 过了, 再建表就是普通的建表。
#[test]
fn a_table_made_again_after_a_checkpoint_is_an_ordinary_table() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("db.mote");
    int_table(&root);
    child("after_checkpoint", &root);
    let db = Database::open(&root).unwrap();
    assert_eq!(values(&db), ["Integer(4)"]);
    db.close().unwrap();
}

#[test]
fn drop_recreate_child_after_checkpoint() {
    let Ok(dir) = std::env::var("MOTEDB_DROP_RECREATE_CHILD_DIR") else {
        return;
    };
    let db = Database::open(&dir).unwrap();
    three_rows(&db);
    exec(&db, "DROP TABLE t");
    exec(&db, "CHECKPOINT");
    exec(&db, "CREATE TABLE t (a INT)");
    exec(&db, "INSERT INTO t VALUES (4)");
    std::process::exit(0);
}
