//! UPDATE 改了整数主键, 行搬到新键下 —— 提交、回滚、崩溃重放之后都只在新键下。
//!
//! 0.18.7 及以前:
//!
//! * 自增表: 行不搬, 留在旧键下、带着新号 —— 表里出现两行同一个号, 新号插不进去;
//! * 事务里回滚: 旧键恢复了, 新键下那一份留着 —— 一行变两行;
//! * 不关库就退出: WAL 记录只说旧键, 重放把新版本写回旧键 —— 旧键"复活", 新键那份还在,
//!   表里两行同一个主键。
//!
//! 这里每一条都先在未修改的 0.18.7 上复现。

use motedb::types::Value;
use motedb::Database;
use std::path::Path;
use tempfile::TempDir;

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn said(db: &Database, sql: &str) -> String {
    match db.execute(sql) {
        Ok(_) => "Ok".to_string(),
        Err(e) => e.to_string(),
    }
}

/// `g (id INT PRIMARY KEY, v INT)`, with or without AUTO_INCREMENT: the rows
/// with v = 0..5, v = 0 first. `old_id` is the id of the row with v = 4.
fn fresh(root: &Path, auto: bool) -> (Database, i64) {
    let db = Database::create(root).unwrap();
    if auto {
        exec(
            &db,
            "CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
        );
        for v in 0..5 {
            exec(&db, &format!("INSERT INTO g (v) VALUES ({v})"));
        }
        (db, 5)
    } else {
        exec(&db, "CREATE TABLE g (id INT PRIMARY KEY, v INT)");
        for v in 0..5 {
            exec(&db, &format!("INSERT INTO g VALUES ({v}, {v})"));
        }
        (db, 4)
    }
}

/// `(id, v)` of every row, by id.
fn rows(db: &Database) -> Vec<(i64, i64)> {
    db.query("SELECT id, v FROM g ORDER BY id")
        .unwrap()
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Integer(i), Value::Integer(v)) => (*i, *v),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// `SELECT id, v FROM g WHERE id = <id>` as `(id, v)` pairs.
fn by_id(db: &Database, id: i64) -> Vec<(i64, i64)> {
    db.query(&format!("SELECT id, v FROM g WHERE id = {id}"))
        .unwrap()
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Integer(i), Value::Integer(v)) => (*i, *v),
            other => panic!("{other:?}"),
        })
        .collect()
}

fn count(db: &Database) -> i64 {
    match &db.query("SELECT COUNT(*) FROM g").unwrap()[0][0] {
        Value::Integer(n) => *n,
        other => panic!("{other:?}"),
    }
}

/// `before` with the row of `v` under `id`.
fn with_row(before: &[(i64, i64)], v: i64, id: i64) -> Vec<(i64, i64)> {
    let mut rows: Vec<(i64, i64)> = before
        .iter()
        .copied()
        .filter(|(_, row_v)| *row_v != v)
        .collect();
    rows.push((id, v));
    rows.sort();
    rows
}

fn the_taken_id(auto: bool) -> i64 {
    if auto {
        4
    } else {
        3
    }
}

/// 行搬到新号下: 按新号查得到, 按旧号查不到, 旧号空出来了; 在用的号被拒绝; 重开之后照旧。
#[test]
fn an_update_that_changes_the_key_moves_the_row() {
    for auto in [false, true] {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let (db, old_id) = fresh(root, auto);
        let before = rows(&db);
        exec(&db, "UPDATE g SET id = 100 WHERE v = 4");
        assert_eq!(rows(&db), with_row(&before, 4, 100), "auto = {auto}");
        assert_eq!(by_id(&db, 100), vec![(100, 4)], "auto = {auto}");
        assert!(by_id(&db, old_id).is_empty(), "auto = {auto}");
        assert_eq!(count(&db), 5);

        let taken = the_taken_id(auto);
        let err = said(&db, &format!("UPDATE g SET id = {taken} WHERE v = 4"));
        assert!(
            err.contains("Duplicate primary key") && err.contains(&taken.to_string()),
            "auto = {auto}: {err}"
        );
        assert_eq!(rows(&db), with_row(&before, 4, 100));

        // 旧号空出来了。
        exec(&db, &format!("INSERT INTO g VALUES ({old_id}, 44)"));
        assert_eq!(by_id(&db, old_id), vec![(old_id, 44)]);

        db.checkpoint().unwrap();
        db.close().unwrap();
        let db = Database::open(root).unwrap();
        let after = with_row(&before, 4, 100);
        let after = with_row(&after, 44, old_id);
        assert_eq!(rows(&db), after, "auto = {auto}");
        assert_eq!(by_id(&db, 100), vec![(100, 4)]);
        db.close().unwrap();
    }
}

fn child_that_crashes(root: &Path, auto: bool) {
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("key_change_child_mode")
        .arg("--exact")
        .arg("--nocapture")
        .env("MOTEDB_KEY_CHANGE_CHILD_DIR", root)
        .env("MOTEDB_KEY_CHANGE_CHILD_AUTO", if auto { "1" } else { "0" })
        .status()
        .unwrap();
    assert!(status.success(), "the child that crashes failed");
}

#[test]
fn key_change_child_mode() {
    let Ok(dir) = std::env::var("MOTEDB_KEY_CHANGE_CHILD_DIR") else {
        return; // an ordinary run of the suite — not a child invocation
    };
    let db = Database::open(&dir).unwrap();
    db.execute("UPDATE g SET id = 100 WHERE v = 4").unwrap();
    // A query between the UPDATE and the exit: it can flush the write buffer,
    // so the tombstone of the old key and the row under the new one reach a
    // segment before the crash.
    db.query("SELECT COUNT(*) FROM g").unwrap();
    std::process::exit(0);
}

/// 不关库就退出: 重放之后行只在新键下 —— 旧键下的那一份没有跟着 WAL 记录回来。
///
/// 0.18.7: 表里两行主键 100, 主键 4 (自增表: 5) 插不进去。
#[test]
fn a_crash_after_the_update_brings_the_row_back_under_its_new_key() {
    for auto in [false, true] {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let (db, old_id) = fresh(root, auto);
        let before = rows(&db);
        db.checkpoint().unwrap();
        db.close().unwrap();
        child_that_crashes(root, auto);
        let db = Database::open(root).unwrap();
        assert_eq!(rows(&db), with_row(&before, 4, 100), "auto = {auto}");
        assert_eq!(count(&db), 5, "auto = {auto}");
        assert_eq!(by_id(&db, 100), vec![(100, 4)], "auto = {auto}");
        exec(&db, &format!("INSERT INTO g VALUES ({old_id}, 44)"));
        assert_eq!(count(&db), 6);
        db.close().unwrap();
    }
}

/// 事务里回滚 —— SQL 的、API 的、回到保存点的: 搬走的那一行回来, 新键下不留副本。
///
/// 0.18.7: 旧键恢复了, 新键下那一份留着。
#[test]
fn a_rollback_takes_the_moved_row_back() {
    for auto in [false, true] {
        let dir = TempDir::new().unwrap();
        let (db, _) = fresh(dir.path(), auto);
        let before = rows(&db);

        exec(&db, "BEGIN");
        exec(&db, "UPDATE g SET id = 100 WHERE v = 4");
        exec(&db, "ROLLBACK");
        assert_eq!(rows(&db), before, "auto = {auto}, SQL ROLLBACK");

        let txn = db.begin_transaction().unwrap();
        db.execute("UPDATE g SET id = 101 WHERE v = 3").unwrap();
        db.rollback_transaction(txn).unwrap();
        assert_eq!(rows(&db), before, "auto = {auto}, API rollback");

        exec(&db, "BEGIN");
        exec(&db, "SAVEPOINT a");
        exec(&db, "UPDATE g SET id = 102 WHERE v = 2");
        exec(&db, "UPDATE g SET v = 22 WHERE id = 102");
        exec(&db, "ROLLBACK TO a");
        exec(&db, "COMMIT");
        assert_eq!(rows(&db), before, "auto = {auto}, ROLLBACK TO SAVEPOINT");

        db.close().unwrap();
    }
}

/// 事务里提交: 自增表的行也搬到新号下 —— 包括事务里刚插进来、还没提交就被改了号的行。
///
/// 0.18.7 (自增表): COMMIT 把行存回旧键, 带着新号; 旧号从此插不进去。
#[test]
fn a_transactional_update_moves_the_row_at_commit() {
    for auto in [false, true] {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let (db, old_id) = fresh(root, auto);
        let before = rows(&db);
        exec(&db, "BEGIN");
        exec(&db, "UPDATE g SET id = 200 WHERE v = 4");
        exec(&db, "COMMIT");
        assert_eq!(rows(&db), with_row(&before, 4, 200), "auto = {auto}");
        assert_eq!(by_id(&db, 200), vec![(200, 4)], "auto = {auto}");
        // 旧号空出来了 —— 0.18.7 的自增表上它被旧键下那一行占着。
        exec(&db, &format!("INSERT INTO g VALUES ({old_id}, 44)"));
        assert_eq!(by_id(&db, old_id), vec![(old_id, 44)], "auto = {auto}");

        let taken = the_taken_id(auto);
        exec(&db, "BEGIN");
        let err = said(&db, &format!("UPDATE g SET id = {taken} WHERE v = 2"));
        assert!(
            err.contains("Duplicate primary key") && err.contains(&taken.to_string()),
            "auto = {auto}: {err}"
        );
        exec(&db, "ROLLBACK");

        exec(&db, "BEGIN");
        if auto {
            exec(&db, "INSERT INTO g (v) VALUES (50)");
        } else {
            exec(&db, "INSERT INTO g VALUES (900, 50)");
        }
        exec(&db, "UPDATE g SET id = 300 WHERE v = 50");
        exec(&db, "COMMIT");
        assert_eq!(by_id(&db, 300), vec![(300, 50)], "auto = {auto}");
        if auto {
            // 计数器在新号之上。
            exec(&db, "INSERT INTO g (v) VALUES (51)");
            assert_eq!(by_id(&db, 301), vec![(301, 51)], "auto = {auto}");
        }
        assert_eq!(count(&db), if auto { 8 } else { 7 }, "auto = {auto}");
        db.close().unwrap();
    }
}
