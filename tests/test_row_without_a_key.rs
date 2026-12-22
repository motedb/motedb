//! 整数主键的表不收没有键的行。
//!
//! INSERT 的各条路径（单行、多行、批量、事务里）早就拒绝 NULL 主键, 非自增表上的
//! `UPDATE … SET id = NULL` 也拒绝。漏的是自增表上的 `UPDATE … SET id = NULL`: 0.18.7 和此后的
//! HEAD 都返回 Ok —— 行留在原地, 键成了 NULL, 存在一个按键写得出来的行号下。按主键点查从此
//! 只凭位置就认一行（`pk_key::place_is_the_key`）, 这样的行不能再有。
//!
//! 自增表的 INSERT 是例外: NULL 是"分配一个"。
//!
//! 第二条在未修改的 0.18.7 上复现; 第一条守着此前就有的拒绝。

use motedb::types::Value;
use motedb::Database;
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

/// Whether `sql` was refused because the row has no key — either wording:
/// the batch paths say the key column cannot be NULL before they ask about
/// the key.
fn no_key(err: &str) -> bool {
    let err = err.to_lowercase();
    err.contains("null primary key") || err.contains("'id' cannot be null")
}

/// `(id, v)` of every row, by `v`.
fn rows(db: &Database) -> Vec<(Option<i64>, i64)> {
    db.query("SELECT id, v FROM t ORDER BY v")
        .unwrap()
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Null, Value::Integer(v)) => (None, *v),
            (Value::Integer(id), Value::Integer(v)) => (Some(*id), *v),
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn a_row_without_a_key_is_refused_by_every_path() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    exec(&db, "INSERT INTO t VALUES (10, 1), (20, 2)");
    let before = [(Some(10), 1), (Some(20), 2)];

    // The two paths that refused before.
    let err = said(&db, "INSERT INTO t VALUES (NULL, 3)");
    assert!(no_key(&err), "{err}");
    let err = said(&db, "INSERT INTO t VALUES (30, 3), (NULL, 4)");
    assert!(no_key(&err), "{err}");
    let err = db
        .insert_rows("t", vec![vec![Value::Null, Value::Integer(3)]])
        .map_err(|e| e.to_string());
    assert!(no_key(&err.unwrap_err()));
    let err = db
        .insert_rows(
            "t",
            vec![
                vec![Value::Integer(30), Value::Integer(3)],
                vec![Value::Null, Value::Integer(4)],
            ],
        )
        .map_err(|e| e.to_string());
    assert!(no_key(&err.unwrap_err()));
    assert_eq!(rows(&db), before);

    // A transaction: refused inside it, and the transaction goes on.
    exec(&db, "BEGIN");
    let err = said(&db, "INSERT INTO t VALUES (NULL, 3)");
    assert!(no_key(&err), "{err}");
    exec(&db, "INSERT INTO t VALUES (30, 3)");
    exec(&db, "COMMIT");
    assert_eq!(rows(&db), [(Some(10), 1), (Some(20), 2), (Some(30), 3)]);

    // An UPDATE that takes the row's key away — in a transaction and out of one.
    let err = said(&db, "UPDATE t SET id = NULL WHERE v = 3");
    assert!(no_key(&err), "{err}");
    let err = said(&db, "UPDATE t SET id = NULL");
    assert!(no_key(&err), "{err}");
    exec(&db, "BEGIN");
    let err = said(&db, "UPDATE t SET id = NULL WHERE v = 3");
    assert!(no_key(&err), "{err}");
    exec(&db, "COMMIT");
    assert_eq!(rows(&db), [(Some(10), 1), (Some(20), 2), (Some(30), 3)]);

    // Nothing sits under the ids a row without a key would have taken.
    assert_eq!(
        db.query("SELECT COUNT(*) FROM t WHERE id IN (1, 2, 3, 4)")
            .unwrap(),
        vec![vec![Value::Integer(0)]]
    );
    assert_eq!(
        db.query("SELECT v FROM t WHERE id = 30").unwrap(),
        vec![vec![Value::Integer(3)]]
    );

    // A row that gets its key back is an ordinary update.
    exec(&db, "UPDATE t SET id = 40 WHERE v = 3");
    assert_eq!(rows(&db), [(Some(10), 1), (Some(20), 2), (Some(40), 3)]);
    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(rows(&db), [(Some(10), 1), (Some(20), 2), (Some(40), 3)]);
    db.close().unwrap();
}

/// 自增表的 INSERT 给 NULL 分配一个键; UPDATE 也不许把键拿走。
#[test]
fn an_auto_increment_table_assigns_a_key_to_null_and_keeps_every_key() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(
        &db,
        "CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
    );
    exec(&db, "INSERT INTO t VALUES (NULL, 1), (NULL, 2)");
    assert_eq!(rows(&db), [(Some(1), 1), (Some(2), 2)]);
    assert_eq!(
        db.insert_rows("t", vec![vec![Value::Null, Value::Integer(3)]])
            .unwrap(),
        1
    );
    assert_eq!(rows(&db), [(Some(1), 1), (Some(2), 2), (Some(3), 3)]);
    exec(&db, "BEGIN");
    exec(&db, "INSERT INTO t VALUES (NULL, 4)");
    exec(&db, "COMMIT");
    assert_eq!(rows(&db).len(), 4);

    let err = said(&db, "UPDATE t SET id = NULL WHERE v = 4");
    assert!(no_key(&err), "{err}");
    assert_eq!(
        rows(&db),
        [(Some(1), 1), (Some(2), 2), (Some(3), 3), (Some(4), 4)]
    );
    db.close().unwrap();
}
