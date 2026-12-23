//! 预编译语句的快路径记着表当时的样子 —— 表变了, 它得跟着变。
//!
//! `execute_prepared` 把 SQL 文本解析一次、缓存起来; 形如 `SELECT <列> FROM t WHERE <主键> = ?` 的,
//! 再记下一份"快路径"元数据: 表的 schema、要投影的列位置、`SET` 的列位置。0.18.7 和此后的 HEAD
//! 上这份元数据一直用到语句被挤出缓存 —— 中间的 DDL 不碰它:
//!
//!     CREATE TABLE t (id INT PRIMARY KEY, v INT);
//!     INSERT INTO t VALUES (1, 7);
//!     execute_prepared("SELECT v FROM t WHERE id = ?", [1])        // 记下: v 在第 1 列
//!     DROP TABLE t;
//!     CREATE TABLE t (id INT PRIMARY KEY, name TEXT, v INT);        // v 挪到第 2 列
//!     INSERT INTO t VALUES (1, 'n', 7);
//!     execute_prepared("SELECT v FROM t WHERE id = ?", [1])
//!         0.18.7 / HEAD: 列名 v, 值 'n' —— 读的是新表第 1 列（name）
//!     execute_prepared("UPDATE t SET v = ? WHERE id = ?", [9, 1])
//!         0.18.7 / HEAD: affected 1, v 还是 7, name 成了 9 —— 写的是新表第 1 列
//!
//! `SELECT *` 带着旧的列名, `RENAME COLUMN` 之后照旧按旧名字答 —— 语句里的那一列已经不在了,
//! 该报 Column not found。
//!
//! 现在: 目录每变一次（建表、删表、加列、删列、改列名）换一代; 快路径的元数据记着它是哪一代
//! 算的, 对不上就重算。
//!
//! 这里每一条都先在未修改的 0.18.7 上复现。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The column names and the values of what `execute_prepared` returned.
fn prepared(db: &Database, sql: &str, params: Vec<Value>) -> (Vec<String>, Vec<Vec<Value>>) {
    let result = db
        .execute_prepared(sql, params)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let m = result
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (cols, rows) = m
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a row result"));
    (cols.to_vec(), rows.to_vec())
}

/// What a prepared UPDATE / DELETE says it affected.
fn affected(db: &Database, sql: &str, params: Vec<Value>) -> usize {
    let m = db
        .execute_prepared(sql, params)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let motedb::QueryResult::Modification { affected_rows } = m else {
        panic!("{sql}: not a modification");
    };
    affected_rows
}

fn text(v: &Value) -> String {
    format!("{v:?}")
}

fn reopened(db: &Database, root: &std::path::Path) -> Database {
    db.close().unwrap();
    Database::open(root).unwrap()
}

/// `t (id INT PRIMARY KEY, v INT)` with the fast path of the three statements below warmed up.
fn warmed() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    exec(&db, "INSERT INTO t VALUES (1, 7)");
    let (cols, rows) = prepared(&db, "SELECT v FROM t WHERE id = ?", vec![Value::Integer(1)]);
    assert_eq!(cols, ["v"]);
    assert_eq!(rows, vec![vec![Value::Integer(7)]]);
    assert_eq!(
        prepared(&db, "SELECT * FROM t WHERE id = ?", vec![Value::Integer(1)]).0,
        ["id", "v"]
    );
    assert_eq!(
        affected(
            &db,
            "UPDATE t SET v = ? WHERE id = ?",
            vec![Value::Integer(8), Value::Integer(1)]
        ),
        1
    );
    (dir, db)
}

#[test]
fn a_table_made_again_under_the_same_name_is_read_through_its_own_layout() {
    let (dir, db) = warmed();
    exec(&db, "DROP TABLE t");
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, v INT)");
    exec(&db, "INSERT INTO t VALUES (1, 'n', 7)");
    let (cols, rows) = prepared(&db, "SELECT v FROM t WHERE id = ?", vec![Value::Integer(1)]);
    assert_eq!(cols, ["v"]);
    assert_eq!(rows, vec![vec![Value::Integer(7)]]);
    let (cols, rows) = prepared(&db, "SELECT * FROM t WHERE id = ?", vec![Value::Integer(1)]);
    assert_eq!(cols, ["id", "name", "v"]);
    let shown: Vec<String> = rows[0].iter().map(text).collect();
    assert_eq!(
        shown,
        ["Integer(1)", "Text(ArcString(\"n\"))", "Integer(7)"]
    );
    db.close().unwrap();
    drop(dir);
}

#[test]
fn an_update_after_the_table_was_made_again_writes_the_column_it_names() {
    let (dir, db) = warmed();
    exec(&db, "DROP TABLE t");
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, v INT)");
    exec(&db, "INSERT INTO t VALUES (1, 'n', 7)");
    assert_eq!(
        affected(
            &db,
            "UPDATE t SET v = ? WHERE id = ?",
            vec![Value::Integer(9), Value::Integer(1)]
        ),
        1
    );
    let rows = db.query("SELECT name, v FROM t WHERE id = 1").unwrap();
    let shown: Vec<String> = rows[0].iter().map(text).collect();
    assert_eq!(shown, ["Text(ArcString(\"n\"))", "Integer(9)"]);
    db.close().unwrap();
    drop(dir);
}

/// The new table has as many columns as the old one, in another order of kinds:
/// the stale metadata used to pass its validation and write an integer into
/// a TEXT column.
#[test]
fn an_update_after_the_table_was_made_again_with_other_columns_writes_nothing() {
    let (dir, db) = warmed();
    exec(&db, "DROP TABLE t");
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, name TEXT)");
    exec(&db, "INSERT INTO t VALUES (1, 'n')");
    let err = db
        .execute_prepared(
            "UPDATE t SET v = ? WHERE id = ?",
            vec![Value::Integer(9), Value::Integer(1)],
        )
        .err()
        .expect("the statement sets a column that is gone; it must not write");
    assert!(err.to_string().contains('v'), "{err}");
    let rows = db.query("SELECT name FROM t WHERE id = 1").unwrap();
    assert_eq!(text(&rows[0][0]), "Text(ArcString(\"n\"))");
    db.close().unwrap();
    drop(dir);
}

#[test]
fn a_renamed_column_is_no_longer_found_under_its_old_name() {
    let (dir, db) = warmed();
    exec(&db, "ALTER TABLE t RENAME COLUMN v TO w");
    let err = db
        .execute_prepared("SELECT v FROM t WHERE id = ?", vec![Value::Integer(1)])
        .err()
        .expect("the statement names a column that is gone; it must not answer");
    assert!(err.to_string().contains("v"), "{err}");
    let (cols, rows) = prepared(&db, "SELECT w FROM t WHERE id = ?", vec![Value::Integer(1)]);
    assert_eq!(cols, ["w"]);
    assert_eq!(rows, vec![vec![Value::Integer(8)]]);
    db.close().unwrap();
    drop(dir);
}

/// 守着: 重开之后缓存是空的, 一切照新表算 —— 此前就如此。
#[test]
fn after_a_reopen_the_statements_see_the_new_table() {
    let (dir, db) = warmed();
    exec(&db, "DROP TABLE t");
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, v INT)");
    exec(&db, "INSERT INTO t VALUES (1, 'n', 7)");
    db.checkpoint().unwrap();
    let root = std::path::PathBuf::from(dir.path());
    let db = reopened(&db, &root);
    let (cols, rows) = prepared(&db, "SELECT v FROM t WHERE id = ?", vec![Value::Integer(1)]);
    assert_eq!(cols, ["v"]);
    assert_eq!(rows, vec![vec![Value::Integer(7)]]);
    db.close().unwrap();
}
