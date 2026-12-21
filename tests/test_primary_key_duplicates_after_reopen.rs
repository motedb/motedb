//! 批量写入认不出已经在表里的主键 —— 重开之后, 一条多行 INSERT 把原来那一行换掉。
//!
//! 单行 INSERT 判断主键在不在, 问的是存储; 批量的几条路只信主键缓存 —— 而缓存每次 `open()`
//! 之后都是空的, 还有上限。0.18.7 及以前:
//!
//!     INSERT INTO t VALUES (5, 50);  关库, 重开
//!     INSERT INTO t VALUES (6, 60), (5, 99)      →  Ok
//!     SELECT * FROM t                            →  (5, 99), (6, 60)
//!
//! 语句说成功, 主键为 5 的那一行没了。`insert_rows`、百行以上带显式主键的批量一样; 同一批里
//! `2147483648` 与 `-2147483648`（同一个键的两种写法）也是后者顶掉前者。
//!
//! 现在批量的每条路都问存储: 报重复, 这一批一行不写。键比表里现有最大的还大的不用问（批量
//! 追加的常见情形, 不多花时间）。
//!
//! 这里每一条都先在未修改的 0.18.7 上复现。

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

fn rows(db: &Database) -> Vec<(i64, i64)> {
    db.query("SELECT id, v FROM t ORDER BY id")
        .unwrap()
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Integer(i), Value::Integer(v)) => (*i, *v),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// `t (id INT PRIMARY KEY, v INT)`: 第 `0..n` 行, v = id × 10; 关库重开。
fn reopened(root: &std::path::Path, n: i64) -> Database {
    let db = Database::create(root).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    for i in 0..n {
        exec(&db, &format!("INSERT INTO t VALUES ({i}, {})", i * 10));
    }
    db.checkpoint().unwrap();
    db.close().unwrap();
    Database::open(root).unwrap()
}

/// 重开之后一条多行 INSERT 里有一个已经在表里的主键: 报重复, 一行不写。
///
/// 0.18.7: "INSERT … VALUES (500, 60), (5, 99): Ok"; 表里多了 (500, 60), 少了 (5, 50)。
#[test]
fn a_multi_row_insert_does_not_write_over_the_row_that_has_the_key() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = reopened(root, 10);
    let err = said(&db, "INSERT INTO t VALUES (500, 60), (5, 99)");
    assert!(
        err.contains("Duplicate primary key") && err.contains("5"),
        "{err}"
    );
    assert_eq!(rows(&db), (0..10).map(|i| (i, i * 10)).collect::<Vec<_>>());
    // 被拒绝的那一批没有占住键: 500 现在写得进去。
    exec(&db, "INSERT INTO t VALUES (500, 60)");
    assert_eq!(
        db.query("SELECT v FROM t WHERE id = 500").unwrap()[0][0],
        Value::Integer(60)
    );
    assert_eq!(
        db.query("SELECT v FROM t WHERE id = 5").unwrap()[0][0],
        Value::Integer(50)
    );
    db.close().unwrap();
}

/// 同一个会话里也不行 —— 缓存被挤掉之后。`insert_rows`、百行以上带显式主键的批量、
/// `INSERT … SELECT`: 每一条都报重复, 这一批一行不写, 重开之后照旧。
///
/// 0.18.7: 三条都是 "Ok", 主键为 5 的那一行被换掉。
#[test]
fn every_batch_path_asks_storage_and_writes_nothing_when_one_key_is_taken() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = reopened(root, 200);
    let before = rows(&db);

    let err = match db.insert_rows(
        "t",
        vec![
            vec![Value::Integer(500), Value::Integer(1)],
            vec![Value::Integer(5), Value::Integer(99)],
        ],
    ) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("insert_rows: a row with key 5 is in the table"),
    };
    assert!(
        err.contains("Duplicate primary key") && err.contains("5"),
        "{err}"
    );
    assert_eq!(rows(&db), before);

    let mut sql = String::from("INSERT INTO t VALUES ");
    for i in 500..600 {
        sql.push_str(&format!("({}, {}), ", i, i * 10));
    }
    sql.push_str("(5, 98)");
    let err = said(&db, &sql);
    assert!(
        err.contains("Duplicate primary key") && err.contains("5"),
        "{err}"
    );
    assert_eq!(rows(&db), before);

    exec(&db, "CREATE TABLE src (n INT)");
    exec(&db, "INSERT INTO src VALUES (700), (5)");
    let err = said(&db, "INSERT INTO t SELECT n, 97 FROM src");
    assert!(
        err.contains("Duplicate primary key") && err.contains("5"),
        "{err}"
    );
    assert_eq!(rows(&db), before);
    assert_eq!(
        db.query("SELECT v FROM t WHERE id = 5").unwrap()[0][0],
        Value::Integer(50)
    );

    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(rows(&db), before);
    db.close().unwrap();
}

/// 同一批里的两个写法共用一个键: `2147483648` 与 `-2147483648`。后者被拒绝, 报错说出它顶的
/// 是哪一行; 这一批一行不写。
///
/// 0.18.7: "Ok", 表里只有 (2147483648, 1) —— 第二行把第一行顶掉了。
#[test]
fn two_spellings_of_one_key_in_one_batch_are_refused() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    let err = said(
        &db,
        "INSERT INTO t VALUES (2147483648, 1), (-2147483648, 2), (3, 3)",
    );
    assert!(
        err.contains("-2147483648") && err.contains("2147483648") && err.contains("taken"),
        "{err}"
    );
    assert!(rows(&db).is_empty(), "{:?}", rows(&db));
    exec(&db, "INSERT INTO t VALUES (2147483648, 1), (3, 3)");
    assert_eq!(rows(&db), vec![(3, 3), (2147483648, 1)]);
    db.close().unwrap();
}

/// 键比表里最大的还大的一批照常快 —— 十万行追加不多一次点查。只看它对: 每一行都在。
#[test]
fn a_batch_of_new_keys_above_the_highest_one_is_stored_whole() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = reopened(root, 50);
    let batch: Vec<Vec<Value>> = (1000..1200)
        .map(|i| vec![Value::Integer(i), Value::Integer(i)])
        .collect();
    assert_eq!(db.insert_rows("t", batch).unwrap(), 200);
    assert_eq!(
        db.query("SELECT COUNT(*) FROM t").unwrap()[0][0],
        Value::Integer(250)
    );
    db.close().unwrap();
}
