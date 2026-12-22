//! 行号计数器只数需要内部行号的表。
//!
//! 主键不是整数列的表（或者没有主键的表）把行存在内部行号下, 号从一个计数器领。重开之后计数器从
//! "在用的最大行号 + 1"开始。0.18.7 及以前它数的是**所有表**的行号 —— 而整数主键表的行号就是主键本身,
//! 时间戳索引里的条目数也被当成行号数: 别的表里存过一个大键, 重开之后这张表的新行就从那个数往后领。
//! 过了 2^32, 0.18.7 绕回 0, 新行盖掉旧行, 什么也不说; 0.18.8 的守卫把它变成 "row ids exhausted" ——
//! 一样写不进去。
//!
//! 这里每一条都先在 HEAD（修之前）上复现; 第一条也在 0.18.7 上复现。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn keys(db: &Database) -> Vec<String> {
    let mut k: Vec<String> = db
        .query("SELECT k FROM t ORDER BY k")
        .unwrap()
        .iter()
        .map(|r| match &r[0] {
            Value::Text(s) => s.as_str().to_string(),
            other => panic!("{other:?}"),
        })
        .collect();
    k.sort();
    k
}

/// 整数主键表里的大键, 重开之后不让别的表的行号用完。
///
/// 0.18.7: 重开后计数器在 2^32, 'd'、'e'、'f' 绕回 0、1、2, 盖掉了 'a'、'b'、'c' —— 不报错。
/// HEAD（修之前）: 第一条 INSERT 就报 "row ids exhausted"。
#[test]
fn a_big_integer_key_elsewhere_does_not_exhaust_the_row_ids() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(&db, "CREATE TABLE big (id INT PRIMARY KEY, v INT)");
    exec(&db, "INSERT INTO big VALUES (4294967295, 1)");
    exec(&db, "CREATE TABLE t (k TEXT PRIMARY KEY, v INT)");
    exec(&db, "INSERT INTO t VALUES ('a', 1), ('b', 2), ('c', 3)");
    // A table without a primary key at all hands out ids from the same counter.
    exec(&db, "CREATE TABLE n (v INT)");
    exec(&db, "INSERT INTO n VALUES (1), (2)");
    db.checkpoint().unwrap();
    db.close().unwrap();

    let db = Database::open(dir.path()).unwrap();
    exec(&db, "INSERT INTO t VALUES ('d', 4), ('e', 5), ('f', 6)");
    exec(&db, "INSERT INTO n VALUES (3), (4), (5)");
    assert_eq!(keys(&db), ["a", "b", "c", "d", "e", "f"]);
    let n = match &db.query("SELECT COUNT(*) FROM n").unwrap()[0][0] {
        Value::Integer(n) => *n,
        other => panic!("{other:?}"),
    };
    assert_eq!(n, 5);
    assert_eq!(
        db.query("SELECT v FROM big WHERE id = 4294967295").unwrap(),
        vec![vec![Value::Integer(1)]]
    );
    db.checkpoint().unwrap();
    db.close().unwrap();

    // And once more: the big key is still there, the rows are all there.
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(keys(&db), ["a", "b", "c", "d", "e", "f"]);
    exec(&db, "INSERT INTO t VALUES ('g', 7)");
    assert_eq!(keys(&db), ["a", "b", "c", "d", "e", "f", "g"]);
    db.close().unwrap();
}

/// 别的表的行（时间戳索引里的条目）不抬这个计数器: 重开之后新行号紧接在用的最大号之后。
///
/// 0.18.7 和 HEAD（修之前）: 计数器从时间戳索引的条目数开始 —— 200 张时间戳行在整数主键表里,
/// `t` 的新行领到 201 而不是 3。
#[test]
fn rows_of_keyed_tables_do_not_lift_the_counter() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(
        &db,
        "CREATE TABLE ts (id INT PRIMARY KEY, at TIMESTAMP, v INT)",
    );
    for c in 0..2 {
        let values: Vec<String> = (0..100)
            .map(|i| {
                format!(
                    "({}, {}, {})",
                    c * 100 + i + 1,
                    1_700_000_000_000_000i64 + i,
                    i
                )
            })
            .collect();
        exec(&db, &format!("INSERT INTO ts VALUES {}", values.join(",")));
    }
    exec(&db, "CREATE TABLE t (k TEXT PRIMARY KEY, v INT)");
    exec(&db, "INSERT INTO t VALUES ('a', 1), ('b', 2)");
    db.checkpoint().unwrap();
    // The ids the two rows hold — the counter hands out the one after them.
    let used: Vec<u64> = (0..8)
        .filter(|&i| db.get_row("t", i).unwrap().is_some())
        .collect();
    assert_eq!(used.len(), 2, "{used:?}");
    let next = used.last().unwrap() + 1;
    db.close().unwrap();

    let db = Database::open(dir.path()).unwrap();
    exec(&db, "INSERT INTO t VALUES ('c', 3)");
    let row = db.get_row("t", next).unwrap();
    assert!(
        matches!(row.as_deref(), Some([Value::Text(k), Value::Integer(3)]) if k.as_str() == "c"),
        "the new row sits under id {next}: {row:?}"
    );
    assert_eq!(keys(&db), ["a", "b", "c"]);
    db.close().unwrap();
}

/// `doctor()` 说出这个空间: 哪些表在用、用到哪儿了 —— 整数主键表的键不算在内。
#[test]
fn doctor_says_how_much_of_the_row_id_space_is_in_use() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(&db, "CREATE TABLE big (id INT PRIMARY KEY, v INT)");
    exec(&db, "INSERT INTO big VALUES (4000000000, 1)");
    exec(&db, "CREATE TABLE t (k TEXT PRIMARY KEY, v INT)");
    exec(&db, "INSERT INTO t VALUES ('a', 1), ('b', 2)");
    exec(&db, "CREATE TABLE n (v INT)");
    exec(&db, "INSERT INTO n VALUES (1)");
    exec(
        &db,
        "CREATE TABLE keyed (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
    );
    exec(&db, "INSERT INTO keyed (v) VALUES (1)");

    let check = |db: &Database| -> String {
        let report = db.doctor();
        let check = report
            .checks
            .iter()
            .find(|c| c.name == "row_ids.space")
            .expect("row_ids.space");
        check.detail.clone()
    };
    let detail = check(&db);
    assert!(detail.starts_with("2 table(s)"), "{detail}");
    let highest: u64 = detail
        .split("the highest id in use is ")
        .nth(1)
        .unwrap()
        .split(|c: char| !c.is_ascii_digit())
        .next()
        .unwrap()
        .parse()
        .unwrap();
    assert!(highest < 100, "{detail}");
    db.close().unwrap();
}
