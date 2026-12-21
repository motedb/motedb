//! 时间戳索引是整个库的, 只按行号记: 行没了, 条目得跟着走。
//!
//! DELETE 会把自己那一行的时间戳条目摘掉; 另外两条让行消失的路不摘 ——
//! `ALTER TABLE … FORGET MISSING SEGMENTS` 和 `DROP TABLE`。0.18.7 上:
//!
//! * 让掉的段里的行, `query_timestamp_range` 照旧答它们的行号 —— 行已经不在了;
//! * 让掉之后关库重开, 行号从剩下的行往上重新发: 让掉的那些号发给新行, 旧条目就替新行
//!   回答 —— 按旧时间查, 返回一行时间完全不同的新行;
//! * DROP TABLE 之后表的条目永远留着; 新表重开之后把行号用掉, 同样替新行回答。
//!
//! 现在了结之后库里是完整的（没有哪张表还有读不出来的段）就把不在任何表里的条目摘掉;
//! DROP TABLE 摘掉自己那一张表的（另一张表同号同时刻的行留着）。这里每一条（除了标了
//! "守着"的）都先在未修改的 0.18.7 上复现。

use motedb::types::{Row, Timestamp, Value};
use motedb::Database;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

fn us(i: i64) -> i64 {
    1_700_000_000_000_000 + i * 1_000_000
}

fn row(i: i64, ts: i64) -> Row {
    vec![
        Value::Text(format!("n{i}").into()),
        Value::Timestamp(Timestamp::from_micros(us(ts))),
        Value::Integer(i),
    ]
}

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn create(db: &Database, table: &str) {
    exec(
        db,
        &format!("CREATE TABLE {table} (name TEXT PRIMARY KEY, ts TIMESTAMP, v INT)"),
    );
}

fn range(db: &Database, from: i64, to: i64) -> Vec<u64> {
    db.query_timestamp_range(us(from), us(to)).unwrap()
}

/// The segment files of `table`, in id order.
fn seg_files(root: &Path, table: &str) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(root.join("columnar_ms").join(table))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "sst"))
        .collect();
    v.sort();
    v
}

/// `table` with rows `0..n` in one segment and rows `n..n + 10` in another
/// (the newest), closed.
fn two_segments(root: &Path, table: &str, n: i64) {
    let db = Database::create(root).unwrap();
    create(&db, table);
    for i in 0..n {
        db.insert_row(table, row(i, i)).unwrap();
    }
    db.checkpoint().unwrap();
    for i in n..n + 10 {
        db.insert_row(table, row(i, i)).unwrap();
    }
    db.checkpoint().unwrap();
    db.close().unwrap();
    assert_eq!(seg_files(root, table).len(), 2, "{table}");
}

/// 让掉的段里的行不再被答出来; 重开之后它们的行号发给新行, 新行按自己的时间被找到。
///
/// 0.18.7: 了结之后 `query_timestamp_range` 照旧答 [300..309]; 重开之后新行拿到号 300,
/// 按它的时间查不到它, 按让掉的那一行的时间查到它。
#[test]
fn rows_given_up_leave_the_timestamp_index() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    two_segments(root, "m", 300);
    std::fs::remove_file(&seg_files(root, "m")[1]).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(range(&db, 300, 309), (300..310).collect::<Vec<_>>());
    assert_eq!(range(&db, -1, 309).len(), 310);
    let given_up = db.forget_missing_segments("m").unwrap();
    assert_eq!(given_up, vec![2]);
    assert!(
        range(&db, 300, 309).is_empty(),
        "{:?}",
        range(&db, 300, 309)
    );
    assert_eq!(range(&db, -1, 309).len(), 300);
    // The rows that remain answer as before.
    assert_eq!(range(&db, 0, 9), (0..10).collect::<Vec<_>>());
    db.checkpoint().unwrap();
    db.close().unwrap();

    // 重开: 行号从剩下的行往上发。
    let db = Database::open(root).unwrap();
    let id = db.insert_row("m", row(1000, 5)).unwrap();
    assert!(
        range(&db, 300, 309).is_empty(),
        "row {id}: {:?}",
        range(&db, 300, 309)
    );
    let mut of_5 = range(&db, 5, 5);
    of_5.sort_unstable();
    assert_eq!(of_5, vec![5, id]);
    assert_eq!(
        db.get_row("m", id).unwrap(),
        Some(vec![
            Value::Text("n1000".into()),
            Value::Timestamp(Timestamp::from_micros(us(5))),
            Value::Integer(1000),
        ])
    );
    db.close().unwrap();
}

/// DROP TABLE 摘掉自己那一张表的条目 —— 表的行重开之后被新表的行用掉也不替它们回答。
///
/// 0.18.7: DROP 之后 `query_timestamp_range` 仍答 100 个行号, 重开之后照旧。
#[test]
fn a_dropped_table_takes_its_entries_out_of_the_timestamp_index() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    create(&db, "m");
    for i in 0..100 {
        db.insert_row("m", row(i, i)).unwrap();
    }
    db.checkpoint().unwrap();
    assert_eq!(range(&db, 0, 99).len(), 100);
    exec(&db, "DROP TABLE m");
    assert!(range(&db, 0, 99).is_empty(), "{}", range(&db, 0, 99).len());
    create(&db, "n");
    let id = db.insert_row("n", row(0, 500)).unwrap();
    assert!(range(&db, 0, 99).is_empty());
    assert_eq!(range(&db, 500, 500), vec![id]);
    db.checkpoint().unwrap();
    db.close().unwrap();

    let db = Database::open(root).unwrap();
    let next = db.insert_row("n", row(1, 501)).unwrap();
    assert!(range(&db, 0, 99).is_empty(), "{}", range(&db, 0, 99).len());
    assert_eq!(range(&db, 500, 501), vec![id, next]);
    db.close().unwrap();
}

/// 守着: 另一张表同一时刻的行 —— 它的条目留着。行号是整个库一起发的, 这里两张表的行
/// 交错: m 的第 i 行是 2i, p 的第 i 行是 2i + 1。
#[test]
fn a_dropped_table_leaves_another_tables_entries_alone() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    create(&db, "m");
    create(&db, "p");
    for i in 0..10 {
        db.insert_row("m", row(i, i)).unwrap();
        db.insert_row("p", row(100 + i, i)).unwrap();
    }
    db.checkpoint().unwrap();
    assert_eq!(range(&db, 0, 9), (0..20).collect::<Vec<u64>>());
    exec(&db, "DROP TABLE m");
    // m 的条目走了, p 的留着。
    assert_eq!(
        range(&db, 0, 9),
        (0..10).map(|i| 2 * i + 1).collect::<Vec<u64>>()
    );
    for i in 0..10u64 {
        let row = db.get_row("p", 2 * i + 1).unwrap().unwrap();
        assert_eq!(row[0], Value::Text(format!("n{}", 100 + i).into()));
    }
    db.close().unwrap();
}

/// 另一张表还有读不出来的段时, 条目留着（读不出来的行不算没了）; 等到库完整了 ——
/// 两张表都了结 —— 一起摘掉。
///
/// 0.18.7: 两张都了结之后照旧答让掉的行。
#[test]
fn the_entries_stay_until_the_database_is_whole() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    {
        let db = Database::create(root).unwrap();
        create(&db, "m");
        create(&db, "p");
        // 100 行一段、10 行一段（太小的段在一次 checkpoint 里就并成一个了）。
        for i in 0..100 {
            db.insert_row("m", row(i, i)).unwrap();
            db.insert_row("p", row(100 + i, i)).unwrap();
        }
        db.checkpoint().unwrap();
        for i in 100..110 {
            db.insert_row("m", row(i, i)).unwrap();
            db.insert_row("p", row(100 + i, i)).unwrap();
        }
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    assert_eq!(seg_files(root, "m").len(), 2);
    assert_eq!(seg_files(root, "p").len(), 2);
    std::fs::remove_file(&seg_files(root, "m")[1]).unwrap();
    std::fs::remove_file(&seg_files(root, "p")[1]).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(range(&db, 100, 109).len(), 20);
    assert_eq!(db.forget_missing_segments("m").unwrap(), vec![2]);
    // p still has a segment that cannot be read.
    assert_eq!(range(&db, 100, 109).len(), 20);
    assert_eq!(db.forget_missing_segments("p").unwrap(), vec![2]);
    assert!(
        range(&db, 100, 109).is_empty(),
        "{:?}",
        range(&db, 100, 109)
    );
    assert_eq!(range(&db, 0, 99).len(), 200);
    db.close().unwrap();
}
