//! AUTO_INCREMENT 的计数器必须高于表里每一个在用的键 —— 每一条写入路径之后。
//!
//! 0.18.7 及以前, 四条路把它落在后面, 下一条 INSERT 于是把号发给已经在表里的行, 把它写掉:
//!
//! * 不关库就退出: 重开时计数器是上一个 checkpoint 存的值, WAL 带回来的行都在它之上;
//! * 多行 INSERT、`insert_rows`、百行以上的批量: 只有单行路径把号记给登记册, 而 checkpoint
//!   存的是登记册 —— 一条多行 INSERT 之后关库重开, 下一个号是这一批的第一个;
//! * `ALTER TABLE … AUTO_INCREMENT = n`, n 不高于最大的键: 计数器照设;
//! * `UPDATE … SET id = <更大的值>`: 计数器不跟上。
//!
//! 同一处还修了: ALTER 在没插过行的表上报错、ALTER 的值不持久; 事务里的显式主键被换成自动号;
//! 批量里的负数显式主键被换成自动号。这里每一条都先在未修改的 0.18.7 上复现。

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

fn ids(db: &Database) -> Vec<i64> {
    db.query("SELECT id FROM g ORDER BY id")
        .unwrap()
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{other:?}"),
        })
        .collect()
}

/// 第 `1..=n` 行, v = id − 1。
fn seeded(db: &Database, n: i64) {
    exec(
        db,
        "CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
    );
    for i in 0..n {
        exec(db, &format!("INSERT INTO g (v) VALUES ({i})"));
    }
}

/// `v` of every row, by id — the rows themselves, not only how many.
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
        .arg("counter_child_mode")
        .arg("--exact")
        .arg("--nocapture")
        .env("MOTEDB_COUNTER_CHILD_DIR", root)
        .status()
        .unwrap();
    assert!(status.success(), "the child that crashes failed");
}

#[test]
fn counter_child_mode() {
    let Ok(dir) = std::env::var("MOTEDB_COUNTER_CHILD_DIR") else {
        return; // an ordinary run of the suite — not a child invocation
    };
    let db = Database::open(&dir).unwrap();
    for i in 10..15 {
        db.execute(&format!("INSERT INTO g (v) VALUES ({i})"))
            .unwrap();
    }
    std::process::exit(0);
}

/// 不关库就退出: 重开之后, WAL 带回来的行都在, 下一个号在它们之上。
///
/// 0.18.7: checkpoint 存的计数器是 1; 重开后 INSERT 得到号 2, 把 v = 1 的那一行写掉。
#[test]
fn after_a_crash_the_counter_continues_above_the_rows_the_wal_brought_back() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    {
        let db = Database::create(root).unwrap();
        seeded(&db, 1);
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    child_that_crashes(root);
    let db = Database::open(root).unwrap();
    assert_eq!(values(&db), vec![0, 10, 11, 12, 13, 14]);
    exec(&db, "INSERT INTO g (v) VALUES (20)");
    exec(&db, "INSERT INTO g (v) VALUES (21)");
    assert_eq!(values(&db), vec![0, 10, 11, 12, 13, 14, 20, 21]);
    assert_eq!(ids(&db), (1..=8).collect::<Vec<_>>());
    db.close().unwrap();
}

/// 多行 INSERT、`insert_rows`、百行以上的批量之后关库重开: 下一个号在这一批之上。
///
/// 0.18.7: 只有单行路径把号记给登记册, 登记册停在 1; 重开后 INSERT 得到号 2, 把 v = 10 的
/// 那一行写掉。中间不能夹一条单行 INSERT —— 那一条会把登记册带到最新。
#[test]
fn rows_of_every_batch_are_above_the_counter_after_a_reopen() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    {
        let db = Database::create(root).unwrap();
        seeded(&db, 1);
        exec(&db, "INSERT INTO g (v) VALUES (10), (11), (12)");
        assert_eq!(
            db.insert_rows(
                "g",
                vec![
                    vec![Value::Null, Value::Integer(20)],
                    vec![Value::Null, Value::Integer(21)],
                ],
            )
            .unwrap(),
            2
        );
        let batch: Vec<String> = (0..200).map(|i| format!("({})", 1000 + i)).collect();
        exec(
            &db,
            &format!("INSERT INTO g (v) VALUES {}", batch.join(", ")),
        );
        assert_eq!(
            db.query("SELECT COUNT(*) FROM g").unwrap()[0][0],
            Value::Integer(206)
        );
        // The ids are the first 206, one after the other — a bulk batch takes
        // none that no row gets.
        assert_eq!(ids(&db), (1..=206).collect::<Vec<_>>());
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    let db = Database::open(root).unwrap();
    exec(&db, "INSERT INTO g (v) VALUES (4000)");
    assert_eq!(ids(&db).last().copied(), Some(207));
    assert_eq!(
        db.query("SELECT COUNT(*) FROM g").unwrap()[0][0],
        Value::Integer(207)
    );
    // The row of id 2 is the one the batch put there.
    assert_eq!(values(&db)[..7], [0, 10, 11, 12, 20, 21, 1000]);
    exec(&db, "INSERT INTO g (v) VALUES (5000)");
    assert_eq!(ids(&db).last().copied(), Some(208));
    assert_eq!(&values(&db)[206..], &[4000, 5000]);
    db.close().unwrap();
}

/// 一句里既有显式的号又有自动的号: 每一行按顺序取它自己的号, 自动的号跟着显式的走 ——
/// 与一条一条插相同。全是自动号的一句把号按一段取（一段都在最高的键之上, 不用逐个问）,
/// 连着发, 中间不空。
#[test]
fn a_statement_with_an_explicit_id_among_automatic_ones_keeps_the_order_of_its_rows() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    {
        let db = Database::create(root).unwrap();
        exec(
            &db,
            "CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
        );
        exec(&db, "INSERT INTO g VALUES (NULL, 10), (50, 11), (NULL, 12)");
        assert_eq!(ids(&db), vec![1, 50, 51]);
        assert_eq!(values(&db), vec![10, 11, 12]);
        exec(
            &db,
            "INSERT INTO g VALUES (NULL, 20), (NULL, 21), (NULL, 22)",
        );
        assert_eq!(ids(&db), vec![1, 50, 51, 52, 53, 54]);
        assert_eq!(values(&db), vec![10, 11, 12, 20, 21, 22]);
        // Mixed again; an explicit id below the counter moves nothing.
        exec(&db, "INSERT INTO g VALUES (NULL, 30), (5, 31), (NULL, 32)");
        assert_eq!(ids(&db), vec![1, 5, 50, 51, 52, 53, 54, 55, 56]);
        assert_eq!(values(&db), vec![10, 31, 11, 12, 20, 21, 22, 30, 32]);
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    let db = Database::open(root).unwrap();
    exec(&db, "INSERT INTO g (v) VALUES (40)");
    assert_eq!(ids(&db).last().copied(), Some(57));
    db.close().unwrap();
}

/// `ALTER TABLE … AUTO_INCREMENT` 在一张还没插过行的表上。
///
/// 0.18.7: "Table g does not have AUTO_INCREMENT" — 计数器要等第一条 INSERT 才有。
#[test]
fn alter_works_on_a_table_that_has_seen_no_insert() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(
        &db,
        "CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
    );
    exec(&db, "ALTER TABLE g AUTO_INCREMENT = 1000");
    exec(&db, "INSERT INTO g (v) VALUES (1)");
    assert_eq!(ids(&db), vec![1000]);
    db.close().unwrap();
}

/// ALTER 设的值留在库里: 之后不插行就关库重开, 下一个号还是它。
///
/// 0.18.7: 值只在内存里; 重开后下一个号是 2。
#[test]
fn the_altered_value_survives_a_reopen() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    {
        let db = Database::create(root).unwrap();
        seeded(&db, 1);
        exec(&db, "ALTER TABLE g AUTO_INCREMENT = 1000");
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    let db = Database::open(root).unwrap();
    exec(&db, "INSERT INTO g (v) VALUES (1)");
    assert_eq!(ids(&db), vec![1, 1000]);
    db.close().unwrap();
}

/// ALTER 到一个不高于最大键的值: 计数器被抬到最大键之上 (同 InnoDB), 没有一行被写掉。
/// 键空出来了就降得下去: 删掉末尾的行之后 ALTER 到它们的位置生效; 全删之后从 1 重来。
///
/// 0.18.7: 计数器照设; 表里号到 10, `ALTER … = 5` 之后 INSERT 把第 5 行写掉。
#[test]
fn alter_below_the_highest_key_in_use_is_raised_above_it() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    seeded(&db, 10);
    exec(&db, "ALTER TABLE g AUTO_INCREMENT = 5");
    exec(&db, "INSERT INTO g (v) VALUES (100)");
    assert_eq!(ids(&db), (1..=11).collect::<Vec<_>>());
    assert_eq!(values(&db), (0..10).chain([100]).collect::<Vec<_>>());

    exec(&db, "DELETE FROM g WHERE id >= 6");
    exec(&db, "ALTER TABLE g AUTO_INCREMENT = 6");
    exec(&db, "INSERT INTO g (v) VALUES (200)");
    assert_eq!(ids(&db), (1..=6).collect::<Vec<_>>());
    assert_eq!(values(&db), [0, 1, 2, 3, 4, 200]);

    exec(&db, "DELETE FROM g");
    exec(&db, "ALTER TABLE g AUTO_INCREMENT = 1");
    exec(&db, "INSERT INTO g (v) VALUES (300)");
    assert_eq!(ids(&db), vec![1]);
    db.close().unwrap();
}

/// `UPDATE … SET id = <更大的值>`: 行搬到新号下, 计数器跟过去。
///
/// 0.18.7: 行留在键 1 下、带着号 100 (按 100 查不到), 计数器还在 4。
#[test]
fn an_update_that_raises_the_id_takes_the_counter_past_it() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    seeded(&db, 3);
    exec(&db, "UPDATE g SET id = 100 WHERE id = 1");
    assert_eq!(
        db.query("SELECT v FROM g WHERE id = 100").unwrap()[0][0],
        Value::Integer(0)
    );
    exec(&db, "INSERT INTO g (v) VALUES (50)");
    assert_eq!(ids(&db), vec![2, 3, 100, 101]);
    // 改到一个已经在用的号: 拒绝, 哪一行都不动。
    let err = said(&db, "UPDATE g SET id = 2 WHERE id = 3");
    assert!(
        err.contains("Duplicate primary key") && err.contains("2"),
        "{err}"
    );
    assert_eq!(values(&db), vec![1, 2, 0, 50]);
    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = Database::open(root).unwrap();
    exec(&db, "INSERT INTO g (v) VALUES (60)");
    assert_eq!(ids(&db), vec![2, 3, 100, 101, 102]);
    db.close().unwrap();
}

/// 事务里的显式主键是那一行的号 —— 同事务外一样, 在用的号被拒绝。
///
/// 0.18.7: 号被换成下一个自动号 (50 变成 4), 在用的号也不查。
#[test]
fn an_explicit_id_inside_a_transaction_is_kept_and_checked() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    seeded(&db, 3);
    exec(&db, "BEGIN");
    exec(&db, "INSERT INTO g VALUES (50, 7)");
    exec(&db, "COMMIT");
    assert_eq!(ids(&db), vec![1, 2, 3, 50]);
    exec(&db, "BEGIN");
    let err = said(&db, "INSERT INTO g VALUES (50, 8)");
    assert!(
        err.contains("Duplicate primary key") && err.contains("50"),
        "{err}"
    );
    exec(&db, "ROLLBACK");

    let txn = db.begin_transaction().unwrap();
    let id = db
        .insert_row_with_txn("g", txn, vec![Value::Integer(60), Value::Integer(9)])
        .unwrap();
    assert_eq!(id, 60);
    let err = match db.insert_row_with_txn("g", txn, vec![Value::Integer(60), Value::Integer(10)]) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("key 60 is taken by a row of this transaction"),
    };
    assert!(err.contains("Duplicate primary key"), "{err}");
    db.commit_transaction(txn).unwrap();
    assert_eq!(ids(&db), vec![1, 2, 3, 50, 60]);
    assert_eq!(values(&db), vec![0, 1, 2, 7, 9]);
    exec(&db, "INSERT INTO g (v) VALUES (11)");
    assert_eq!(ids(&db).last().copied(), Some(61));
    db.close().unwrap();
}

/// 负数的显式主键按它自己的位置存: 单行、多行、`insert_rows`、百行以上都一样。
///
/// 0.18.7: 批量里的那一个被换成下一个自动号。
#[test]
fn a_negative_explicit_id_is_kept_on_every_path() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    {
        let db = Database::create(root).unwrap();
        seeded(&db, 3);
        exec(&db, "INSERT INTO g VALUES (-6, 4)");
        exec(&db, "INSERT INTO g VALUES (-5, 5), (80, 6)");
        assert_eq!(
            db.insert_rows(
                "g",
                vec![
                    vec![Value::Integer(-4), Value::Integer(7)],
                    vec![Value::Integer(81), Value::Integer(8)],
                ],
            )
            .unwrap(),
            2
        );
        let batch: Vec<String> = (0..100)
            .map(|i| {
                if i == 40 {
                    "(-3, 9)".to_string()
                } else {
                    format!("({}, 0)", 1000 + i)
                }
            })
            .collect();
        exec(&db, &format!("INSERT INTO g VALUES {}", batch.join(", ")));
        exec(&db, "INSERT INTO g (v) VALUES (10)");
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    let db = Database::open(root).unwrap();
    for (id, v) in [
        (-6, 4),
        (-5, 5),
        (-4, 7),
        (-3, 9),
        (80, 6),
        (81, 8),
        (1039, 0),
        (1041, 0),
        (1099, 0),
        (1100, 10),
    ] {
        // (1040 is the place the batch skipped for its negative key.)
        let got = db
            .query(&format!("SELECT v FROM g WHERE id = {id}"))
            .unwrap();
        assert_eq!(got, vec![vec![Value::Integer(v)]], "id {id}");
    }
    assert_eq!(
        db.query("SELECT COUNT(*) FROM g").unwrap()[0][0],
        Value::Integer(109)
    );
    exec(&db, "INSERT INTO g (v) VALUES (11)");
    assert_eq!(
        db.query("SELECT id FROM g WHERE v = 11").unwrap()[0][0],
        Value::Integer(1101)
    );
    db.close().unwrap();
}
