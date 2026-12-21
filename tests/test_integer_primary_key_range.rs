//! 整数主键按 32 位存。
//!
//! 行的键是 `(表号 << 32) | 行号`, 主键是整数列的表拿主键当行号 —— 非负的原样, 负数记在
//! 高半段（`0x8000_0000 | 低 31 位`）。所以一个表里键只有 32 位, 而 `INT` 是 64 位整数:
//!
//! * 4294967296（2^32）与 0 是同一个键: 0.18.7 上先插 4294967296, 再插 0 报 "Duplicate
//!   primary key Integer(0)"; `WHERE id = 0` 返回的是主键为 4294967296 的那一行; 毫秒
//!   时间戳当主键, 相隔 2^32 毫秒（49.7 天）的两个时间戳是同一行。
//! * 2147483648（2^31）与 -2147483648 是同一个键; 4294967295 与 -1 是同一个键。
//! * 表里没有任何超范围的行也躲不开: `WHERE id = 4294967298` 读、`UPDATE`、`DELETE` 到的是
//!   主键为 2 的那一行; `get_row(4294967296)` 给的是主键为 0 的那一行。
//!
//! 现在:
//!
//! * 写不进去: 超出范围的整数主键（不小于 2^32, 或小于 -2^31）在写任何东西之前报错 ——
//!   每一条写路径同一句话, 不留 WAL 记录, 不占主键。
//! * 范围之内的都能存、都找得到: 不小于 0 小于 2^32, 或不小于 -2^31。负数与 2^31 以上
//!   的非负数记在同一个地方, 一张表里放不下两种 —— 后来的那个被拒绝, 报错里说出它顶的是
//!   哪一行。
//! * 按主键找一行, 取出来的那一行的主键必须就是这个值: 不是（旧版本写进去的超范围的行,
//!   或同一个键上的另一种写法）就不算找到。
//!
//! 这里每一条（除了标了"lib 单测"的）都先在未修改的 0.18.7 上复现。

use motedb::types::Value;
use motedb::{Database, StreamingQueryResult};
use tempfile::TempDir;

const FOUR_GIG: i64 = 1 << 32;
const TWO_GIG: i64 = 1 << 31;

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn said(db: &Database, sql: &str) -> String {
    match db.execute(sql) {
        Ok(_) => "Ok".to_string(),
        Err(e) => e.to_string(),
    }
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn ints(db: &Database, sql: &str) -> Vec<i64> {
    rows(db, sql)
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{sql}: {other:?}"),
        })
        .collect()
}

/// 被拒绝的那一句话: 点名表、值, 说得出来是范围的事。
fn assert_out_of_range<T>(result: Result<T, motedb::MoteDBError>, what: &str, key: i64) {
    let err = match result {
        Err(e) => e.to_string(),
        Ok(_) => panic!("{what}: key {key} was accepted"),
    };
    for part in ["table '", &key.to_string(), "32 bits"] {
        assert!(err.contains(part), "{what}: {part:?}: {err}");
    }
}

fn table(db: &Database, auto_increment: bool) {
    exec(
        db,
        &format!(
            "CREATE TABLE t (id INT PRIMARY KEY{}, v INT)",
            if auto_increment {
                " AUTO_INCREMENT"
            } else {
                ""
            }
        ),
    );
}

/// `t` 里十行: id = 0..10, v = id × 10。
fn ten_rows(db: &Database) {
    table(db, false);
    for i in 0..10 {
        exec(db, &format!("INSERT INTO t VALUES ({i}, {})", i * 10));
    }
}

fn all_rows(db: &Database) -> Vec<(i64, i64)> {
    rows(db, "SELECT id, v FROM t ORDER BY id")
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Integer(i), Value::Integer(v)) => (*i, *v),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// 2^32 与 0 不再是同一行: 4294967296 写不进去, 报错说得出来为什么; 0 照常写得进去、找得到。
///
/// 0.18.7: 第一条 INSERT 成功; 第二条报 "Duplicate primary key Integer(0)"; `WHERE id = 0`
/// 返回 `[[4294967296, 1]]`。
#[test]
fn a_key_at_4294967296_is_refused_and_the_key_0_stays_free() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    table(&db, false);
    assert_out_of_range(
        db.execute(&format!("INSERT INTO t VALUES ({FOUR_GIG}, 1)")),
        "INSERT",
        FOUR_GIG,
    );
    assert!(all_rows(&db).is_empty());
    exec(&db, "INSERT INTO t VALUES (0, 2)");
    assert_eq!(all_rows(&db), vec![(0, 2)]);
    assert_eq!(ints(&db, "SELECT id FROM t WHERE id = 0"), vec![0]);
    assert_eq!(ints(&db, "SELECT COUNT(*) FROM t"), vec![1]);

    // 时间戳当主键: 微秒的根本存不进去; 毫秒的存得下, 相隔 2^32 毫秒（49.7 天）的另一个不行。
    let us = 1_700_000_000_000_000i64;
    assert_out_of_range(
        db.execute(&format!("INSERT INTO t VALUES ({us}, 3)")),
        "INSERT",
        us,
    );
    let ms = 1_700_000_000i64;
    exec(&db, &format!("INSERT INTO t VALUES ({ms}, 3)"));
    assert_out_of_range(
        db.execute(&format!("INSERT INTO t VALUES ({}, 4)", ms + FOUR_GIG)),
        "INSERT",
        ms + FOUR_GIG,
    );
    assert_eq!(ints(&db, "SELECT id FROM t WHERE id = 0"), vec![0]);

    // 不留痕迹。
    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(all_rows(&db), vec![(0, 2), (ms, 3)]);
    db.close().unwrap();
}

/// 每一条写路径同一句话, 都在写任何东西之前: 多行 INSERT、`INSERT … SELECT`、
/// `INSERT OR REPLACE`、`UPDATE` 改主键、预备语句、逐条与批量的 Rust API、事务里、
/// AUTO_INCREMENT 表上显式给的主键。表里照旧, 重开之后照旧。
#[test]
fn every_write_path_refuses_a_key_beyond_32_bits_before_writing_anything() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    table(&db, false);
    exec(&db, "INSERT INTO t VALUES (1, 10), (2, 20)");
    exec(&db, "CREATE TABLE src (n INT)");
    exec(&db, "INSERT INTO src VALUES (7)");
    let big = FOUR_GIG + 7;
    let before = vec![(1, 10), (2, 20)];

    assert_out_of_range(
        db.execute(&format!("INSERT INTO t VALUES (3, 30), ({big}, 99)")),
        "multi-row INSERT",
        big,
    );
    assert_out_of_range(
        db.execute(&format!("INSERT INTO t SELECT n + {FOUR_GIG}, 99 FROM src")),
        "INSERT … SELECT",
        big,
    );
    assert_out_of_range(
        db.execute(&format!("INSERT OR REPLACE INTO t VALUES ({big}, 99)")),
        "INSERT OR REPLACE",
        big,
    );
    assert_out_of_range(
        db.execute(&format!("INSERT OR IGNORE INTO t VALUES ({big}, 99)")),
        "INSERT OR IGNORE",
        big,
    );
    assert_out_of_range(
        db.execute(&format!("UPDATE t SET id = {big} WHERE id = 1")),
        "UPDATE … SET id",
        big,
    );
    assert_out_of_range(
        db.execute_prepared(
            "INSERT INTO t VALUES (?, ?)",
            vec![Value::Integer(big), Value::Integer(99)],
        ),
        "execute_prepared",
        big,
    );
    assert_out_of_range(
        db.insert_row("t", vec![Value::Integer(big), Value::Integer(99)]),
        "insert_row",
        big,
    );
    let err = match db.insert_rows(
        "t",
        vec![
            vec![Value::Integer(3), Value::Integer(30)],
            vec![Value::Integer(big), Value::Integer(99)],
        ],
    ) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("insert_rows: key {big} was accepted"),
    };
    assert!(
        err.contains(&big.to_string()) && err.contains("32 bits"),
        "{err}"
    );
    let err = match db.update_row("t", 1, vec![Value::Integer(big), Value::Integer(99)]) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("update_row: key {big} was accepted"),
    };
    assert!(
        err.contains(&big.to_string()) && err.contains("32 bits"),
        "{err}"
    );
    let txn = db.begin_transaction().unwrap();
    let err = match db.insert_row_with_txn("t", txn, vec![Value::Integer(big), Value::Integer(99)])
    {
        Err(e) => e.to_string(),
        Ok(_) => panic!("insert_row_with_txn: key {big} was accepted"),
    };
    assert!(
        err.contains(&big.to_string()) && err.contains("32 bits"),
        "{err}"
    );
    let err = match db.execute(&format!("INSERT INTO t VALUES ({big}, 99)")) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("INSERT inside a transaction: key {big} was accepted"),
    };
    assert!(
        err.contains(&big.to_string()) && err.contains("32 bits"),
        "{err}"
    );
    db.commit_transaction(txn).unwrap();
    assert_eq!(all_rows(&db), before);

    // AUTO_INCREMENT 表上显式给的主键。
    exec(
        &db,
        "CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
    );
    assert_out_of_range(
        db.execute(&format!("INSERT INTO g VALUES ({big}, 1)")),
        "INSERT with an explicit id",
        big,
    );
    assert_eq!(ints(&db, "SELECT COUNT(*) FROM g"), vec![0]);

    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(all_rows(&db), before);
    // 被拒绝的那些没有占住键: 3 现在写得进去。
    exec(&db, "INSERT INTO t VALUES (3, 30)");
    assert_eq!(all_rows(&db), vec![(1, 10), (2, 20), (3, 30)]);
    db.close().unwrap();
}

/// 表里没有一行主键超范围, 一个超范围的字面量也读、改、删不到低 32 位相同的那一行。
///
/// 0.18.7: `WHERE id = 4294967296` 返回主键为 0 的那一行; `UPDATE … WHERE id = 4294967296`
/// 改了它; `DELETE … WHERE id = 4294967298` 删了主键为 2 的那一行; `get_row(4294967296)`
/// 给了主键为 0 的那一行。
#[test]
fn a_lookup_for_a_key_beyond_32_bits_does_not_find_the_row_with_the_same_low_bits() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    ten_rows(&db);
    db.checkpoint().unwrap();
    let whole: Vec<i64> = (0..10).collect();

    assert!(rows(&db, &format!("SELECT id, v FROM t WHERE id = {FOUR_GIG}")).is_empty());
    assert!(rows(&db, &format!("SELECT v FROM t WHERE id = {}", FOUR_GIG + 4)).is_empty());
    assert!(rows(
        &db,
        &format!("SELECT id FROM t WHERE id = {FOUR_GIG} AND v > 0")
    )
    .is_empty());
    assert!(rows(&db, &format!("SELECT id FROM t WHERE id = {}", -FOUR_GIG)).is_empty());
    let got = match db.execute_prepared(
        "SELECT id, v FROM t WHERE id = ?",
        vec![Value::Integer(FOUR_GIG + 4)],
    ) {
        Ok(StreamingQueryResult::SelectReady { rows, .. }) => rows,
        Ok(_) => panic!("expected rows"),
        Err(e) => panic!("{e}"),
    };
    assert!(got.is_empty(), "{got:?}");
    assert!(db.get_row("t", FOUR_GIG as u64).unwrap().is_none());
    assert!(db.get_row("t", (FOUR_GIG + 4) as u64).unwrap().is_none());
    assert!(db.get_row_map("t", FOUR_GIG as u64).unwrap().is_none());
    assert_eq!(ints(&db, "SELECT id FROM t WHERE id = 4"), vec![4]);

    // 改、删: 一行不动。
    exec(&db, &format!("UPDATE t SET v = 99 WHERE id = {FOUR_GIG}"));
    exec(&db, &format!("DELETE FROM t WHERE id = {}", FOUR_GIG + 2));
    exec(
        &db,
        &format!("UPDATE t SET v = 99 WHERE id = {} AND v > 0", FOUR_GIG + 3),
    );
    db.execute_prepared(
        "UPDATE t SET v = 99 WHERE id = ?",
        vec![Value::Integer(FOUR_GIG + 5)],
    )
    .unwrap();
    db.execute_prepared(
        "DELETE FROM t WHERE id = ?",
        vec![Value::Integer(FOUR_GIG + 6)],
    )
    .unwrap();
    db.execute_prepared_many(
        "DELETE FROM t WHERE id = ?",
        vec![
            vec![Value::Integer(FOUR_GIG + 7)],
            vec![Value::Integer(FOUR_GIG + 8)],
        ],
    )
    .unwrap();
    // The row-id API: a key the table cannot store is not a row.
    assert!(db.delete_row("t", FOUR_GIG as u64).is_err());
    assert!(db
        .update_row(
            "t",
            FOUR_GIG as u64,
            vec![Value::Integer(FOUR_GIG), Value::Integer(1)]
        )
        .is_err());
    assert_eq!(
        all_rows(&db),
        (0i64..10).map(|i| (i, i * 10)).collect::<Vec<_>>()
    );
    assert_eq!(ints(&db, "SELECT id FROM t ORDER BY id"), whole);

    db.close().unwrap();
}

/// 范围之内的都能存、都找得到 —— 4294967295、2147483647、-2147483648。负数与 2^31 以上的
/// 非负数记在同一处: 一张表里放不下 -1 和 4294967295, 后来的那个被拒绝, 报错说出它顶的是
/// 哪一行; 按其中一个找, 找到的是主键正是它的那一行, 不是同一个键上的另一种写法。
///
/// 0.18.7: `WHERE id = -1` 返回主键为 4294967295 的那一行; `WHERE id = 2147483648` 返回
/// 主键为 -2147483648 的那一行; `DELETE … WHERE id = -1` 删掉了主键为 4294967295 的那一行。
#[test]
fn every_key_inside_32_bits_is_stored_and_found_as_itself() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    table(&db, false);
    let keys = [0i64, 2147483647, 4294967295, -2147483648, -5];
    for (i, k) in keys.iter().enumerate() {
        exec(
            &db,
            &format!("INSERT INTO t VALUES ({k}, {})", (i + 1) * 10),
        );
    }
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(
            rows(&db, &format!("SELECT id, v FROM t WHERE id = {k}")),
            vec![vec![
                Value::Integer(*k),
                Value::Integer(((i + 1) * 10) as i64)
            ]],
            "id = {k}"
        );
        assert!(
            db.get_row("t", *k as u64).unwrap().is_some(),
            "get_row({k})"
        );
    }
    assert_eq!(ints(&db, "SELECT COUNT(*) FROM t"), vec![5]);

    // 同一个键上的另一种写法。
    let err = said(&db, "INSERT INTO t VALUES (-1, 60)");
    assert!(err.contains("-1") && err.contains("4294967295"), "{err}");
    let err = said(&db, "INSERT INTO t VALUES (2147483648, 60)");
    assert!(
        err.contains("2147483648") && err.contains("-2147483648"),
        "{err}"
    );
    assert!(rows(&db, "SELECT id FROM t WHERE id = -1").is_empty());
    assert!(rows(&db, "SELECT v FROM t WHERE id = 2147483648").is_empty());
    assert!(rows(&db, "SELECT id FROM t WHERE id = -1 AND v > 0").is_empty());
    exec(&db, "DELETE FROM t WHERE id = -1");
    exec(&db, "UPDATE t SET v = 99 WHERE id = 2147483648");
    assert_eq!(ints(&db, "SELECT v FROM t WHERE id = 4294967295"), vec![30]);
    assert_eq!(
        ints(&db, "SELECT v FROM t WHERE id = -2147483648"),
        vec![40]
    );
    assert_eq!(ints(&db, "SELECT COUNT(*) FROM t"), vec![5]);

    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = Database::open(root).unwrap();
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(
            rows(&db, &format!("SELECT id, v FROM t WHERE id = {k}")),
            vec![vec![
                Value::Integer(*k),
                Value::Integer(((i + 1) * 10) as i64)
            ]],
            "after reopen, id = {k}"
        );
    }
    assert!(rows(&db, "SELECT id FROM t WHERE id = -1").is_empty());
    db.close().unwrap();
}

/// 负数那一头: -2147483649 与 -1 是同一个键（0.18.7 上后插的那个报 "Duplicate primary
/// key"）; 现在写不进去。
#[test]
fn a_negative_key_below_minus_2147483648_is_refused() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    table(&db, false);
    exec(&db, "INSERT INTO t VALUES (-1, 1)");
    assert_out_of_range(
        db.execute("INSERT INTO t VALUES (-2147483649, 2)"),
        "INSERT",
        -2147483649,
    );
    assert_out_of_range(
        db.execute(&format!("INSERT INTO t VALUES ({}), (5, 5)", -(1i64 << 62))),
        "INSERT",
        -(1i64 << 62),
    );
    assert_eq!(all_rows(&db), vec![(-1, 1)]);
    db.close().unwrap();
}

/// AUTO_INCREMENT 的计数器到 2^31: 之后的行照常（不小于 2^31 的非负数存得下）; 到 2^32:
/// 报错, 不再往下发。0.18.7 的溢出保护在 i64::MAX - 1000, 而 2^32 之后发出去的号与
/// 2^32 之前的行是同一个键。
#[test]
fn auto_increment_stops_at_4294967296() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    exec(
        &db,
        "CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
    );
    exec(
        &db,
        &format!("ALTER TABLE g AUTO_INCREMENT = {}", FOUR_GIG - 1),
    );
    exec(&db, "INSERT INTO g (v) VALUES (1)");
    assert_eq!(ints(&db, "SELECT id FROM g"), vec![FOUR_GIG - 1]);
    let err = said(&db, "INSERT INTO g (v) VALUES (2)");
    assert!(
        err.contains("4294967296") && err.contains("32 bits"),
        "{err}"
    );
    assert_eq!(ints(&db, "SELECT COUNT(*) FROM g"), vec![1]);
    // 2^31: 非负数存得下。
    exec(
        &db,
        "CREATE TABLE h (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
    );
    exec(&db, &format!("ALTER TABLE h AUTO_INCREMENT = {TWO_GIG}"));
    exec(&db, "INSERT INTO h (v) VALUES (1)");
    exec(&db, "INSERT INTO h (v) VALUES (2)");
    assert_eq!(
        ints(&db, "SELECT id FROM h ORDER BY id"),
        vec![TWO_GIG, TWO_GIG + 1]
    );
    db.close().unwrap();
}

/// 事务里还没提交的行守同一个范围: write_set 里的一行被 UPDATE 改到范围之外 —— 语句报错。
///
/// 0.18.7: 语句成功; COMMIT 之后这一行落回旧键, 带着超范围的号。
#[test]
fn a_row_that_is_not_committed_yet_is_held_to_the_same_keys() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(
        &db,
        "CREATE TABLE g (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
    );
    for v in 0..3 {
        exec(&db, &format!("INSERT INTO g (v) VALUES ({v})"));
    }
    exec(&db, "BEGIN");
    exec(&db, "INSERT INTO g (v) VALUES (50)");
    assert_out_of_range(
        db.execute(&format!("UPDATE g SET id = {FOUR_GIG} WHERE v = 50")),
        "UPDATE",
        FOUR_GIG,
    );
    exec(&db, "ROLLBACK");
    assert_eq!(ints(&db, "SELECT id FROM g ORDER BY id"), vec![1, 2, 3]);
    exec(&db, "INSERT INTO g VALUES (0, 9)");
    assert_eq!(ints(&db, "SELECT id FROM g ORDER BY id"), vec![0, 1, 2, 3]);
    db.close().unwrap();
}
