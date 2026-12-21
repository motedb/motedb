//! 主键不是整数列的表: 键在重开之后照旧约束; 时间戳、日期主键的表装得下不止一行。
//!
//! 0.18.7 及以前:
//!
//! * 这样的表没有主键列上的列索引 —— 而每一条拒绝重复键的路径在主键缓存未命中时问的都是它
//!   （`query_by_column`）, 没有索引就什么都不问。缓存每次 `open()` 之后是空的、还有上限: 重开
//!   之后单行 INSERT、多行 INSERT、`insert_rows`、UPDATE、事务里的 INSERT 都接受已经在表里的
//!   键, 一个键两行;
//! * 主键缓存的键把 TIMESTAMP / DATE 都当成 `Null`: 时间戳、日期主键的表第二行被当成第一行的
//!   重复, 拒绝。
//!
//! 现在 CREATE TABLE 给这样的表建主键列上的列索引, `open()` 给旧表补上; 缓存未命中就问它。
//! 这里每一条（除了标了"守着"的）都先在未修改的 0.18.7 上复现。

use motedb::types::{Timestamp, Value};
use motedb::Database;
use tempfile::TempDir;

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Whether `sql` was refused as a duplicate primary key (either spelling —
/// the single-row and the batch paths differ in case).
fn is_dup(err: &str) -> bool {
    err.to_lowercase().contains("duplicate primary key")
}

fn said(db: &Database, sql: &str) -> String {
    match db.execute(sql) {
        Ok(_) => "Ok".to_string(),
        Err(e) => e.to_string(),
    }
}

/// A key column of each type an integer is not, and two values for it.
fn kinds() -> Vec<(&'static str, Value, Value)> {
    vec![
        ("TEXT", Value::Text("a".into()), Value::Text("b".into())),
        ("FLOAT", Value::Float(1.5), Value::Float(2.5)),
        (
            "TIMESTAMP",
            Value::Timestamp(Timestamp::from_micros(1_700_000_000_000_000)),
            Value::Timestamp(Timestamp::from_micros(1_700_000_000_000_001)),
        ),
        (
            "DATE",
            Value::Date(motedb::types::Date::from_days(19723)),
            Value::Date(motedb::types::Date::from_days(19724)),
        ),
    ]
}

fn literal(v: &Value) -> String {
    match v {
        Value::Text(s) => format!("'{s}'"),
        Value::Float(f) => format!("{f}"),
        Value::Timestamp(t) => t.as_micros().to_string(),
        Value::Date(d) => format!("'{}'", ymd(d.days())),
        other => panic!("{other:?}"),
    }
}

/// The SQL literal of a date: `YYYY-MM-DD` (days since the epoch, proleptic
/// Gregorian).
fn ymd(days: i32) -> String {
    let z = days as i64 + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

/// `t (k <type> PRIMARY KEY, v INT)` with the rows `(a, 1)`, `(b, 2)`, closed.
fn two_rows(dir: &std::path::Path, ty: &str, a: &Value, b: &Value) {
    let db = Database::create(dir).unwrap();
    exec(&db, &format!("CREATE TABLE t (k {ty} PRIMARY KEY, v INT)"));
    exec(&db, &format!("INSERT INTO t VALUES ({}, 1)", literal(a)));
    exec(&db, &format!("INSERT INTO t VALUES ({}, 2)", literal(b)));
    db.checkpoint().unwrap();
    db.close().unwrap();
}

/// `(k, v)` of every row.
fn rows(db: &Database) -> Vec<(Value, i64)> {
    let mut r: Vec<(Value, i64)> = db
        .query("SELECT k, v FROM t")
        .unwrap()
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (k, Value::Integer(v)) => (k.clone(), *v),
            other => panic!("{other:?}"),
        })
        .collect();
    r.sort_by_key(|(k, _)| format!("{k:?}"));
    r
}

fn expected(a: &Value, b: &Value) -> Vec<(Value, i64)> {
    let mut r = vec![(a.clone(), 1), (b.clone(), 2)];
    r.sort_by_key(|(k, _)| format!("{k:?}"));
    r
}

fn count(db: &Database) -> i64 {
    match &db.query("SELECT COUNT(*) FROM t").unwrap()[0][0] {
        Value::Integer(n) => *n,
        other => panic!("{other:?}"),
    }
}

/// Three values of the key's type after both `a` and `b` — none of a kind the
/// test inserts elsewhere; for TEXT the three letters after the later one.
fn next_values(a: &Value, b: &Value) -> (Value, Value, Value) {
    match (a, b) {
        (Value::Text(x), Value::Text(y)) => {
            let later = x
                .as_str()
                .chars()
                .next()
                .unwrap()
                .max(y.as_str().chars().next().unwrap());
            let at = |i: u32| Value::Text(((later as u32 + i) as u8 as char).to_string().into());
            (at(1), at(2), at(3))
        }
        (Value::Float(x), Value::Float(y)) => {
            let later = x.max(*y);
            (
                Value::Float(later + 1.0),
                Value::Float(later + 2.0),
                Value::Float(later + 3.0),
            )
        }
        (Value::Timestamp(ts), Value::Timestamp(other)) => {
            let later = ts.as_micros().max(other.as_micros());
            (
                Value::Timestamp(Timestamp::from_micros(later + 10)),
                Value::Timestamp(Timestamp::from_micros(later + 11)),
                Value::Timestamp(Timestamp::from_micros(later + 12)),
            )
        }
        (Value::Date(x), Value::Date(y)) => {
            let later = x.days().max(y.days());
            (
                Value::Date(motedb::types::Date::from_days(later + 10)),
                Value::Date(motedb::types::Date::from_days(later + 11)),
                Value::Date(motedb::types::Date::from_days(later + 12)),
            )
        }
        other => panic!("{other:?}"),
    }
}

/// 重开之后, 每一条写路径都拒绝已经在表里的键 —— 表里不留副本。
///
/// 0.18.7: 每一条都报成功, 一个键两行。
#[test]
fn a_key_in_use_is_refused_after_a_reopen() {
    for (ty, a, b) in kinds() {
        let dir = TempDir::new().unwrap();
        two_rows(dir.path(), ty, &a, &b);
        let db = Database::open(dir.path()).unwrap();
        assert_eq!(rows(&db), expected(&a, &b), "{ty}");
        let (c, d, e) = next_values(&a, &b);

        let err = said(&db, &format!("INSERT INTO t VALUES ({}, 9)", literal(&a)));
        assert!(is_dup(&err), "{ty}: {err}");

        // A multi-row statement: one key in use, the whole statement writes nothing.
        let err = said(
            &db,
            &format!(
                "INSERT INTO t VALUES ({}, 3), ({}, 9)",
                literal(&c),
                literal(&b)
            ),
        );
        assert!(
            err.to_lowercase().contains("duplicate primary key"),
            "{ty}: {err}"
        );

        let err = db
            .insert_rows(
                "t",
                vec![
                    vec![c.clone(), Value::Integer(3)],
                    vec![a.clone(), Value::Integer(9)],
                ],
            )
            .map_err(|e| e.to_string());
        assert!(is_dup(&err.unwrap_err()), "{ty}");

        let err = said(&db, "UPDATE t SET v = 9 WHERE v = 1");
        assert_eq!(err, "Ok", "{ty}");
        let err = said(
            &db,
            &format!("UPDATE t SET k = {} WHERE v = 9", literal(&b)),
        );
        assert!(is_dup(&err), "{ty}: {err}");

        exec(&db, "BEGIN");
        let err = said(&db, &format!("INSERT INTO t VALUES ({}, 7)", literal(&a)));
        assert!(is_dup(&err), "{ty}: {err}");
        exec(&db, "ROLLBACK");

        assert_eq!(rows(&db), vec![(a.clone(), 9), (b.clone(), 2)], "{ty}");
        assert_eq!(count(&db), 2, "{ty}");
        // A key no row has goes in, by every path.
        exec(&db, &format!("INSERT INTO t VALUES ({}, 3)", literal(&c)));
        exec(
            &db,
            &format!(
                "INSERT INTO t VALUES ({}, 4), ({}, 5)",
                literal(&d),
                literal(&e)
            ),
        );
        let err = db
            .insert_rows("t", vec![vec![a.clone(), Value::Integer(6)]])
            .map_err(|e| e.to_string())
            .unwrap_err();
        assert!(is_dup(&err), "{ty}");
        let (f, _, _) = next_values(&e, &b);
        assert_eq!(
            db.insert_rows("t", vec![vec![f.clone(), Value::Integer(6)]])
                .unwrap(),
            1,
            "{ty}"
        );
        assert_eq!(count(&db), 6, "{ty}");
        db.close().unwrap();
    }
}

/// 守着: 重开之后 OR IGNORE 跳过在用的键, OR REPLACE 和 ON CONFLICT DO UPDATE 找到旧行。
/// 0.18.7 也找得到 —— 每一行都把整张表扫一遍; 现在走键列上的索引。
#[test]
fn or_ignore_and_the_upserts_see_the_rows_of_the_last_session() {
    let (ty, a, b) = kinds().remove(0);
    let dir = TempDir::new().unwrap();
    two_rows(dir.path(), ty, &a, &b);
    let db = Database::open(dir.path()).unwrap();
    let (c, _, _) = next_values(&a, &b);

    exec(
        &db,
        &format!(
            "INSERT OR IGNORE INTO t VALUES ({}, 9), ({}, 3)",
            literal(&a),
            literal(&c)
        ),
    );
    assert_eq!(
        rows(&db),
        vec![(a.clone(), 1), (b.clone(), 2), (c.clone(), 3)]
    );
    exec(
        &db,
        &format!("INSERT OR REPLACE INTO t VALUES ({}, 11)", literal(&a)),
    );
    assert_eq!(
        rows(&db),
        vec![(a.clone(), 11), (b.clone(), 2), (c.clone(), 3)]
    );
    exec(
        &db,
        &format!(
            "INSERT INTO t VALUES ({}, 22) ON CONFLICT (k) DO UPDATE SET v = 22",
            literal(&b)
        ),
    );
    assert_eq!(
        rows(&db),
        vec![(a.clone(), 11), (b.clone(), 22), (c.clone(), 3)]
    );
    assert_eq!(count(&db), 3);
    db.close().unwrap();
}

/// 重开之后按键找一行: 找到的是那一行, 只有一行 —— 时间戳主键按微秒查也一样（0.18.7: 空的,
/// 而且这样的表装不下第二行）。
#[test]
fn a_key_is_found_by_a_lookup_after_a_reopen() {
    for (ty, a, b) in kinds() {
        let dir = TempDir::new().unwrap();
        two_rows(dir.path(), ty, &a, &b);
        let db = Database::open(dir.path()).unwrap();
        let found = db
            .query(&format!("SELECT v FROM t WHERE k = {}", literal(&b)))
            .unwrap();
        assert_eq!(found, vec![vec![Value::Integer(2)]], "{ty}");
        let missing = db
            .query(&format!(
                "SELECT v FROM t WHERE k = {}",
                literal(&next_values(&a, &b).0)
            ))
            .unwrap();
        assert!(missing.is_empty(), "{ty}: {missing:?}");
        db.close().unwrap();
    }
}

/// 时间戳、日期主键的表装得下不止一行; 同一个键第二次仍然被拒绝。
///
/// 0.18.7: 第二行被拒绝 —— "Duplicate primary key"。
#[test]
fn a_table_with_a_timestamp_or_a_date_key_holds_more_than_one_row() {
    for (ty, a, b) in kinds().into_iter().skip(2) {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        exec(&db, &format!("CREATE TABLE t (k {ty} PRIMARY KEY, v INT)"));
        exec(&db, &format!("INSERT INTO t VALUES ({}, 1)", literal(&a)));
        exec(&db, &format!("INSERT INTO t VALUES ({}, 2)", literal(&b)));
        let err = said(&db, &format!("INSERT INTO t VALUES ({}, 3)", literal(&b)));
        assert!(is_dup(&err), "{ty}: {err}");
        assert_eq!(rows(&db), expected(&a, &b), "{ty}");
        db.close().unwrap();
    }
}

/// 主键列上的索引: SHOW INDEXES 列得出; 键自己的那一个删不掉; 用户在键列上另建的删掉之后,
/// 键自己的那一个补上。
#[test]
fn the_keys_index_is_listed_and_stays() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(&db, "CREATE TABLE t (k TEXT PRIMARY KEY, v INT)");
    exec(&db, "INSERT INTO t VALUES ('a', 1)");
    let listed = |db: &Database| -> Vec<String> {
        db.query("SHOW INDEXES FROM t")
            .unwrap()
            .iter()
            .map(|r| match &r[1] {
                Value::Text(name) => name.as_str().to_string(),
                other => panic!("{other:?}"),
            })
            .collect()
    };
    assert_eq!(listed(&db), vec!["t.k".to_string()]);
    let err = said(&db, "DROP INDEX \"t.k\"");
    assert!(err.contains("PRIMARY KEY"), "{err}");
    assert_eq!(listed(&db), vec!["t.k".to_string()]);

    exec(&db, "CREATE INDEX k2 ON t(k)");
    let mut both = listed(&db);
    both.sort();
    assert_eq!(both, vec!["k2".to_string(), "t.k".to_string()]);
    exec(&db, "DROP INDEX k2");
    assert_eq!(listed(&db), vec!["t.k".to_string()]);
    // Still the key's index: a duplicate is refused without a reopen in between.
    exec(&db, "INSERT INTO t VALUES ('b', 2)");
    let err = said(&db, "INSERT INTO t VALUES ('a', 9)");
    assert!(is_dup(&err), "{err}");
    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(listed(&db), vec!["t.k".to_string()]);
    db.close().unwrap();
}

/// 守着: 整数主键的表不建这个索引 —— 行就存在键下。
#[test]
fn a_table_keyed_by_an_integer_needs_no_index() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(&db, "CREATE TABLE i (id INT PRIMARY KEY, v INT)");
    exec(
        &db,
        "CREATE TABLE a (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
    );
    exec(&db, "CREATE TABLE n (v INT)");
    assert!(db.query("SHOW INDEXES FROM i").unwrap().is_empty());
    assert!(db.query("SHOW INDEXES FROM a").unwrap().is_empty());
    assert!(db.query("SHOW INDEXES FROM n").unwrap().is_empty());
    db.close().unwrap();
}
