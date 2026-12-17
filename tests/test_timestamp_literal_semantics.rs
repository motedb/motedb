//! TIMESTAMP 列的字符串字面量: 写进去的是什么, 读出来就是什么; 不是时间戳的文本报错。
//!
//! 0.18.6 及以前, TIMESTAMP 列对任何文本都放行, 而写盘层只会按它认得的形式解析 ——
//! `'…Z'`、带 `+08:00` 偏移的、乃至 `'not a timestamp'`, 一律存成 micros = 0
//! (1970-01-01), 不报错; `2024-02-30` 存成 3 月 1 日, `25:00` 溢出到第二天。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

const SAME_INSTANT: [&str; 10] = [
    "'2026-01-01T00:00:05Z'",
    "'2026-01-01 00:00:05'",
    "'2026-01-01T00:00:05'",
    "'2026-01-01 00:00:05+00:00'",
    "'2026-01-01T00:00:05-00:00'",
    "'2026-01-01 08:00:05+08:00'",
    "'2026-01-01T08:00:05+08'",
    "'2025-12-31T19:00:05-05:00'",
    "'1767225605000000'",
    "1767225605000000",
];
const EXPECTED_MICROS: i64 = 1_767_225_605_000_000;

const NOT_TIMESTAMPS: [&str; 16] = [
    "'not a timestamp'",
    "'2024-02-30'",
    "'2024-02-30 10:00:00'",
    "'2023-02-29'",
    "'2024-13-01'",
    "'2024-01-00'",
    "'2024-01-15 25:00:00'",
    "'2024-01-15 10:60'",
    "'2024-01-15 10:30:60'",
    "'2024-01-15 10:30:00 GMT'",
    "'2024-01-15T10:30:00Zulu'",
    "'2024-01-15T10:30:00+25:00'",
    "'2024-01-15T10:30:00.'",
    "'2024-01-15 10'",
    "'2024-01-15-07'",
    "'15 March 2024'",
];

fn ts_of(db: &Database, id: i64) -> Value {
    db.query(&format!("SELECT ts FROM t WHERE id = {id}"))
        .unwrap()
        .remove(0)[0]
        .clone()
}

fn micros(v: &Value) -> i64 {
    match v {
        Value::Timestamp(t) => t.as_micros(),
        other => panic!("not a timestamp: {other:?}"),
    }
}

fn count(db: &Database) -> i64 {
    match db.query("SELECT COUNT(*) FROM t").unwrap().remove(0)[0].clone() {
        Value::Integer(n) => n,
        other => panic!("{other:?}"),
    }
}

/// Every accepted spelling is the same instant, before and after a
/// checkpoint and a reopen; a WHERE literal in any of them finds them all.
#[test]
fn every_accepted_spelling_is_the_same_instant() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("t.mote");
    let db = Database::create(&root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP)")
        .unwrap();

    let ids: Vec<i64> = (0..).take(SAME_INSTANT.len()).collect();
    for (id, literal) in ids.iter().zip(SAME_INSTANT) {
        db.execute(&format!("INSERT INTO t (id, ts) VALUES ({id}, {literal})"))
            .unwrap_or_else(|e| panic!("{literal}: {e}"));
        assert_eq!(micros(&ts_of(&db, *id)), EXPECTED_MICROS, "{literal}");
    }
    // Column-list order, explicit column names and UPDATE all take the same literals.
    db.execute("INSERT INTO t (ts, id) VALUES ('2026-01-01T00:00:05Z', 100)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (101, '2026-01-01 08:00:05+08:00')")
        .unwrap();
    db.execute("INSERT INTO t VALUES (102, NULL)").unwrap();
    db.execute("UPDATE t SET ts = '2025-12-31 19:00:05-05:00' WHERE id = 102")
        .unwrap();

    let expect_all = |db: &Database, when: &str| {
        let n = db
            .query("SELECT COUNT(*) FROM t WHERE ts = '2026-01-01T00:00:05Z'")
            .unwrap()[0][0]
            .clone();
        assert_eq!(n, Value::Integer(13), "{when}");
        let n = db
            .query("SELECT COUNT(*) FROM t WHERE ts = '2026-01-01 08:00:05+08:00'")
            .unwrap()[0][0]
            .clone();
        assert_eq!(n, Value::Integer(13), "{when}");
        let n = db
            .query("SELECT COUNT(*) FROM t WHERE ts > '2026-01-01T00:00:04Z' AND ts < '2026-01-01T00:00:06Z'")
            .unwrap()[0][0]
            .clone();
        assert_eq!(n, Value::Integer(13), "{when}");
        // Nothing lands on the epoch any more.
        let n = db
            .query("SELECT COUNT(*) FROM t WHERE ts = '1970-01-01 00:00:00'")
            .unwrap()[0][0]
            .clone();
        assert_eq!(n, Value::Integer(0), "{when}");
    };
    expect_all(&db, "before checkpoint");

    db.checkpoint().unwrap();
    for (id, literal) in ids.iter().zip(SAME_INSTANT) {
        assert_eq!(
            micros(&ts_of(&db, *id)),
            EXPECTED_MICROS,
            "after checkpoint {literal}"
        );
    }
    expect_all(&db, "after checkpoint");

    db.close().unwrap();
    let db = Database::open(&root).unwrap();
    for (id, literal) in ids.iter().zip(SAME_INSTANT) {
        assert_eq!(
            micros(&ts_of(&db, *id)),
            EXPECTED_MICROS,
            "after reopen {literal}"
        );
    }
    expect_all(&db, "after reopen");
    let _ = db.close();
}

/// Text that is not a timestamp is refused at the door — by INSERT, by the
/// Rust API, and by UPDATE — and the table is left exactly as it was.
#[test]
fn text_that_is_not_a_timestamp_is_refused() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("t.mote");
    let db = Database::create(&root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, '2026-01-01 00:00:05')")
        .unwrap();

    for (i, literal) in NOT_TIMESTAMPS.iter().enumerate() {
        let id = 10 + i as i64;
        let err = db
            .execute(&format!("INSERT INTO t (id, ts) VALUES ({id}, {literal})"))
            .err()
            .unwrap_or_else(|| panic!("{literal} must not be stored"));
        let msg = err.to_string();
        assert!(msg.contains("ts"), "{literal}: {msg}");
        assert!(msg.contains("Timestamp"), "{literal}: {msg}");

        let err = db
            .execute(&format!("INSERT INTO t VALUES ({id}, {literal})"))
            .err()
            .unwrap_or_else(|| panic!("schema order: {literal} must not be stored"));
        assert!(err.to_string().contains("ts"), "{literal}: {err}");

        let err = db
            .insert_row(
                "t",
                vec![
                    Value::Integer(id),
                    Value::Text(literal.trim_matches('\'').into()),
                ],
            )
            .err()
            .unwrap_or_else(|| panic!("rust api: {literal} must not be stored"));
        assert!(err.to_string().contains("ts"), "{literal}: {err}");

        let err = db
            .execute(&format!("UPDATE t SET ts = {literal} WHERE id = 1"))
            .err()
            .unwrap_or_else(|| panic!("update: {literal} must not be stored"));
        assert!(err.to_string().contains("ts"), "{literal}: {err}");
        assert_eq!(micros(&ts_of(&db, 1)), 1_767_225_605_000_000, "{literal}");
    }
    assert_eq!(count(&db), 1);

    // A whole batch is refused for one bad value; nothing of it is stored.
    let rows: Vec<Vec<Value>> = (100..104)
        .map(|id| {
            let ts = if id == 102 {
                Value::Text("not a timestamp".into())
            } else {
                Value::Text("2026-01-01T00:00:05Z".into())
            };
            vec![Value::Integer(id), ts]
        })
        .collect();
    assert!(db.insert_rows("t", rows).is_err());
    assert_eq!(count(&db), 1);
    assert!(db
        .execute("INSERT INTO t VALUES (200, '2026-01-01'), (201, 'oops')")
        .is_err());
    assert_eq!(count(&db), 1);

    // What does get stored is stored right.
    db.execute("INSERT INTO t VALUES (300, '2024-01-15 10:30:00.5')")
        .unwrap();
    assert_eq!(micros(&ts_of(&db, 300)), 1_705_314_600_500_000);
    db.close().unwrap();
    let db = Database::open(&root).unwrap();
    assert_eq!(count(&db), 2);
    assert_eq!(micros(&ts_of(&db, 300)), 1_705_314_600_500_000);
    let _ = db.close();
}

/// DATE columns keep rejecting what they always rejected, and still take
/// `YYYY-MM-DD`.
#[test]
fn date_columns_are_unchanged() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, d DATE)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, '2024-2-9')").unwrap();
    db.execute("INSERT INTO t VALUES (2, '2024-02-09')")
        .unwrap();
    db.execute("INSERT INTO t VALUES (3, '2024-02-29')")
        .unwrap();
    for bad in ["'2023-02-29'", "'15 March 2024'", "'2024-03-15-07'"] {
        assert!(
            db.execute(&format!("INSERT INTO t VALUES (9, {bad})"))
                .is_err(),
            "{bad}"
        );
    }
    let rows: Vec<String> = db
        .query("SELECT d FROM t ORDER BY id")
        .unwrap()
        .iter()
        .map(|r| match &r[0] {
            Value::Date(d) => d.to_string(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(rows, ["2024-02-09", "2024-02-09", "2024-02-29"]);
    let _ = db.close();
}
