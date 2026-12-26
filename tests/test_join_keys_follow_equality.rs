//! 🔴 0.18.8 regression — a join key follows the rule of `=`.
//!
//! Every hash join built its keys its own way, and none of the ways was the
//! one `=` goes by (`src/sql/semantics.rs`). A pair of rows whose key columns
//! `=` calls equal met on no fast path — the nested loop, which evaluates the
//! condition, was the only place they did:
//!
//! * a `BOOLEAN` column and an `INT` column: `TRUE = 1` is true, and
//!   `flags f JOIN codes c ON f.flag = c.n` had no row — inner, left, right,
//!   full, with `GROUP BY`, in a three-table chain;
//! * `-0.0` and `0.0`: equal, and never met on the two-table path (`ON a.f =
//!   b.g`, `ON a.x = b.g`, `ON a.f = b.y`);
//! * an integer above 2^53 that is exactly a float (`9007199254740994`) and
//!   that float: never met, while `9007199254740993` correctly does not meet
//!   `9007199254740992.0`;
//! * a `DATE` column and a `TIMESTAMP` column compare by the day of the
//!   timestamp; `COUNT(*)` over such a join said 0 while the same join with
//!   columns selected returned its rows.
//!
//! An `ASOF JOIN` keyed an `INT` column and a `FLOAT` one, or a `BOOLEAN` and
//! an `INT`, the same way: no row.
//!
//! * a `TEXT` column and a `TIMESTAMP` or `DATE` column: `WHERE ts =
//!   '2024-01-02'` reads the text as a timestamp, and a join on the two
//!   columns had no row.
//!
//! A `DATE` column and an `INT` column are not equal (`d = n` is false): the
//! last test keeps the join from pairing them.
//!
//! The expected values agree with SQLite on the same data where SQLite has
//! the types.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let QueryResult::Select { rows, .. } = result else {
        panic!("{sql}: no rows");
    };
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Integer(i) => i.to_string(),
                    Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
                    Value::Text(t) => t.as_str().to_string(),
                    Value::Date(d) => d.days().to_string(),
                    Value::Null => "NULL".to_string(),
                    other => panic!("{sql}: {other:?}"),
                })
                .collect()
        })
        .collect()
}

fn s(expected: &[&[&str]]) -> Vec<Vec<String>> {
    expected
        .iter()
        .map(|r| r.iter().map(|v| v.to_string()).collect())
        .collect()
}

fn db() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE flags (id INT PRIMARY KEY, flag BOOLEAN, tag INT)")
        .unwrap();
    db.execute("CREATE TABLE codes (id INT PRIMARY KEY, n INT, w INT)")
        .unwrap();
    db.execute("INSERT INTO flags VALUES (1, TRUE, 7), (2, FALSE, 8), (3, NULL, 9)")
        .unwrap();
    db.execute("INSERT INTO codes VALUES (1, 1, 70), (2, 0, 80), (3, 2, 90), (4, NULL, 40)")
        .unwrap();
    db.execute("CREATE TABLE fa (id INT PRIMARY KEY, x INT, f DOUBLE)")
        .unwrap();
    db.execute("CREATE TABLE fb (id INT PRIMARY KEY, y INT, g DOUBLE)")
        .unwrap();
    db.execute("INSERT INTO fa VALUES (1, 0, 0.0), (2, 1, -0.0), (3, 2, 5.5)")
        .unwrap();
    db.execute("INSERT INTO fb VALUES (1, 0, 0.0), (2, 1, -0.0), (3, 2, 5.5), (4, 3, -0.0)")
        .unwrap();
    db.execute("CREATE TABLE xa (id INT PRIMARY KEY, x BIGINT)")
        .unwrap();
    db.execute("CREATE TABLE xb (id INT PRIMARY KEY, f DOUBLE)")
        .unwrap();
    db.execute("INSERT INTO xa VALUES (1, 9007199254740994), (2, 9007199254740993), (3, 3)")
        .unwrap();
    db.execute("INSERT INTO xb VALUES (1, 9007199254740994.0), (2, 9007199254740992.0), (3, 3.0)")
        .unwrap();
    db.execute("CREATE TABLE da (id INT PRIMARY KEY, d DATE)")
        .unwrap();
    db.execute("CREATE TABLE tb (id INT PRIMARY KEY, ts TIMESTAMP)")
        .unwrap();
    db.execute("CREATE TABLE ib (id INT PRIMARY KEY, n INT)")
        .unwrap();
    db.execute("INSERT INTO da VALUES (1, '2024-01-01'), (2, '2024-01-02'), (3, '2024-01-03')")
        .unwrap();
    db.execute(
        "INSERT INTO tb VALUES (1, '2024-01-01 10:00:00'), (2, '2024-01-02 00:00:00'), \
         (3, '2024-01-02 23:59:59'), (4, '2024-01-05 00:00:00')",
    )
    .unwrap();
    db.execute("INSERT INTO ib VALUES (1, 19723), (2, 19724), (3, 5)")
        .unwrap();
    db.execute("CREATE TABLE ta (id INT PRIMARY KEY, s TEXT)")
        .unwrap();
    db.execute("CREATE TABLE td (id INT PRIMARY KEY, day TEXT)")
        .unwrap();
    db.execute("INSERT INTO ta VALUES (1, '2024-01-02 00:00:00'), (2, '2024-01-02'), (3, 'xx')")
        .unwrap();
    db.execute("INSERT INTO td VALUES (1, '2024-01-02'), (2, '2024-01-05'), (3, 'bad')")
        .unwrap();
    (dir, db)
}

#[test]
fn a_boolean_column_joins_the_integer_it_equals() {
    let (_d, db) = db();
    // the rule the join follows
    assert_eq!(
        rows(
            &db,
            "SELECT flag = 1, flag = 0 FROM flags WHERE id < 3 ORDER BY 1"
        ),
        s(&[&["0", "1"], &["1", "0"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT f.id, c.id FROM flags f JOIN codes c ON f.flag = c.n ORDER BY 1, 2"
        ),
        s(&[&["1", "1"], &["2", "2"]])
    );
    // the condition written for the other table first, with a WHERE
    assert_eq!(
        rows(
            &db,
            "SELECT f.id, c.id FROM flags f JOIN codes c ON c.n = f.flag ORDER BY 1, 2"
        ),
        s(&[&["1", "1"], &["2", "2"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT f.id, c.id FROM flags f JOIN codes c ON f.flag = c.n WHERE f.id < 3 \
             ORDER BY 1, 2"
        ),
        s(&[&["1", "1"], &["2", "2"]])
    );
    // the outer joins
    assert_eq!(
        rows(
            &db,
            "SELECT f.id, c.id FROM flags f LEFT JOIN codes c ON f.flag = c.n ORDER BY 1, 2"
        ),
        s(&[&["1", "1"], &["2", "2"], &["3", "NULL"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT f.id, c.id FROM flags f RIGHT JOIN codes c ON f.flag = c.n ORDER BY 1, 2"
        ),
        s(&[&["NULL", "3"], &["NULL", "4"], &["1", "1"], &["2", "2"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT f.id, c.id FROM flags f FULL JOIN codes c ON f.flag = c.n ORDER BY 1, 2"
        ),
        s(&[
            &["NULL", "3"],
            &["NULL", "4"],
            &["1", "1"],
            &["2", "2"],
            &["3", "NULL"],
        ])
    );
    // an aggregate over the join, a three-table chain
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM flags f JOIN codes c ON f.flag = c.n"
        ),
        s(&[&["2"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT f.id, COUNT(*) FROM flags f JOIN codes c ON f.flag = c.n GROUP BY f.id \
             ORDER BY 1"
        ),
        s(&[&["1", "1"], &["2", "1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT f.id, c.id, g.id FROM flags f JOIN codes c ON f.flag = c.n \
             JOIN flags g ON g.id = c.id ORDER BY 1, 2, 3"
        ),
        s(&[&["1", "1", "1"], &["2", "2", "2"]])
    );
}

#[test]
fn negative_zero_joins_zero() {
    let (_d, db) = db();
    assert_eq!(
        rows(&db, "SELECT 0 = -0.0, 0.0 = -0.0 FROM fa WHERE id = 1"),
        s(&[&["1", "1"]])
    );
    let both = s(&[
        &["1", "1"],
        &["1", "2"],
        &["1", "4"],
        &["2", "1"],
        &["2", "2"],
        &["2", "4"],
        &["3", "3"],
    ]);
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM fa a JOIN fb b ON a.f = b.g ORDER BY 1, 2"
        ),
        both.clone()
    );
    // with another condition on both sides
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM fa a JOIN fb b ON a.f = b.g AND a.id < b.id ORDER BY 1, 2"
        ),
        s(&[&["1", "2"], &["1", "4"], &["2", "4"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM fa a LEFT JOIN fb b ON a.f = b.g ORDER BY 1, 2"
        ),
        both.clone()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM fa a RIGHT JOIN fb b ON a.f = b.g ORDER BY 1, 2"
        ),
        both.clone()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM fa a FULL JOIN fb b ON a.f = b.g ORDER BY 1, 2"
        ),
        both
    );
    // an INT column against the DOUBLE one, either way round
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM fa a JOIN fb b ON a.x = b.g ORDER BY 1, 2"
        ),
        s(&[&["1", "1"], &["1", "2"], &["1", "4"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM fa a JOIN fb b ON a.f = b.y ORDER BY 1, 2"
        ),
        s(&[&["1", "1"], &["2", "1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM fa a JOIN fb b ON a.x = b.y ORDER BY 1, 2"
        ),
        s(&[&["1", "1"], &["2", "2"], &["3", "3"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM fa a LEFT JOIN fb b ON a.x = b.g ORDER BY 1, 2"
        ),
        s(&[
            &["1", "1"],
            &["1", "2"],
            &["1", "4"],
            &["2", "NULL"],
            &["3", "NULL"]
        ])
    );
    // an aggregate over the join, a three-table chain
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM fa a JOIN fb b ON a.f = b.g"),
        s(&[&["7"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.x, COUNT(*) FROM fa a JOIN fb b ON a.x = b.g GROUP BY a.x ORDER BY 1"
        ),
        s(&[&["0", "3"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM fa a JOIN fb b ON a.f = b.g \
             JOIN fa c ON c.id = b.id ORDER BY 1, 2, 3"
        ),
        // `fa` has three rows: the fourth row of `fb` has no partner here
        s(&[
            &["1", "1", "1"],
            &["1", "2", "2"],
            &["2", "1", "1"],
            &["2", "2", "2"],
            &["3", "3", "3"],
        ])
    );
}

#[test]
fn an_integer_that_is_exactly_a_float_joins_it() {
    let (_d, db) = db();
    let both = s(&[&["1", "1"], &["3", "3"]]);
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM xa a JOIN xb b ON a.x = b.f ORDER BY 1, 2"
        ),
        both.clone()
    );
    // … with another condition on both sides
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM xa a JOIN xb b ON a.x = b.f AND a.id <= b.id ORDER BY 1, 2"
        ),
        both.clone()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM xa a LEFT JOIN xb b ON a.x = b.f ORDER BY 1, 2"
        ),
        s(&[&["1", "1"], &["2", "NULL"], &["3", "3"]])
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM xa a JOIN xb b ON a.x = b.f"),
        s(&[&["2"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, COUNT(*) FROM xa a JOIN xb b ON a.x = b.f GROUP BY a.id ORDER BY 1"
        ),
        s(&[&["1", "1"], &["3", "1"]])
    );
    // the rule the join follows: `9007199254740993` is no float
    assert_eq!(
        rows(
            &db,
            "SELECT x = 9007199254740994.0, x = 9007199254740992.0 FROM xa WHERE id = 2"
        ),
        s(&[&["0", "0"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM xa WHERE x IN (SELECT f FROM xb) ORDER BY 1"
        ),
        s(&[&["1"], &["3"]])
    );
}

#[test]
fn a_date_and_a_timestamp_join_by_day_on_every_path() {
    let (_d, db) = db();
    let pairs = s(&[&["1", "1"], &["2", "2"], &["2", "3"]]);
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM da a JOIN tb b ON a.d = b.ts ORDER BY 1, 2"
        ),
        pairs.clone()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM da a LEFT JOIN tb b ON a.d = b.ts ORDER BY 1, 2"
        ),
        s(&[&["1", "1"], &["2", "2"], &["2", "3"], &["3", "NULL"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM da a JOIN tb b ON b.ts = a.d AND a.id <= b.id ORDER BY 1, 2"
        ),
        pairs.clone()
    );
    // the aggregate paths
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM da a JOIN tb b ON a.d = b.ts"),
        s(&[&["3"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, COUNT(*) FROM da a JOIN tb b ON a.d = b.ts GROUP BY a.id ORDER BY 1"
        ),
        s(&[&["1", "1"], &["2", "2"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM da a JOIN tb b ON a.d = b.ts \
             JOIN ib c ON c.id = b.id ORDER BY 1, 2, 3"
        ),
        s(&[&["1", "1", "1"], &["2", "2", "2"], &["2", "3", "3"]])
    );
}

#[test]
fn a_date_column_does_not_join_an_int_column() {
    let (_d, db) = db();
    // The rule the join follows: a DATE and an INT are not equal — unlike a
    // TIMESTAMP, which equals the integer of its microseconds. (0.18.8 keyed
    // a DATE by its days as a number for a while, and this join found the
    // rows whose number was the same.)
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM da a, ib b WHERE a.d = b.n ORDER BY 1, 2"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM da a JOIN ib b ON a.d = b.n ORDER BY 1, 2"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM da a LEFT JOIN ib b ON a.d = b.n ORDER BY 1, 2"
        ),
        s(&[&["1", "NULL"], &["2", "NULL"], &["3", "NULL"]])
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM da a JOIN ib b ON a.d = b.n"),
        s(&[&["0"]])
    );
}

#[test]
fn an_asof_join_keys_an_int_with_a_float_and_a_boolean_with_an_int() {
    let (_d, db) = db();
    db.execute("CREATE TABLE l (id INT PRIMARY KEY, k INT, ts INT)")
        .unwrap();
    db.execute("CREATE TABLE r (id INT PRIMARY KEY, k DOUBLE, ts INT, q INT)")
        .unwrap();
    db.execute("INSERT INTO l VALUES (1, 1, 100), (2, 0, 100), (3, 5, 100)")
        .unwrap();
    db.execute(
        "INSERT INTO r VALUES (1, 1.0, 50, 11), (2, 0.0, 40, 12), (3, -0.0, 60, 13), \
         (4, 9.0, 70, 14)",
    )
    .unwrap();
    // the latest row of the same key at or before the left ts: `-0.0` is the
    // key 0 too, and its ts is the later one
    assert_eq!(
        rows(
            &db,
            "SELECT l.id, r.id, r.q FROM l ASOF JOIN r ON l.k = r.k AND r.ts <= l.ts \
             ORDER BY l.id"
        ),
        s(&[&["1", "1", "11"], &["2", "3", "13"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT l.id, r.id FROM l LEFT ASOF JOIN r ON l.k = r.k AND r.ts <= l.ts \
             ORDER BY l.id"
        ),
        s(&[&["1", "1"], &["2", "3"], &["3", "NULL"]])
    );

    db.execute("CREATE TABLE lb (id INT PRIMARY KEY, k BOOLEAN, ts INT)")
        .unwrap();
    db.execute("CREATE TABLE rb (id INT PRIMARY KEY, k INT, ts INT, q INT)")
        .unwrap();
    db.execute("INSERT INTO lb VALUES (1, TRUE, 100), (2, FALSE, 100)")
        .unwrap();
    db.execute("INSERT INTO rb VALUES (1, 1, 50, 21), (2, 0, 40, 22), (3, 9, 70, 23)")
        .unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT lb.id, rb.id, rb.q FROM lb ASOF JOIN rb ON lb.k = rb.k AND rb.ts <= lb.ts \
             ORDER BY lb.id"
        ),
        s(&[&["1", "1", "21"], &["2", "2", "22"]])
    );
}

#[test]
fn a_text_column_joins_the_timestamp_or_date_it_reads_as() {
    let (_d, db) = db();
    // the rule the join follows: a text is read as a timestamp beside one
    assert_eq!(
        rows(
            &db,
            "SELECT ts = '2024-01-02', ts = '2024-01-02 00:00:00', ts = 'xx' FROM tb WHERE id = 2"
        ),
        s(&[&["1", "1", "0"]])
    );
    let pairs = s(&[&["1", "2"], &["2", "2"]]);
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM ta a JOIN tb b ON a.s = b.ts ORDER BY 1, 2"
        ),
        pairs.clone()
    );
    // the condition written for the other table first, with another condition
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM ta a JOIN tb b ON b.ts = a.s AND a.id > 1 ORDER BY 1, 2"
        ),
        s(&[&["2", "2"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM ta a LEFT JOIN tb b ON a.s = b.ts ORDER BY 1, 2"
        ),
        s(&[&["1", "2"], &["2", "2"], &["3", "NULL"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM ta a RIGHT JOIN tb b ON a.s = b.ts ORDER BY 1, 2"
        ),
        s(&[
            &["NULL", "1"],
            &["NULL", "3"],
            &["NULL", "4"],
            &["1", "2"],
            &["2", "2"],
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM ta a FULL JOIN tb b ON a.s = b.ts ORDER BY 1, 2"
        ),
        s(&[
            &["NULL", "1"],
            &["NULL", "3"],
            &["NULL", "4"],
            &["1", "2"],
            &["2", "2"],
            &["3", "NULL"],
        ])
    );
    // the aggregate paths, a three-table chain
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM ta a JOIN tb b ON a.s = b.ts"),
        s(&[&["2"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.s, COUNT(*) FROM ta a JOIN tb b ON a.s = b.ts GROUP BY a.s ORDER BY 1"
        ),
        s(&[&["2024-01-02", "1"], &["2024-01-02 00:00:00", "1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM ta a JOIN tb b ON a.s = b.ts              JOIN ib c ON c.id = b.id ORDER BY 1, 2, 3"
        ),
        s(&[&["1", "2", "2"], &["2", "2", "2"]])
    );

    // a text beside a DATE is read as a date
    assert_eq!(
        rows(
            &db,
            "SELECT d = '2024-01-02', d = 'bad' FROM da WHERE id = 2"
        ),
        s(&[&["1", "0"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, d.id FROM td t JOIN da d ON t.day = d.d ORDER BY 1, 2"
        ),
        s(&[&["1", "2"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, d.id FROM td t LEFT JOIN da d ON t.day = d.d ORDER BY 1, 2"
        ),
        s(&[&["1", "2"], &["2", "NULL"], &["3", "NULL"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, d.id FROM td t RIGHT JOIN da d ON d.d = t.day ORDER BY 1, 2"
        ),
        s(&[&["NULL", "1"], &["NULL", "3"], &["1", "2"]])
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM td t JOIN da d ON t.day = d.d"),
        s(&[&["1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT d.d, COUNT(*) FROM td t JOIN da d ON t.day = d.d GROUP BY d.d ORDER BY 1"
        ),
        s(&[&["19724", "1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, d.id, c.id FROM td t JOIN da d ON t.day = d.d              JOIN ib c ON c.n = 19724 ORDER BY 1, 2, 3"
        ),
        s(&[&["1", "2", "2"]])
    );
}
