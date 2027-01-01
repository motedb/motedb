//! 🔴 0.18.9 regression — `%` with a float operand, `REPLACE` with an empty
//! pattern, `ROUND` of a negative zero (found by a differential probe of
//! scalar expressions against SQLite).
//!
//! * `%` on a float was a type error in the row evaluator ("Modulo only
//!   works on integers") — which the positional projection paths swallowed:
//!   `SELECT f % 2` answered NULL, `SELECT ROUND(f % 2, 1)` failed, and
//!   `GROUP BY f % 2` put every row into one group. It is the remainder with
//!   the sign of the dividend now (PostgreSQL's `mod`, MySQL's `%`), and a
//!   zero divisor is `DivisionByZero` as for `/`.
//! * `REPLACE('ppl', '', 'x')` rebuilt the text with `x` between every two
//!   characters (`xpxpxlx`); PostgreSQL, MySQL and SQLite leave it as it is.
//! * `ROUND(-0.4)` was `-0.0`, printed as `-0`.
//!
//! The expected values agree with SQLite on the same data, except `%` on a
//! float (SQLite truncates both operands to integers there).

use motedb::types::Value;
use motedb::{Database, MoteDBError, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, g INT, s TEXT, f FLOAT)")
        .unwrap();
    db.execute(
        "INSERT INTO t1 VALUES (1,1,'apple',0.5),(2,1,'banana',1.5),(3,2,NULL,NULL),\
         (4,NULL,'apple',NULL),(5,2,'Cherry',3.5),(6,3,'date',4.5),(7,NULL,NULL,5.5),\
         (8,2,'apple',6.5),(9,1,'fig',NULL),(10,3,NULL,7.5),(11,4,'kiwi',-1.5),\
         (12,NULL,'',0.0)",
    )
    .unwrap();
    (dir, db)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
        Value::Float(f) => format!("{f:?}"),
        other => panic!("{other:?}"),
    }
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { rows, .. } = result else {
        panic!("{sql}: no rows");
    };
    rows.iter().map(|r| r.iter().map(fmt).collect()).collect()
}

/// The rows of a statement without an `ORDER BY`, as a set.
fn rows_set(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let mut rows = rows(db, sql);
    rows.sort();
    rows
}

#[test]
fn modulo_with_a_float_operand() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT 0.5 % 2, 7 % 3, -7 % 3, -5.5 % 2, 5.5 % -2, 7.0 % 3, 6 % 2.5 \
             FROM t1 WHERE id = 1"
        ),
        [["0.5", "1", "-1", "-1.5", "1.5", "1.0", "1.0"]]
    );
    // a FLOAT column, on the positional paths: with a WHERE and without one
    assert_eq!(
        rows(&db, "SELECT f % 2 FROM t1 WHERE id IN (1, 2, 11)"),
        [["0.5"], ["1.5"], ["-1.5"]]
    );
    assert_eq!(
        rows(&db, "SELECT f % 2 FROM t1 ORDER BY id"),
        [
            ["0.5"],
            ["1.5"],
            ["NULL"],
            ["NULL"],
            ["1.5"],
            ["0.5"],
            ["1.5"],
            ["0.5"],
            ["NULL"],
            ["1.5"],
            ["-1.5"],
            ["0.0"]
        ]
    );
    // inside a function it failed with a type error before
    assert_eq!(
        rows(&db, "SELECT ROUND(f % 2, 1) FROM t1 WHERE id IN (1, 2)"),
        [["0.5"], ["1.5"]]
    );
    // as a filter
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM t1 WHERE f % 2 = f"),
        [["4"]]
    );
    // as a GROUP BY key: one group per value, not one group
    assert_eq!(
        rows_set(&db, "SELECT f % 2, COUNT(*) FROM t1 GROUP BY f % 2"),
        [
            ["-1.5", "1"],
            ["0.0", "1"],
            ["0.5", "3"],
            ["1.5", "4"],
            ["NULL", "3"]
        ]
    );
    // NULL still propagates, integers keep the truncated remainder
    assert_eq!(
        rows(&db, "SELECT g % 2, f % 2 FROM t1 WHERE id IN (3, 4)"),
        [["0", "NULL"], ["NULL", "NULL"]]
    );
    assert_eq!(
        rows(&db, "SELECT -7 % 3, 7 % -3 FROM t1 WHERE id = 1"),
        [["-1", "1"]]
    );
}

#[test]
fn modulo_by_zero_is_an_error_for_a_float_divisor_too() {
    let (_dir, db) = setup();
    for sql in [
        "SELECT 7.0 % 0 FROM t1",
        "SELECT 7 % 0.0 FROM t1",
        "SELECT 7.0 % 0.0 FROM t1",
        "SELECT f % 0 FROM t1 WHERE id = 1",
    ] {
        let e = match db.execute(sql) {
            Ok(result) => match result.materialize() {
                Ok(_) => panic!("{sql}: no error"),
                Err(e) => e,
            },
            Err(e) => e,
        };
        assert!(matches!(e, MoteDBError::DivisionByZero), "{sql}: {e}");
    }
    // text is not a number
    let e = match db.execute("SELECT s % 2 FROM t1 WHERE id = 1") {
        Ok(_) => panic!("text: no error"),
        Err(e) => e,
    };
    assert!(matches!(e, MoteDBError::TypeError(_)), "{e}");
}

#[test]
fn replace_with_an_empty_pattern() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT REPLACE('ppl', '', 'x'), REPLACE('ppl', '', ''), REPLACE('', '', 'x'), \
             REPLACE('abc', 'b', ''), REPLACE(NULL, 'a', 'b') FROM t1 WHERE id = 1"
        ),
        [["ppl", "ppl", "", "ac", "NULL"]]
    );
    // on a column, with a WHERE and without one
    assert_eq!(
        rows(&db, "SELECT REPLACE(s, '', '-') FROM t1 WHERE id IN (1, 3)"),
        [["apple"], ["NULL"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT REPLACE(s, '', '-') FROM t1 ORDER BY id LIMIT 2"
        ),
        [["apple"], ["banana"]]
    );
    // a replacement that empties the text is not the same thing
    assert_eq!(
        rows(
            &db,
            "SELECT REPLACE('apple', 'app', '') FROM t1 WHERE id = 1"
        ),
        [["le"]]
    );
}

#[test]
fn round_never_returns_a_negative_zero() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT ROUND(-0.4), ROUND(-0.0), ROUND(-0.04, 1), ROUND(0.4), ROUND(-0.5) \
             FROM t1 WHERE id = 1"
        ),
        [["0.0", "0.0", "0.0", "0.0", "-1.0"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT CAST(ROUND(-0.4) AS TEXT), CAST(ROUND(f * 0, 1) AS TEXT) FROM t1 WHERE id = 1"
        ),
        [["0", "0"]]
    );
    assert_eq!(
        rows(&db, "SELECT ROUND(f) FROM t1 WHERE id = 11"),
        [["-2.0"]]
    );
}
