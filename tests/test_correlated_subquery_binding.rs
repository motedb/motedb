//! 🔴 0.18.9 regression — outer references of a correlated subquery that are
//! not a direct operand of a comparison, a correlated `IN (SELECT …)`, and
//! errors inside a correlated subquery.
//!
//! * The outer column was bound to the outer row only in a comparison, an
//!   arithmetic operator, a function call and `NOT`. Inside `BETWEEN`, an
//!   `IN` list, `LIKE`, `CASE`, `IS NULL` it stayed unbound and resolved to
//!   the inner table's column of the same name — `… WHERE t2.k BETWEEN
//!   t1.k - 1 AND t1.k + 1` was true for every inner row.
//! * A correlated `IN (SELECT …)` was evaluated once, as an uncorrelated
//!   subquery (a documented gap since 0.18.7): the outer column was not
//!   bound, and the inner query resolved it to its own column of that name —
//!   `id IN (SELECT id FROM n WHERE n.g = o.g AND n.v > 4)` was the same as
//!   `id IN (SELECT id FROM n WHERE n.v > 4)`.
//! * An error inside a correlated subquery — a column that does not exist, a
//!   scalar subquery with several rows — came out as NULL (SELECT list) or
//!   as "no row" (WHERE), silently.
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    for sql in [
        "CREATE TABLE t1 (id INTEGER PRIMARY KEY, k INT, v INT, p TEXT)",
        "CREATE TABLE t2 (id INTEGER PRIMARY KEY, k INT)",
        "CREATE TABLE t3 (id INTEGER PRIMARY KEY, k INT, c TEXT)",
        "CREATE TABLE t4 (id INTEGER PRIMARY KEY, s TEXT)",
        // the outer and the inner table of the `IN` tests: the same column
        // names, so an outer column that is not bound reads as the inner one
        "CREATE TABLE o (id INTEGER PRIMARY KEY, g TEXT, v INT)",
        "CREATE TABLE n (id INTEGER PRIMARY KEY, g TEXT, v INT)",
        "INSERT INTO t1 VALUES (1, 1, 0, 'p'), (2, NULL, 0, NULL), (3, 5, 0, 'x')",
        "INSERT INTO t2 VALUES (1, 1), (2, 2), (3, 3), (4, NULL), (5, 6)",
        "INSERT INTO t3 VALUES (1, 1, 'p'), (2, 1, 'q'), (3, 2, NULL)",
        "INSERT INTO t4 VALUES (1, 'p'), (2, 'pq'), (3, 'x')",
        "INSERT INTO o VALUES (1, 'a', 0), (2, 'b', 0), (3, 'c', 0), (4, NULL, 0)",
        "INSERT INTO n VALUES (1, 'a', 10), (2, 'c', 10), (3, 'b', 1), (4, 'a', NULL)",
    ] {
        db.execute(sql).unwrap();
    }
    (dir, db)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
        Value::Bool(b) => b.to_string(),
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

fn one(db: &Database, sql: &str) -> String {
    let r = rows(db, sql);
    assert_eq!(r.len(), 1, "{sql}: {r:?}");
    r[0][0].clone()
}

fn run(db: &Database, sql: &str) -> usize {
    db.execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .affected_rows()
}

#[test]
fn scalar_subquery_with_the_outer_column_in_between_in_like_case_is_null() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT id, (SELECT COUNT(*) FROM t2 WHERE t2.k BETWEEN t1.k - 1 AND t1.k + 1) AS n \
             FROM t1 ORDER BY id"
        ),
        vec![["1", "2"], ["2", "0"], ["3", "1"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, (SELECT COUNT(*) FROM t2 WHERE t2.k IN (t1.k, 2)) AS n \
             FROM t1 ORDER BY id"
        ),
        vec![["1", "2"], ["2", "1"], ["3", "1"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, (SELECT COUNT(*) FROM t2 WHERE CASE WHEN t2.k = t1.k THEN 1 ELSE 0 END = 1) AS n \
             FROM t1 ORDER BY id"
        ),
        vec![["1", "1"], ["2", "0"], ["3", "0"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, (SELECT COUNT(*) FROM t4 WHERE t4.s LIKE t1.p || '%') AS n \
             FROM t1 ORDER BY id"
        ),
        vec![["1", "2"], ["2", "0"], ["3", "1"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, (SELECT COUNT(*) FROM t2 WHERE t1.k IS NULL OR t2.k = t1.k) AS n \
             FROM t1 ORDER BY id"
        ),
        vec![["1", "1"], ["2", "5"], ["3", "0"]]
    );
    // the outer column in the SELECT list of the subquery
    assert_eq!(
        rows(
            &db,
            "SELECT id, (SELECT t1.k + t2.k FROM t2 WHERE t2.id = 1) AS n FROM t1 ORDER BY id"
        ),
        vec![["1", "2"], ["2", "NULL"], ["3", "6"]]
    );
    // negated forms
    assert_eq!(
        rows(
            &db,
            "SELECT id, (SELECT COUNT(*) FROM t2 WHERE t2.k NOT BETWEEN t1.k AND t1.k + 1) AS n \
             FROM t1 ORDER BY id"
        ),
        vec![["1", "2"], ["2", "0"], ["3", "3"]]
    );
}

#[test]
fn exists_with_the_outer_column_in_between_in_case() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM t1 WHERE EXISTS \
             (SELECT 1 FROM t2 WHERE t2.k BETWEEN t1.k - 1 AND t1.k + 1) ORDER BY id"
        ),
        vec![["1"], ["3"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM t1 WHERE NOT EXISTS \
             (SELECT 1 FROM t2 WHERE t2.k BETWEEN t1.k - 1 AND t1.k + 1) ORDER BY id"
        ),
        vec![["2"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM t1 WHERE EXISTS \
             (SELECT 1 FROM t2 WHERE t2.k IN (t1.k, t1.k + 1)) ORDER BY id"
        ),
        vec![["1"], ["3"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM t1 WHERE EXISTS \
             (SELECT 1 FROM t2 WHERE CASE WHEN t2.k = t1.k THEN 1 ELSE 0 END = 1) ORDER BY id"
        ),
        vec![["1"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM t1 WHERE EXISTS \
             (SELECT 1 FROM t4 WHERE t4.s LIKE t1.p || '%') ORDER BY id"
        ),
        vec![["1"], ["3"]]
    );
    // a derived table around it, and the condition inside an AND / OR
    assert_eq!(
        rows(
            &db,
            "SELECT q.id FROM (SELECT id, k FROM t1) q WHERE q.k IS NOT NULL AND EXISTS \
             (SELECT 1 FROM t2 WHERE t2.k BETWEEN q.k - 1 AND q.k + 1) ORDER BY q.id"
        ),
        vec![["1"], ["3"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM t1 WHERE EXISTS \
             (SELECT 1 FROM t2 WHERE t2.k IN (t1.k, 99)) OR id = 2 ORDER BY id"
        ),
        vec![["1"], ["2"]]
    );
}

/// The inner ids of the row's own group among the rows with `v > 4`: {1} for
/// the row of group `a`, nothing for the other rows — the inner rows 1 and 2
/// have `v > 4`, and row 2 belongs to group `c`, whose outer row has id 3.
/// Evaluated once, without the outer column (`n.g = n.g`), the set is {1, 2}
/// for every row of `o`.
const HIT: &str = "SELECT id FROM n WHERE n.g = o.g AND n.v > 4";

#[test]
fn a_correlated_in_subquery_is_evaluated_per_outer_row() {
    let (_d, db) = setup();
    let sql = |what: &str| format!("SELECT id FROM o WHERE id {what} ({HIT}) ORDER BY id");
    assert_eq!(rows(&db, &sql("IN")), vec![["1"]]);
    // for every other row the set is empty, and NOT IN an empty set is true
    assert_eq!(rows(&db, &sql("NOT IN")), vec![["2"], ["3"], ["4"]]);
    // no inner row has v > 100
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM o WHERE id IN \
             (SELECT id FROM n WHERE n.g = o.g AND n.v > 100) ORDER BY id"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM o WHERE id NOT IN \
             (SELECT id FROM n WHERE n.g = o.g AND n.v > 100) ORDER BY id"
        ),
        vec![["1"], ["2"], ["3"], ["4"]]
    );
    // a NULL in the set: NOT IN gives no row for that row. Row 1 sees
    // {10, NULL}, rows 2 and 3 a set without NULL, row 4 an empty set
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM o WHERE v NOT IN (SELECT n.v FROM n WHERE n.g = o.g) ORDER BY id"
        ),
        vec![["2"], ["3"], ["4"]]
    );
    // next to another condition
    let none = Vec::<Vec<String>>::new();
    assert_eq!(
        rows(
            &db,
            &format!("SELECT id FROM o WHERE id > 1 AND id IN ({HIT}) ORDER BY id")
        ),
        none
    );
    assert_eq!(
        rows(
            &db,
            &format!("SELECT id FROM o WHERE id > 1 OR id IN ({HIT}) ORDER BY id")
        ),
        vec![["1"], ["2"], ["3"], ["4"]]
    );
    // in the SELECT list
    assert_eq!(
        rows(
            &db,
            &format!("SELECT id, id IN ({HIT}) AS hit FROM o ORDER BY id")
        ),
        vec![
            ["1", "true"],
            ["2", "false"],
            ["3", "false"],
            ["4", "false"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            &format!("SELECT id, id NOT IN ({HIT}) AS miss FROM o ORDER BY id")
        ),
        vec![["1", "false"], ["2", "true"], ["3", "true"], ["4", "true"]]
    );
    // a NULL operand over a set that holds NULL is NULL, over any other set
    // false
    assert_eq!(
        rows(
            &db,
            "SELECT id, v IN (SELECT n.v FROM n WHERE n.g = o.g) AS hit FROM o ORDER BY id"
        ),
        vec![
            ["1", "NULL"],
            ["2", "false"],
            ["3", "false"],
            ["4", "false"]
        ]
    );
    // an aggregate, a GROUP BY, a derived table, a join
    assert_eq!(
        rows(&db, &format!("SELECT COUNT(*) FROM o WHERE id IN ({HIT})")),
        vec![["1"]]
    );
    assert_eq!(
        rows(
            &db,
            &format!("SELECT g, COUNT(*) FROM o WHERE id IN ({HIT}) GROUP BY g ORDER BY g")
        ),
        vec![["a", "1"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT q.id FROM (SELECT id, g FROM o) q WHERE q.id IN \
             (SELECT id FROM n WHERE n.g = q.g AND n.v > 4) ORDER BY q.id"
        ),
        vec![["1"]]
    );
    assert_eq!(
        rows(
            &db,
            &format!(
                "SELECT o.id, m.id FROM o JOIN n AS m ON m.v = 10 \
                 WHERE o.id IN ({HIT}) ORDER BY 1, 2"
            )
        ),
        vec![["1", "1"], ["1", "2"]]
    );
    // inside a transaction the same
    db.execute("BEGIN").unwrap();
    assert_eq!(rows(&db, &sql("IN")), vec![["1"]]);
    assert_eq!(rows(&db, &sql("NOT IN")), vec![["2"], ["3"], ["4"]]);
    db.execute("ROLLBACK").unwrap();
}

#[test]
fn a_correlated_in_subquery_in_update_and_delete() {
    let (_d, db) = setup();
    let sql = |what: &str| format!("UPDATE o SET v = 1 WHERE id {what} ({HIT})");
    assert_eq!(run(&db, &sql("IN")), 1);
    assert_eq!(
        rows(&db, "SELECT id, v FROM o ORDER BY id"),
        vec![["1", "1"], ["2", "0"], ["3", "0"], ["4", "0"]]
    );
    assert_eq!(run(&db, "UPDATE o SET v = 0"), 4);
    assert_eq!(run(&db, &sql("NOT IN")), 3);
    assert_eq!(
        rows(&db, "SELECT id, v FROM o ORDER BY id"),
        vec![["1", "0"], ["2", "1"], ["3", "1"], ["4", "1"]]
    );
    // row 1 sees {10, NULL} — unknown, not updated. Row 2's set is {1}, its
    // own value: not updated either. Rows 3 ({10}) and 4 (empty) are
    assert_eq!(
        run(
            &db,
            "UPDATE o SET v = 9 WHERE v NOT IN (SELECT n.v FROM n WHERE n.g = o.g)"
        ),
        2
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM o ORDER BY id"),
        vec![["1", "0"], ["2", "1"], ["3", "9"], ["4", "9"]]
    );
    assert_eq!(run(&db, "UPDATE o SET v = 0"), 4);
    assert_eq!(
        run(&db, &format!("DELETE FROM o WHERE id NOT IN ({HIT})")),
        3
    );
    assert_eq!(rows(&db, "SELECT id FROM o ORDER BY id"), vec![["1"]]);
    db.execute("DELETE FROM o").unwrap();
    db.execute("INSERT INTO o VALUES (1, 'a', 0), (2, 'b', 0), (3, 'c', 0), (4, NULL, 0)")
        .unwrap();
    // the inner ids of the row's own group: {1, 4}, {3}, {2}, {}
    assert_eq!(
        run(
            &db,
            "DELETE FROM o WHERE id IN (SELECT id FROM n WHERE n.g = o.g)"
        ),
        1
    );
    assert_eq!(
        rows(&db, "SELECT id FROM o ORDER BY id"),
        vec![["2"], ["3"], ["4"]]
    );
    // inside a transaction, undone by a ROLLBACK
    db.execute("BEGIN").unwrap();
    assert_eq!(
        run(
            &db,
            "DELETE FROM o WHERE id IN (SELECT id FROM n WHERE n.g = o.g)"
        ),
        0
    );
    assert_eq!(
        run(&db, &format!("DELETE FROM o WHERE id NOT IN ({HIT})")),
        3
    );
    db.execute("ROLLBACK").unwrap();
    assert_eq!(
        rows(&db, "SELECT id FROM o ORDER BY id"),
        vec![["2"], ["3"], ["4"]]
    );
}

#[test]
fn an_error_inside_a_correlated_subquery_is_an_error() {
    let (_d, db) = setup();
    for sql in [
        "SELECT id, (SELECT COUNT(*) FROM t2 WHERE t2.k = nosuch) FROM t1 ORDER BY id",
        "SELECT id, (SELECT COUNT(*) FROM t2 WHERE t2.k BETWEEN nosuch - 1 AND nosuch + 1) FROM t1 ORDER BY id",
        "SELECT id FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.k = nosuch) ORDER BY id",
        "SELECT id FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.k BETWEEN nosuch AND 3) ORDER BY id",
        "SELECT id FROM t1 WHERE k IN (SELECT t2.k FROM t2 WHERE t2.k = nosuch) ORDER BY id",
        "SELECT id FROM o WHERE id IN (SELECT id FROM n WHERE n.g = o.g AND nosuch = 1) ORDER BY id",
    ] {
        let err = db
            .execute(sql)
            .and_then(|r| r.materialize())
            .expect_err(sql);
        let msg = err.to_string();
        assert!(msg.contains("nosuch"), "{sql}: {msg}");
        assert!(msg.contains("not found"), "{sql}: {msg}");
    }
    // UPDATE / DELETE say the same and change nothing
    for sql in [
        "UPDATE t1 SET v = 9 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.k = nosuch)",
        "DELETE FROM t1 WHERE k IN (SELECT t2.k FROM t2 WHERE t2.k = nosuch)",
        "UPDATE o SET v = 9 WHERE id IN (SELECT id FROM n WHERE n.g = o.g AND nosuch = 1)",
    ] {
        let err = match db.execute(sql) {
            Err(e) => e,
            Ok(_) => panic!("{sql}: expected an error"),
        };
        assert!(err.to_string().contains("nosuch"), "{sql}: {err}");
    }
    assert_eq!(one(&db, "SELECT COUNT(*) FROM t1"), "3");
    assert_eq!(one(&db, "SELECT SUM(v) FROM t1"), "0");
    assert_eq!(one(&db, "SELECT SUM(v) FROM o"), "0");
}

#[test]
fn a_scalar_subquery_with_several_rows_is_an_error() {
    let (_d, db) = setup();
    // t1.k = 1 selects two rows of t3 — the uncorrelated rule applies per row:
    // "Scalar subquery returned more than one row"
    let err = db
        .execute("SELECT id, (SELECT t3.c FROM t3 WHERE t3.k = t1.k) FROM t1 ORDER BY id")
        .and_then(|r| r.materialize())
        .expect_err("several rows");
    assert!(err.to_string().contains("more than one row"), "{err}");
    // one row is a value, no row is NULL
    assert_eq!(
        rows(
            &db,
            "SELECT id, (SELECT t3.c FROM t3 WHERE t3.k = t1.k AND t3.id <> 1) AS c \
             FROM t1 ORDER BY id"
        ),
        vec![["1", "q"], ["2", "NULL"], ["3", "NULL"]]
    );
    // an aggregate never gives more than one row
    assert_eq!(
        rows(
            &db,
            "SELECT id, (SELECT MAX(t3.c) FROM t3 WHERE t3.k = t1.k) AS c FROM t1 ORDER BY id"
        ),
        vec![["1", "q"], ["2", "NULL"], ["3", "NULL"]]
    );
}

#[test]
fn a_correlated_subquery_in_the_select_list_of_a_join() {
    // 🔴 0.18.9: the SELECT list of a JOIN (and of a derived table) evaluated
    // such an item once, unbound — every row got the table-wide value (here
    // 10), also under COALESCE; and the subquery's own FROM being a JOIN made
    // it "uncorrelated" whatever it named.
    let (_d, db) = setup();
    let per_row = vec![["1", "10"], ["2", "1"], ["3", "10"]];
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, (SELECT MAX(n.v) FROM n WHERE n.g = o.g) AS m \
             FROM o JOIN t3 ON t3.id = o.id ORDER BY o.id"
        ),
        per_row
    );
    // the row of the left table without a match keeps its own value
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, (SELECT MAX(n.v) FROM n WHERE n.g = o.g) AS m \
             FROM o LEFT JOIN t3 ON t3.id = o.id + 10 ORDER BY o.id"
        ),
        vec![["1", "10"], ["2", "1"], ["3", "10"], ["4", "NULL"]]
    );
    // under a function, in an arithmetic expression, as a count
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, COALESCE((SELECT MAX(n.v) FROM n WHERE n.g = o.g), -1) AS m \
             FROM o JOIN t3 ON t3.id = o.id ORDER BY o.id"
        ),
        per_row
    );
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, o.v + (SELECT MAX(n.v) FROM n WHERE n.g = o.g) AS m \
             FROM o JOIN t3 ON t3.id = o.id ORDER BY o.id"
        ),
        per_row
    );
    assert_eq!(
        rows(
            &db,
            "SELECT t3.c, (SELECT COUNT(*) FROM n WHERE n.g = o.g) AS c \
             FROM o JOIN t3 ON t3.id = o.id ORDER BY o.id"
        ),
        vec![["p", "2"], ["q", "1"], ["NULL", "1"]]
    );
    // the outer source is a derived table
    assert_eq!(
        rows(
            &db,
            "SELECT q.id, (SELECT MAX(n.v) FROM n WHERE n.g = q.g) AS m \
             FROM (SELECT id, g FROM o) q ORDER BY q.id"
        ),
        vec![["1", "10"], ["2", "1"], ["3", "10"], ["4", "NULL"]]
    );
    // the subquery's own FROM is a JOIN: its columns are its own
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, (SELECT MAX(t3.k) FROM t3 JOIN t4 ON t4.id = t3.id WHERE t3.k = o.id) AS m \
             FROM o WHERE o.id <= 3 ORDER BY o.id"
        ),
        vec![["1", "1"], ["2", "2"], ["3", "NULL"]]
    );
    // an error inside it is the statement's
    let err = db
        .execute("SELECT o.id, (SELECT MAX(n.nosuch) FROM n WHERE n.g = o.g) FROM o JOIN t3 ON t3.id = o.id")
        .and_then(|r| r.materialize())
        .expect_err("a column that does not exist");
    assert!(err.to_string().contains("not found"), "{err}");
}
