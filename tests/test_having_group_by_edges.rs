//! 🔴 0.18.9 regression — HAVING, ORDER BY and output names around GROUP BY
//! and the implicit aggregation, found by a differential probe against
//! SQLite (aggregates / GROUP BY / HAVING shapes).
//!
//! Faults of 0.18.8:
//!
//! * HAVING names a GROUP BY key that is not an output column — an
//!   expression key (`… GROUP BY ABS(h) HAVING ABS(h) >= 0`) or a key column
//!   the SELECT list does not carry (`SELECT MIN(h) … GROUP BY g HAVING g <=
//!   10`): the name was looked up among the output names alone, not found,
//!   and every group was taken for "does not pass". The answer was no row.
//! * The implicit aggregation of an empty input skipped HAVING: `SELECT
//!   COUNT(*) FROM a JOIN b … WHERE <nothing matches> HAVING COUNT(*) > 0`
//!   came back with one row. The same statement with an ORDER BY came back
//!   with no row at all — the single row was zipped with the (empty) source
//!   rows.
//! * `ORDER BY <aggregate>` over a JOIN without GROUP BY, naming an
//!   aggregate the SELECT list does not carry, failed with "Aggregate
//!   function COUNT not yet implemented".
//! * A grouped result with no group had no column at all.
//! * Two output columns under one name (`SELECT COUNT(*) AS c, SUM(h) AS c …
//!   HAVING …`) read both from the second one; a name that matched two
//!   output columns in ORDER BY / HAVING took the last one.
//! * `SELECT COUNT(*) AS c FROM a, b` (and `CROSS JOIN`) was named
//!   `COUNT(*)`; an aliased key column of a grouped JOIN (`SELECT a.f AS c0,
//!   SUM(a.h) … GROUP BY a.f`) was named by the column.
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, MoteDBError, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, g INT, h INT, s TEXT, f FLOAT, n INT)")
        .unwrap();
    db.execute(
        "INSERT INTO t1 VALUES (1,1,10,'apple',0.5,3),(2,1,20,'banana',1.5,NULL),\
         (3,2,NULL,NULL,2.5,4),(4,NULL,40,'apple',NULL,5),(5,2,50,'Cherry',3.5,6),\
         (6,3,60,'date',4.5,NULL),(7,NULL,NULL,NULL,5.5,7),(8,2,80,'apple',6.5,8),\
         (9,1,90,'fig',NULL,9),(10,3,100,NULL,7.5,10),(11,4,5,'kiwi',-1.5,-2),\
         (12,NULL,0,'',0.0,0)",
    )
    .unwrap();
    db.execute("CREATE TABLE t2 (k INT, g INT, v INT, w INT)")
        .unwrap();
    db.execute(
        "INSERT INTO t2 VALUES (1,1,100,1),(2,1,200,2),(3,2,300,NULL),(4,2,400,4),\
         (5,NULL,500,5),(6,3,600,6),(7,2,700,7),(8,5,800,8)",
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

fn run(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { columns, rows } = result else {
        panic!("{sql}: no rows");
    };
    let rows: Vec<Vec<String>> = rows.iter().map(|r| r.iter().map(fmt).collect()).collect();
    (columns, rows)
}

/// The rows of a statement without an `ORDER BY`, as a set.
fn rows_set(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let (_, mut rows) = run(db, sql);
    rows.sort();
    rows
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    run(db, sql).1
}

fn cols(db: &Database, sql: &str) -> Vec<String> {
    run(db, sql).0
}

fn no_rows(db: &Database, sql: &str) {
    let rows = rows(db, sql);
    assert!(rows.is_empty(), "{sql}: {rows:?}");
}

#[test]
fn having_on_a_group_key_expression() {
    let (_dir, db) = setup();
    // the general path: the key is an expression
    assert_eq!(
        rows_set(
            &db,
            "SELECT ABS(h), COUNT(*) FROM t1 GROUP BY ABS(h) HAVING ABS(h) >= 0"
        ),
        [
            ["0", "1"],
            ["10", "1"],
            ["100", "1"],
            ["20", "1"],
            ["40", "1"],
            ["5", "1"],
            ["50", "1"],
            ["60", "1"],
            ["80", "1"],
            ["90", "1"]
        ]
    );
    assert_eq!(
        rows_set(
            &db,
            "SELECT h + 1, COUNT(*) FROM t1 GROUP BY h + 1 HAVING h + 1 <= 3"
        ),
        [["1", "1"]]
    );
    // a key the SELECT list does not carry
    assert_eq!(
        rows_set(
            &db,
            "SELECT COUNT(*) FROM t1 GROUP BY g % 2 HAVING g % 2 = 0"
        ),
        [["4"]]
    );
    // over a JOIN
    assert_eq!(
        rows_set(
            &db,
            "SELECT t1.h + 2, COUNT(*) FROM t1 JOIN t2 ON t1.g = t2.g \
             GROUP BY t1.h + 2 HAVING t1.h + 2 >= 80"
        ),
        [["102", "1"], ["82", "3"], ["92", "2"]]
    );
}

#[test]
fn having_on_a_key_column_the_select_list_does_not_carry() {
    let (_dir, db) = setup();
    // the positional path: plain keys, the key is not an output column
    assert_eq!(
        rows_set(&db, "SELECT MIN(h) FROM t1 GROUP BY g HAVING g <= 10"),
        [["10"], ["5"], ["50"], ["60"]]
    );
    assert_eq!(
        rows_set(&db, "SELECT MIN(h) FROM t1 GROUP BY g HAVING g IS NOT NULL"),
        [["10"], ["5"], ["50"], ["60"]]
    );
    assert_eq!(
        rows_set(
            &db,
            "SELECT MAX(f) FROM t1 GROUP BY h, n + 0 HAVING h < 5.5"
        ),
        [["-1.5"], ["0.0"]]
    );
    assert_eq!(
        rows_set(
            &db,
            "SELECT MIN(h) FROM t1 JOIN t2 ON t1.g = t2.g GROUP BY t1.h HAVING t1.h >= 50"
        ),
        [["100"], ["50"], ["60"], ["80"], ["90"]]
    );
    // the key is an output column under another name: `x` is the alias, `g`
    // the column — both name the group's key
    assert_eq!(
        rows_set(
            &db,
            "SELECT g AS x, COUNT(*) FROM t1 GROUP BY g HAVING x = 1"
        ),
        [["1", "3"]]
    );
}

#[test]
fn having_without_group_by_over_an_empty_input() {
    let (_dir, db) = setup();
    // one implicit group over no row: the condition decides, as over rows
    no_rows(
        &db,
        "SELECT COUNT(*) FROM t1 JOIN t2 ON t1.g = t2.g WHERE t1.s = 'kiwi' \
         HAVING AVG(t2.v) <> 24",
    );
    no_rows(
        &db,
        "SELECT COUNT(*) FROM t1 JOIN t2 ON t1.g = t2.g WHERE t1.s = 'kiwi' \
         HAVING COUNT(*) > 0",
    );
    no_rows(
        &db,
        "SELECT SUM(t2.w), COUNT(*) FROM t1 JOIN t2 ON t1.g = t2.g \
         WHERE t1.s = 'kiwi' HAVING MAX(t1.f) < 8.0",
    );
    // a condition that holds on the empty group keeps the row
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM t1, t2 WHERE t1.s = 'kiwi' AND t2.w = 99 \
             HAVING COUNT(*) = 0"
        ),
        [["0"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM t1 JOIN t2 ON t1.g = t2.g WHERE t1.s = 'kiwi' \
             HAVING SUM(t2.w) IS NULL"
        ),
        [["0"]]
    );
    // a single table, for contrast
    no_rows(
        &db,
        "SELECT COUNT(*) FROM t1 WHERE s = 'nope' HAVING AVG(f) <> 24",
    );
}

#[test]
fn the_one_row_of_an_empty_aggregation_survives_the_order_by() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT MIN(t1.s) FROM t1 JOIN t2 ON t1.g = t2.g WHERE t2.v BETWEEN 39 AND 99 \
             ORDER BY MIN(t2.v)"
        ),
        [["NULL"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM t1 JOIN t2 ON t1.g = t2.g WHERE t1.s = 'kiwi' \
             ORDER BY COUNT(*)"
        ),
        [["0"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*), SUM(t1.f) FROM t1 JOIN t2 ON t1.g = t2.g \
             WHERE t1.s = 'kiwi' ORDER BY MAX(t1.h) DESC LIMIT 1"
        ),
        [["0", "NULL"]]
    );
}

#[test]
fn order_by_an_aggregate_the_select_list_does_not_carry_over_a_join() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT SUM(t2.w) FROM t1 JOIN t2 ON t1.g = t2.g ORDER BY COUNT(*) DESC"
        ),
        [["54"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT MIN(t1.h) FROM t1 LEFT JOIN t2 ON t1.g = t2.g ORDER BY SUM(t2.v)"
        ),
        [["0"]]
    );
    // an expression over aggregates
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM t1 JOIN t2 ON t1.g = t2.g \
             ORDER BY SUM(t2.v) / COUNT(*)"
        ),
        [["17"]]
    );
    // a single table, for contrast
    assert_eq!(
        rows(&db, "SELECT SUM(w) FROM t2 ORDER BY COUNT(v) DESC"),
        [["33"]]
    );
}

#[test]
fn an_empty_grouped_result_keeps_its_columns() {
    let (_dir, db) = setup();
    assert_eq!(
        cols(
            &db,
            "SELECT COUNT(h) FROM t1 WHERE s = 'nope' GROUP BY ABS(f), f"
        ),
        ["COUNT(h)"]
    );
    assert_eq!(
        cols(
            &db,
            "SELECT ABS(h), COUNT(*) FROM t1 GROUP BY ABS(h) HAVING ABS(h) < 0"
        ),
        ["ABS(h)", "COUNT(*)"]
    );
    no_rows(
        &db,
        "SELECT ABS(h), COUNT(*) FROM t1 GROUP BY ABS(h) HAVING ABS(h) < 0",
    );
    assert_eq!(
        cols(
            &db,
            "SELECT t1.h + 2, COUNT(*) AS n FROM t1 JOIN t2 ON t1.g = t2.g \
             WHERE t1.s = 'kiwi' GROUP BY t1.h + 2 ORDER BY 1"
        ),
        ["t1.h + 2", "n"]
    );
}

#[test]
fn two_output_columns_under_one_name() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) AS c, MIN(s), SUM(h) AS c FROM t1 \
             HAVING SUM(DISTINCT h) <> 0 ORDER BY 2 DESC"
        ),
        [["12", "", "455"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) AS c, SUM(h) AS c FROM t1 ORDER BY 1 DESC"
        ),
        [["12", "455"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT g AS a, SUM(h) AS a FROM t1 GROUP BY g ORDER BY a"
        ),
        [
            ["NULL", "40"],
            ["1", "120"],
            ["2", "130"],
            ["3", "160"],
            ["4", "5"]
        ]
    );
    // a name two output columns share is the first of them
    assert_eq!(
        rows(&db, "SELECT g AS a, h AS a FROM t1 GROUP BY g ORDER BY a"),
        [
            ["NULL", "40"],
            ["1", "10"],
            ["2", "NULL"],
            ["3", "60"],
            ["4", "5"]
        ]
    );
    no_rows(
        &db,
        "SELECT g AS a, SUM(h) AS a FROM t1 GROUP BY g HAVING a > 100",
    );
}

#[test]
fn the_alias_of_count_star_over_a_cross_join() {
    let (_dir, db) = setup();
    let (columns, rows) = run(&db, "SELECT COUNT(*) AS c FROM t1, t2");
    assert_eq!(columns, ["c"]);
    assert_eq!(rows, [["96"]]);
    let (columns, rows) = run(
        &db,
        "SELECT COUNT(*) AS c FROM t1 CROSS JOIN t2 WHERE t1.s = 'nope'",
    );
    assert_eq!(columns, ["c"]);
    assert_eq!(rows, [["0"]]);
    assert_eq!(cols(&db, "SELECT COUNT(*) FROM t1, t2"), ["COUNT(*)"]);
}

#[test]
fn an_aliased_group_key_over_a_join_keeps_its_alias() {
    let (_dir, db) = setup();
    let (columns, rows) = run(
        &db,
        "SELECT t1.f AS c0, SUM(t1.h) AS c26 FROM t1 JOIN t2 ON t1.g = t2.g \
         GROUP BY t1.f ORDER BY 1",
    );
    assert_eq!(columns, ["c0", "c26"]);
    assert_eq!(rows[0], ["NULL", "180"]);
    assert_eq!(rows.len(), 8);
    assert_eq!(
        cols(
            &db,
            "SELECT t1.h AS c82, COUNT(*) FROM t1 JOIN t2 ON t1.g = t2.g \
             WHERE t1.s = 'apple' GROUP BY t1.h"
        ),
        ["c82", "COUNT(*)"]
    );
    assert_eq!(
        cols(
            &db,
            "SELECT t2.g AS k, COUNT(*) FROM t1 JOIN t2 ON t1.g = t2.g GROUP BY t2.g"
        ),
        ["k", "COUNT(*)"]
    );
}

#[test]
fn an_error_in_having_is_the_statement_s() {
    let (_dir, db) = setup();
    // a HAVING expression that cannot be evaluated fails the statement
    // instead of dropping every group without a word
    let e = match db.execute("SELECT g, COUNT(*) FROM t1 GROUP BY g HAVING nosuch > 1") {
        Ok(_) => panic!("a column that does not exist was accepted"),
        Err(e) => e,
    };
    assert!(matches!(e, MoteDBError::ColumnNotFound(_)), "{e}");
}
