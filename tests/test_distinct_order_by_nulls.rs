//! 🔴 0.18.9 regression — `SELECT DISTINCT … ORDER BY <expression> NULLS
//! FIRST / LAST`: the rows came out unsorted.
//!
//! An explicit `NULLS FIRST` / `LAST` takes the sort that works on the output
//! columns. With DISTINCT, 0.18.8 handed no sort key to it: an ORDER BY
//! expression that is one of the SELECT list's own expressions went by
//! `expr_0` in the output (not found by name, nothing to evaluate either),
//! and an expression over a column the list does not carry was not carried
//! as a hidden column at all. Every key was NULL on every row and the rows
//! kept the order of the scan — with `LIMIT` / `OFFSET` then cutting the
//! wrong ones.
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, g INT, h INT, s TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO t1 VALUES (1,1,10,'apple'),(2,1,20,'banana'),(3,2,NULL,NULL),\
         (4,NULL,40,'apple'),(5,2,50,'Cherry'),(6,3,60,'date'),(7,NULL,NULL,NULL),\
         (8,2,80,'apple'),(9,1,90,'fig'),(10,3,100,NULL),(11,4,5,'kiwi'),(12,NULL,0,'')",
    )
    .unwrap();
    (dir, db)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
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

/// The rows of a statement whose order leaves ties, as a set.
fn rows_set(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let mut rows = rows(db, sql);
    rows.sort();
    rows
}

/// `(g % 3, id)` of the table, ordered by `g % 3` with the NULLs last, then `id`.
const BY_G_MOD: [[&str; 2]; 12] = [
    ["0", "6"],
    ["0", "10"],
    ["1", "1"],
    ["1", "2"],
    ["1", "9"],
    ["1", "11"],
    ["2", "3"],
    ["2", "5"],
    ["2", "8"],
    ["NULL", "4"],
    ["NULL", "7"],
    ["NULL", "12"],
];

#[test]
fn an_order_by_expression_that_is_a_select_item() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT g % 3, id FROM t1 ORDER BY g % 3 NULLS LAST, id"
        ),
        BY_G_MOD
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT g % 3 AS k, id FROM t1 ORDER BY g % 3 NULLS LAST, id"
        ),
        BY_G_MOD
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT id, g % 3 FROM t1 ORDER BY g % 3 DESC NULLS FIRST, id"
        ),
        [
            ["4", "NULL"],
            ["7", "NULL"],
            ["12", "NULL"],
            ["3", "2"],
            ["5", "2"],
            ["8", "2"],
            ["1", "1"],
            ["2", "1"],
            ["9", "1"],
            ["11", "1"],
            ["6", "0"],
            ["10", "0"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT ABS(h), id FROM t1 ORDER BY ABS(h) NULLS LAST, id"
        ),
        [
            ["0", "12"],
            ["5", "11"],
            ["10", "1"],
            ["20", "2"],
            ["40", "4"],
            ["50", "5"],
            ["60", "6"],
            ["80", "8"],
            ["90", "9"],
            ["100", "10"],
            ["NULL", "3"],
            ["NULL", "7"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT UPPER(s), id FROM t1 ORDER BY UPPER(s) NULLS LAST, id"
        ),
        [
            ["", "12"],
            ["APPLE", "1"],
            ["APPLE", "4"],
            ["APPLE", "8"],
            ["BANANA", "2"],
            ["CHERRY", "5"],
            ["DATE", "6"],
            ["FIG", "9"],
            ["KIWI", "11"],
            ["NULL", "3"],
            ["NULL", "7"],
            ["NULL", "10"]
        ]
    );
    // a WHERE keeps the order
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT g % 3, id FROM t1 WHERE g IS NOT NULL \
             ORDER BY g % 3 NULLS FIRST, id"
        ),
        [
            ["0", "6"],
            ["0", "10"],
            ["1", "1"],
            ["1", "2"],
            ["1", "9"],
            ["1", "11"],
            ["2", "3"],
            ["2", "5"],
            ["2", "8"]
        ]
    );
}

#[test]
fn an_order_by_expression_over_a_column_the_list_does_not_carry() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT g % 3, id FROM t1 ORDER BY g % 3 + 0 NULLS LAST, id"
        ),
        BY_G_MOD
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT id FROM t1 ORDER BY g % 3 NULLS LAST, id"
        ),
        [
            ["6"],
            ["10"],
            ["1"],
            ["2"],
            ["9"],
            ["11"],
            ["3"],
            ["5"],
            ["8"],
            ["4"],
            ["7"],
            ["12"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT id FROM t1 ORDER BY h DESC NULLS LAST LIMIT 3"
        ),
        [["10"], ["9"], ["8"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT id FROM t1 ORDER BY h DESC NULLS FIRST LIMIT 3"
        ),
        [["3"], ["7"], ["10"]]
    );
}

#[test]
fn the_duplicates_are_dropped_after_the_sort() {
    let (_dir, db) = setup();
    // `g` alone tells the groups apart: one row per value of `g`
    assert_eq!(
        rows_set(
            &db,
            "SELECT DISTINCT g, g % 3 FROM t1 ORDER BY g % 3 NULLS LAST"
        ),
        [
            ["1", "1"],
            ["2", "2"],
            ["3", "0"],
            ["4", "1"],
            ["NULL", "NULL"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT g, g % 3, id FROM t1 ORDER BY g % 3 NULLS LAST, id"
        ),
        [
            ["3", "0", "6"],
            ["3", "0", "10"],
            ["1", "1", "1"],
            ["1", "1", "2"],
            ["1", "1", "9"],
            ["4", "1", "11"],
            ["2", "2", "3"],
            ["2", "2", "5"],
            ["2", "2", "8"],
            ["NULL", "NULL", "4"],
            ["NULL", "NULL", "7"],
            ["NULL", "NULL", "12"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT h, s, id FROM t1 ORDER BY s DESC NULLS FIRST, id LIMIT 4"
        ),
        [
            ["NULL", "NULL", "3"],
            ["NULL", "NULL", "7"],
            ["100", "NULL", "10"],
            ["5", "kiwi", "11"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT s FROM t1 ORDER BY s NULLS LAST LIMIT 2 OFFSET 1"
        ),
        [["Cherry"], ["apple"]]
    );
    assert_eq!(
        rows(&db, "SELECT DISTINCT s FROM t1 ORDER BY s NULLS LAST"),
        [
            [""],
            ["Cherry"],
            ["apple"],
            ["banana"],
            ["date"],
            ["fig"],
            ["kiwi"],
            ["NULL"]
        ]
    );
}

#[test]
fn without_distinct_the_order_by_unchanged() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT g % 3, id FROM t1 ORDER BY g % 3 NULLS LAST, id"
        ),
        BY_G_MOD
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM t1 ORDER BY g % 3 NULLS LAST, id LIMIT 2 OFFSET 2"
        ),
        [["1"], ["2"]]
    );
}
