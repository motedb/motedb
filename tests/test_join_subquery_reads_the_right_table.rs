//! 🔴 0.18.9 regression — a JOIN with a subquery in its WHERE or its SELECT
//! list, and a column of the right table next to it.
//!
//! Two faults of 0.18.8, both on the paths a subquery takes a JOIN to.
//!
//! * The general path (a subquery in the WHERE) binds the outer columns of
//!   each row by position, from the schema of the joined row. The right
//!   table's columns kept the positions of their own table there — the same
//!   numbers as the left table's columns — and were read from the left
//!   table's row: `… FROM c JOIN p ON … WHERE p.g = 1 AND EXISTS (SELECT 1
//!   FROM p)` tested `c.g` (one row instead of two), `p.id IS NOT NULL`
//!   tested `c.cid` (the padded rows of a LEFT JOIN came through), and a
//!   correlated subquery of the SELECT list was given `c.g` for `p.g`.
//! * The multi-way path (three tables, or two with a `GROUP BY`) read the
//!   WHERE with the positional evaluator, which runs no subquery, and took
//!   the failure for "no row": `… JOIN … JOIN … WHERE p.g = 1 AND EXISTS
//!   (SELECT 1)` returned no row and no error.
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE c (cid INTEGER PRIMARY KEY, g INT, s TEXT, w INT)")
        .unwrap();
    db.execute(
        "INSERT INTO c VALUES (1, 1, 'a', 10), (2, 1, 'b', NULL), (3, 2, NULL, 30), \
         (4, NULL, 'a', 40), (5, 2, 'b', 50), (6, 1, 'a', 60)",
    )
    .unwrap();
    db.execute("CREATE TABLE p (id INTEGER PRIMARY KEY, g INT, t TEXT, v INT)")
        .unwrap();
    db.execute(
        "INSERT INTO p VALUES (1, 1, 'x', 100), (3, 1, 'y', 300), (4, 2, 'x', 400), \
         (5, NULL, 'z', 500), (9, 1, 'q', 900)",
    )
    .unwrap();
    db.execute("CREATE TABLE e (k INT, w INT)").unwrap();
    db.execute("INSERT INTO e VALUES (1, 70), (3, 80), (4, 90), (9, 95)")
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

/// The rows of a statement without an `ORDER BY`, as a set.
fn rows_set(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { rows, .. } = result else {
        panic!("{sql}: no rows");
    };
    let mut rows: Vec<Vec<String>> = rows.iter().map(|r| r.iter().map(fmt).collect()).collect();
    rows.sort();
    rows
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

fn set_lit(db: &Database, sql: &str, expected: &[&[&str]]) {
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect();
    let mut expected = expected;
    expected.sort();
    assert_eq!(rows_set(db, sql), expected, "{sql}");
}

fn rows_lit(db: &Database, sql: &str, expected: &[&[&str]]) {
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect();
    assert_eq!(rows(db, sql), expected, "{sql}");
}

const INNER: &str = "SELECT c.cid, p.id FROM c JOIN p ON c.cid = p.id WHERE ";
const LEFT: &str = "SELECT c.cid, p.id FROM c LEFT JOIN p ON c.cid = p.id WHERE ";
const THREE: &str =
    "SELECT c.cid, p.id, e.w FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id WHERE ";

#[test]
fn the_right_tables_columns_next_to_a_subquery_in_the_where() {
    let (_d, db) = setup();
    // an uncorrelated EXISTS: every row passes it
    set_lit(
        &db,
        &format!("{INNER}p.g = 1 AND EXISTS (SELECT 1 FROM p)"),
        &[&["1", "1"], &["3", "3"]],
    );
    set_lit(
        &db,
        &format!("{INNER}p.t LIKE 'x' AND EXISTS (SELECT 1)"),
        &[&["1", "1"], &["4", "4"]],
    );
    set_lit(
        &db,
        &format!("{INNER}(c.w IS NULL OR p.t = 'z') AND EXISTS (SELECT 1)"),
        &[&["5", "5"]],
    );
    set_lit(
        &db,
        &format!("{INNER}p.g = 1 AND c.g = 2 AND EXISTS (SELECT 1)"),
        &[&["3", "3"]],
    );
    // 0.18.8: the padded rows came through — `c.cid` was tested for NULL
    set_lit(
        &db,
        &format!("{LEFT}p.id IS NOT NULL AND EXISTS (SELECT 1)"),
        &[&["1", "1"], &["3", "3"], &["4", "4"], &["5", "5"]],
    );
    set_lit(
        &db,
        &format!("{LEFT}p.v > 350 AND EXISTS (SELECT 1)"),
        &[&["4", "4"], &["5", "5"]],
    );
    // a CASE over the right table's column
    set_lit(
        &db,
        &format!("{INNER}CASE WHEN p.g = 1 THEN 1 ELSE 0 END = 1 AND EXISTS (SELECT 1)"),
        &[&["1", "1"], &["3", "3"]],
    );
    // the same statements without the subquery: the two-table fast path
    set_lit(&db, &format!("{INNER}p.g = 1"), &[&["1", "1"], &["3", "3"]]);
    set_lit(
        &db,
        &format!("{LEFT}p.id IS NOT NULL"),
        &[&["1", "1"], &["3", "3"], &["4", "4"], &["5", "5"]],
    );
}

#[test]
fn a_correlated_subquery() {
    let (_d, db) = setup();
    // the outer column is the right table's
    set_lit(
        &db,
        &format!("{INNER}EXISTS (SELECT 1 FROM p AS q WHERE q.id = p.id AND q.t = 'x')"),
        &[&["1", "1"], &["4", "4"]],
    );
    // 0.18.8: the statement failed — "Subquery returns more than one row"
    // (`p.id` of the subquery was not bound). The row of `p` 5 is not in
    // it: its `g` is NULL.
    rows_lit(
        &db,
        &format!("{INNER}p.g = (SELECT g FROM p AS q WHERE q.id = p.id) ORDER BY c.cid"),
        &[&["1", "1"], &["3", "3"], &["4", "4"]],
    );
    rows_lit(
        &db,
        &format!("{INNER}p.v > (SELECT v FROM p AS q WHERE q.id = p.id - 1) ORDER BY c.cid"),
        &[&["4", "4"], &["5", "5"]],
    );
    // the outer column of the left table, next to one of the right
    rows_lit(
        &db,
        &format!(
            "{INNER}EXISTS (SELECT 1 FROM c AS x WHERE x.cid = c.cid AND p.t = 'x') ORDER BY c.cid"
        ),
        &[&["1", "1"], &["4", "4"]],
    );
    // an outer column in an arithmetic expression
    rows_lit(
        &db,
        &format!(
            "{INNER}p.v + p.g > 400 AND EXISTS (SELECT 1 FROM e WHERE e.k = p.id) ORDER BY c.cid"
        ),
        &[&["4", "4"]],
    );
}

#[test]
fn a_subquery_in_the_select_list() {
    let (_d, db) = setup();
    // 0.18.8: `p.g` was given `c.g` — every count was the one of `c.g`
    rows_lit(
        &db,
        "SELECT c.cid, (SELECT COUNT(*) FROM c AS x WHERE x.g = p.g) AS n \
         FROM c JOIN p ON c.cid = p.id ORDER BY c.cid",
        &[&["1", "3"], &["3", "3"], &["4", "2"], &["5", "0"]],
    );
    rows_lit(
        &db,
        "SELECT c.cid, (SELECT t FROM p AS q WHERE q.id = p.id + 4) AS t \
         FROM c JOIN p ON c.cid = p.id ORDER BY c.cid",
        &[&["1", "z"], &["3", "NULL"], &["4", "NULL"], &["5", "q"]],
    );
    // an outer column of the left table
    rows_lit(
        &db,
        "SELECT c.cid, (SELECT COUNT(*) FROM e WHERE e.k = c.cid) AS n \
         FROM c JOIN p ON c.cid = p.id ORDER BY c.cid",
        &[&["1", "1"], &["3", "1"], &["4", "1"], &["5", "0"]],
    );
}

#[test]
fn the_projected_columns_and_the_order_of_the_general_path() {
    let (_d, db) = setup();
    rows_lit(
        &db,
        "SELECT p.t FROM c JOIN p ON c.cid = p.id WHERE EXISTS (SELECT 1) ORDER BY p.t",
        &[&["x"], &["x"], &["y"], &["z"]],
    );
    rows_lit(
        &db,
        "SELECT c.cid, p.id FROM c JOIN p ON c.cid = p.id WHERE p.g = 1 AND EXISTS (SELECT 1) \
         ORDER BY c.cid DESC LIMIT 2",
        &[&["3", "3"], &["1", "1"]],
    );
    rows_lit(
        &db,
        "SELECT c.cid, p.v + p.g AS x FROM c JOIN p ON c.cid = p.id WHERE EXISTS (SELECT 1) \
         ORDER BY c.cid",
        &[&["1", "101"], &["3", "301"], &["4", "402"], &["5", "NULL"]],
    );
}

#[test]
fn three_tables() {
    let (_d, db) = setup();
    // 0.18.8: no row and no error
    set_lit(
        &db,
        &format!("{THREE}p.g = 1 AND EXISTS (SELECT 1)"),
        &[&["1", "1", "70"], &["3", "3", "80"]],
    );
    set_lit(
        &db,
        &format!("{THREE}EXISTS (SELECT 1 FROM c AS x WHERE x.cid = p.id)"),
        &[&["1", "1", "70"], &["3", "3", "80"], &["4", "4", "90"]],
    );
    set_lit(
        &db,
        &format!("{THREE}e.w > 85 AND EXISTS (SELECT 1)"),
        &[&["4", "4", "90"]],
    );
    // without the subquery: the multi-way path
    set_lit(&db, &format!("{THREE}e.w > 85"), &[&["4", "4", "90"]]);
    rows_lit(
        &db,
        "SELECT c.cid, e.w FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id \
         WHERE EXISTS (SELECT 1 FROM p AS q WHERE q.id = e.k AND q.t = 'x') ORDER BY e.w",
        &[&["1", "70"], &["4", "90"]],
    );
}

#[test]
fn with_a_group_by() {
    let (_d, db) = setup();
    // 0.18.8: no row and no error (two tables and a `GROUP BY` take the
    // multi-way path too)
    set_lit(
        &db,
        "SELECT c.cid, p.id, COUNT(*) AS n FROM c JOIN p ON c.cid = p.id \
         WHERE p.g = 1 AND EXISTS (SELECT 1) GROUP BY c.cid, p.id",
        &[&["1", "1", "1"], &["3", "3", "1"]],
    );
    set_lit(
        &db,
        "SELECT c.cid, p.id, SUM(e.w) AS s FROM c JOIN p ON c.cid = p.id \
         JOIN e ON e.k = p.id WHERE p.g = 1 AND EXISTS (SELECT 1) GROUP BY c.cid, p.id",
        &[&["1", "1", "70"], &["3", "3", "80"]],
    );
    // an aggregate of the right table's column next to a correlated subquery
    set_lit(
        &db,
        "SELECT c.g, MAX(p.v) AS m FROM c JOIN p ON c.cid = p.id \
         WHERE EXISTS (SELECT 1 FROM e WHERE e.k = p.id AND e.w > 75) GROUP BY c.g",
        &[&["NULL", "400"], &["2", "300"]],
    );
}

/// 🔴 0.18.9: a qualifier that names a side of the FROM names that side's
/// column. `c.t` — `t` is a column of `p` alone — was taken for a known
/// column (the bare name is, on `p`) and read as `p.t`: `… JOIN … ON
/// c.cid = p.id AND c.v > 200` joined on `p.v`, `SELECT c.t` gave `p.t`.
fn unknown_column(db: &Database, sql: &str) {
    let err = db
        .execute(sql)
        .err()
        .unwrap_or_else(|| panic!("{sql}: read a column the table does not have"));
    assert!(err.to_string().contains("Column not found"), "{sql}: {err}");
}

#[test]
fn a_qualifier_that_names_a_side_names_that_sides_column() {
    let (_d, db) = setup();
    for sql in [
        "SELECT c.cid, c.t FROM c JOIN p ON c.cid = p.id",
        "SELECT p.s FROM c JOIN p ON c.cid = p.id",
        "SELECT c.cid FROM c JOIN p ON c.cid = p.id WHERE c.t = 'x'",
        "SELECT c.cid, p.id FROM c JOIN p ON c.cid = p.id AND c.v > 200",
        "SELECT c.cid FROM c LEFT JOIN p ON c.cid = p.id ORDER BY c.t",
        "SELECT c.cid FROM c JOIN p ON c.cid = p.id GROUP BY c.cid HAVING MAX(c.v) > 0",
        "SELECT c.cid FROM c JOIN p ON c.cid = p.id WHERE EXISTS (SELECT 1 FROM e WHERE e.k = c.t)",
        "SELECT c.cid, e.k FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id WHERE p.w > 80",
        "SELECT c.cid FROM c JOIN p ON c.cid = p.id WHERE c.v = 1 AND EXISTS (SELECT 1)",
    ] {
        unknown_column(&db, sql);
    }
    // the column is where the qualifier says: the statement is read as written
    set_lit(
        &db,
        "SELECT c.cid, p.id FROM c JOIN p ON c.cid = p.id AND p.v > 200",
        &[&["3", "3"], &["4", "4"], &["5", "5"]],
    );
    // a qualifier that names no side is judged by the column alone, as before
    set_lit(
        &db,
        "SELECT c.cid FROM p AS q JOIN c ON c.cid = q.id WHERE x.t = 'x'",
        &[&["1"], &["4"]],
    );
}
