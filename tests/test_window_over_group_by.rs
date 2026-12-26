//! 🔴 0.18.8 regression — window functions over a GROUP BY result, and the
//! places a window function can appear.
//!
//! * An aggregate over the groups (`SUM(COUNT(*)) OVER ()`) came out NULL: the
//!   argument was evaluated row by row on the aggregated rows.
//! * `RANK() OVER (ORDER BY SUM(x))` ordered by nothing unless `SUM(x)` was an
//!   aliased output column — every group ranked 1.
//! * An `ORDER BY` key of the window that is an expression (`ORDER BY x + 1`,
//!   `ORDER BY -x`) was skipped.
//! * The base query kept the statement's `ORDER BY` / `LIMIT` / `OFFSET` and
//!   applied them before the window saw the rows.
//! * A window function in the outer `ORDER BY`, inside a `CASE`, and anywhere
//!   but the top-level statement (derived table, CTE, subquery, a UNION
//!   branch, `INSERT … SELECT`) was not executed.
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g TEXT, x INT)")
        .unwrap();
    // g: a → x 10, 20, 1;  b → 30, 5;  c → 7
    db.execute(
        "INSERT INTO t VALUES (1,'a',10), (2,'a',20), (3,'b',30), (4,'b',5), (5,'a',1), (6,'c',7)",
    )
    .unwrap();
    (dir, db)
}

/// Rows as strings, sorted (many of these queries have no ORDER BY of their
/// own; the order of the groups or of the source rows is not what is tested).
fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap();
    let QueryResult::Select { rows, .. } = result else {
        panic!("{sql}: no rows");
    };
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Integer(i) => i.to_string(),
                    Value::Null => "NULL".to_string(),
                    Value::Text(t) => t.as_str().to_string(),
                    Value::Bool(b) => b.to_string(),
                    other => panic!("{sql}: {other:?}"),
                })
                .collect()
        })
        .collect()
}

fn sorted(mut v: Vec<Vec<String>>) -> Vec<Vec<String>> {
    v.sort();
    v
}

fn columns(db: &Database, sql: &str) -> Vec<String> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap();
    let QueryResult::Select { columns, .. } = result else {
        panic!("{sql}: no rows");
    };
    columns
}

#[test]
fn an_aggregate_over_the_groups() {
    let (_d, db) = setup();
    assert_eq!(
        sorted(rows(
            &db,
            "SELECT g, SUM(COUNT(*)) OVER () FROM t GROUP BY g"
        )),
        vec![["a", "6"], ["b", "6"], ["c", "6"]]
    );
    assert_eq!(
        sorted(rows(&db, "SELECT g, SUM(SUM(x)) OVER () FROM t GROUP BY g")),
        vec![["a", "73"], ["b", "73"], ["c", "73"]]
    );
    // an expression of aggregates as the argument
    assert_eq!(
        sorted(rows(
            &db,
            "SELECT g, SUM(MAX(x) - MIN(x)) OVER () FROM t GROUP BY g"
        )),
        vec![["a", "44"], ["b", "44"], ["c", "44"]]
    );
    // the groups alone, no group column in the SELECT list
    assert_eq!(
        sorted(rows(&db, "SELECT SUM(COUNT(*)) OVER () FROM t GROUP BY g")),
        vec![["6"], ["6"], ["6"]]
    );
}

#[test]
fn ordering_by_an_aggregate_that_is_not_an_output_column() {
    let (_d, db) = setup();
    // a=31, b=35, c=7 → b first
    assert_eq!(
        rows(
            &db,
            "SELECT g, RANK() OVER (ORDER BY SUM(x) DESC) AS r FROM t GROUP BY g ORDER BY g"
        ),
        vec![["a", "2"], ["b", "1"], ["c", "3"]]
    );
    // an expression of the aggregate
    assert_eq!(
        rows(
            &db,
            "SELECT g, RANK() OVER (ORDER BY SUM(x) * 1 DESC) AS r FROM t GROUP BY g ORDER BY g"
        ),
        vec![["a", "2"], ["b", "1"], ["c", "3"]]
    );
    // two keys, the second one a group column
    assert_eq!(
        rows(
            &db,
            "SELECT g, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC, g) AS r \
             FROM t GROUP BY g ORDER BY g"
        ),
        vec![["a", "3", "1"], ["b", "2", "2"], ["c", "1", "3"]]
    );
    // an expression around the window, over the groups
    assert_eq!(
        rows(
            &db,
            "SELECT g, RANK() OVER (ORDER BY SUM(x) DESC) + COUNT(*) AS v \
             FROM t GROUP BY g ORDER BY g"
        ),
        vec![["a", "5"], ["b", "3"], ["c", "4"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT g, CASE WHEN RANK() OVER (ORDER BY SUM(x) DESC) = 1 THEN 'top' ELSE g END AS t \
             FROM t GROUP BY g ORDER BY g"
        ),
        vec![["a", "a"], ["b", "top"], ["c", "c"]]
    );
}

#[test]
fn limit_offset_and_order_by_apply_after_the_window() {
    let (_d, db) = setup();
    // LIMIT 1 keeps the first group in the default (group key) order; the
    // window still sees all three groups.
    assert_eq!(
        rows(
            &db,
            "SELECT g, ROW_NUMBER() OVER (ORDER BY SUM(x) DESC) AS r FROM t GROUP BY g LIMIT 1"
        ),
        vec![["a", "2"]]
    );
    // … and ordered by the window's value, it keeps the first one of that order
    assert_eq!(
        rows(
            &db,
            "SELECT g, SUM(x), ROW_NUMBER() OVER (ORDER BY SUM(x) DESC) AS r \
             FROM t GROUP BY g ORDER BY r LIMIT 1"
        ),
        vec![["b", "35", "1"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT g, RANK() OVER (ORDER BY SUM(x) DESC) AS r FROM t GROUP BY g ORDER BY g"
        ),
        vec![["a", "2"], ["b", "1"], ["c", "3"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT g, RANK() OVER (ORDER BY g) FROM t GROUP BY g ORDER BY g LIMIT 1 OFFSET 1"
        ),
        vec![["b", "2"]]
    );
}

#[test]
fn expression_keys_in_the_window_order() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT id, ROW_NUMBER() OVER (ORDER BY x + 1) AS r FROM t ORDER BY r"
        ),
        vec![
            ["5", "1"],
            ["4", "2"],
            ["6", "3"],
            ["1", "4"],
            ["2", "5"],
            ["3", "6"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, RANK() OVER (ORDER BY -x) AS r FROM t ORDER BY r"
        ),
        vec![
            ["3", "1"],
            ["2", "2"],
            ["1", "3"],
            ["6", "4"],
            ["4", "5"],
            ["5", "6"]
        ]
    );
    // a running aggregate ordered by an expression: the frame ends with the
    // row's peers — remainder 1 (x = 10, 1, 7) carries remainder 0 (x = 30)
    // before it, remainder 2 (x = 5, 20) carries both
    assert_eq!(
        rows(
            &db,
            "SELECT id, SUM(x) OVER (ORDER BY x % 3) FROM t ORDER BY id"
        ),
        vec![
            ["1", "48"],
            ["2", "73"],
            ["3", "30"],
            ["4", "73"],
            ["5", "48"],
            ["6", "48"]
        ]
    );
    // a key that names no column of the source is an error, not "no order"
    let e = db
        .execute("SELECT id, x + 1 AS k, ROW_NUMBER() OVER (ORDER BY k) FROM t")
        .err()
        .expect("`OVER (ORDER BY k)` names a SELECT alias: an error");
    assert!(e.to_string().contains("k"), "{e}");
}

#[test]
fn a_window_function_in_the_outer_order_by() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM t ORDER BY ROW_NUMBER() OVER (ORDER BY x DESC)"
        ),
        vec![["3"], ["2"], ["1"], ["6"], ["4"], ["5"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM t ORDER BY ROW_NUMBER() OVER (ORDER BY x DESC) + 1, id"
        ),
        vec![["3"], ["2"], ["1"], ["6"], ["4"], ["5"]]
    );
    // grouped
    assert_eq!(
        rows(
            &db,
            "SELECT g, SUM(x) AS s FROM t GROUP BY g \
             ORDER BY ROW_NUMBER() OVER (ORDER BY SUM(x) DESC)"
        ),
        vec![["b", "35"], ["a", "31"], ["c", "7"]]
    );
}

#[test]
fn a_window_function_inside_a_case() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT id, CASE WHEN RANK() OVER (ORDER BY x) = 1 THEN 'top' ELSE g END AS t \
             FROM t ORDER BY id"
        ),
        vec![
            ["1", "a"],
            ["2", "a"],
            ["3", "b"],
            ["4", "b"],
            ["5", "top"],
            ["6", "c"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, ROW_NUMBER() OVER (ORDER BY x) IN (1, 2) AS top2 FROM t ORDER BY id"
        ),
        vec![
            ["1", "false"],
            ["2", "false"],
            ["3", "false"],
            ["4", "true"],
            ["5", "true"],
            ["6", "false"]
        ]
    );
}

#[test]
fn a_window_function_in_a_nested_position() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT q.id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY x) AS r FROM t) q \
             WHERE q.r <= 2 ORDER BY q.id"
        ),
        vec![["4"], ["5"]]
    );
    assert_eq!(
        rows(
            &db,
            "WITH w AS (SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC) AS r FROM t) \
             SELECT id FROM w WHERE r = 1"
        ),
        vec![["6"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM t WHERE id IN \
             (SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC) AS r FROM t) q \
              WHERE q.r = 1)"
        ),
        vec![["6"]]
    );
    // a branch of a set operation
    assert_eq!(
        rows(
            &db,
            "SELECT g, RANK() OVER (ORDER BY SUM(x) DESC) AS r FROM t GROUP BY g \
             UNION SELECT 'z', 0 ORDER BY g"
        ),
        vec![["a", "2"], ["b", "1"], ["c", "3"], ["z", "0"]]
    );
    // INSERT … SELECT
    db.execute("CREATE TABLE dest (id INT PRIMARY KEY)")
        .unwrap();
    db.execute(
        "INSERT INTO dest (id) \
         SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS r FROM t) q WHERE q.r <= 2",
    )
    .unwrap();
    assert_eq!(
        rows(&db, "SELECT id FROM dest ORDER BY id"),
        vec![["1"], ["2"]]
    );
    // EXPLAIN runs the statement
    db.execute("EXPLAIN SELECT id, ROW_NUMBER() OVER (ORDER BY x) FROM t")
        .unwrap_or_else(|e| panic!("EXPLAIN: {e}"));
    db.execute("EXPLAIN SELECT g, SUM(COUNT(*)) OVER () FROM t GROUP BY g")
        .unwrap_or_else(|e| panic!("EXPLAIN: {e}"));
}

#[test]
fn result_column_names() {
    let (_d, db) = setup();
    // the statement's text, `OVER (…)` included
    assert_eq!(
        columns(&db, "SELECT g, SUM(COUNT(*)) OVER () FROM t GROUP BY g"),
        vec!["g", "SUM(COUNT(*)) OVER ()"]
    );
    assert_eq!(
        columns(&db, "SELECT id, ROW_NUMBER() OVER (ORDER BY x + 1) FROM t"),
        vec!["id", "ROW_NUMBER() OVER (ORDER BY x + 1)"]
    );
    assert_eq!(
        columns(
            &db,
            "SELECT id, RANK() OVER (PARTITION BY g ORDER BY -x DESC) FROM t"
        ),
        vec!["id", "RANK() OVER (PARTITION BY g ORDER BY -x DESC)"]
    );
    // an expression next to a window function keeps the name every other path
    // gives it
    assert_eq!(
        columns(&db, "SELECT id, x + 1, ROW_NUMBER() OVER () FROM t"),
        vec!["id", "expr_1", "ROW_NUMBER() OVER ()"]
    );
    assert_eq!(
        columns(
            &db,
            "SELECT g, SUM(x) + 1, ROW_NUMBER() OVER () FROM t GROUP BY g"
        ),
        vec!["g", "SUM(x) + 1", "ROW_NUMBER() OVER ()"]
    );
    // a window function inside a compound expression: the statement's text,
    // not the executor's Debug dump of the window
    assert_eq!(
        columns(
            &db,
            "SELECT id, CASE WHEN ROW_NUMBER() OVER (ORDER BY id) = 1 THEN 'first' ELSE 'other' END \
             FROM t"
        ),
        vec![
            "id",
            "CASE WHEN ROW_NUMBER() OVER (ORDER BY id) = 1 THEN 'first' ELSE 'other' END"
        ]
    );
    assert_eq!(
        columns(
            &db,
            "SELECT id, LAG(x, 2, 0) OVER (ORDER BY id), ABS(SUM(x) OVER ()) FROM t"
        ),
        vec![
            "id",
            "LAG(x, 2, 0) OVER (ORDER BY id)",
            "ABS(SUM(x) OVER ())"
        ]
    );
}
