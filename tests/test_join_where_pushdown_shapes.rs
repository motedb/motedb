//! 🔴 0.18.9 regression — the WHERE of a two-table join: every conjunct that
//! names the columns of one side only is applied to that side's rows before
//! the join, and the rows are the ones the same WHERE gives after it.
//!
//! 0.18.8 took `alias.col op literal` alone. An `IN`, a `BETWEEN`, an `OR`, a
//! negation, a function or a bare column name stayed after the join — on the
//! lookup route (`… ON c.cid = p.id`, `p.id` a primary key) every row of the
//! left table was looked up by key before it was seen. The nullable side of
//! an outer join takes a conjunct only when it is not TRUE on NULLs: a kept
//! row whose matches all fail it gets a padded row, and the WHERE must drop
//! that one as it would have dropped the real matches. `IS NULL`, a function
//! and a CASE on that side stay after the join.
//!
//! The expected values agree with SQLite on the same data. The last test
//! reads every shape through the general path as well (a subquery in the
//! WHERE takes a statement there) and asks for the same rows.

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
    let mut r = rows(db, sql);
    r.sort();
    r
}

fn cols(db: &Database, sql: &str) -> Vec<String> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { columns, .. } = result else {
        panic!("{sql}: no rows");
    };
    columns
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
const RIGHT: &str = "SELECT c.cid, p.id FROM c RIGHT JOIN p ON c.cid = p.id WHERE ";

#[test]
fn inner_join_every_shape() {
    let (_d, db) = setup();
    // `c.cid = p.id`, `p.id` a primary key: the lookup route
    set_lit(
        &db,
        &format!("{INNER}c.cid IN (1, 3, 5)"),
        &[&["1", "1"], &["3", "3"], &["5", "5"]],
    );
    set_lit(
        &db,
        &format!("{INNER}c.cid BETWEEN 2 AND 4"),
        &[&["3", "3"], &["4", "4"]],
    );
    set_lit(
        &db,
        &format!("{INNER}c.cid < 2 OR c.cid > 4"),
        &[&["1", "1"], &["5", "5"]],
    );
    set_lit(&db, &format!("{INNER}cid < 3"), &[&["1", "1"]]);
    set_lit(
        &db,
        &format!("{INNER}NOT (c.cid >= 3) AND c.cid < 3"),
        &[&["1", "1"]],
    );
    set_lit(&db, &format!("{INNER}NOT (c.cid >= 3)"), &[&["1", "1"]]);
    set_lit(
        &db,
        &format!("{INNER}c.cid NOT BETWEEN 2 AND 5"),
        &[&["1", "1"]],
    );
    set_lit(&db, &format!("{INNER}c.g = 1"), &[&["1", "1"]]);
    set_lit(&db, &format!("{INNER}p.g = 1"), &[&["1", "1"], &["3", "3"]]);
    set_lit(
        &db,
        &format!("{INNER}ABS(c.w) > 35"),
        &[&["4", "4"], &["5", "5"]],
    );
    set_lit(&db, &format!("{INNER}c.w IS NULL"), &[]);
    set_lit(
        &db,
        &format!("{INNER}c.g IS NOT NULL"),
        &[&["1", "1"], &["3", "3"], &["5", "5"]],
    );
    set_lit(
        &db,
        &format!("{INNER}NOT (c.g = 1)"),
        &[&["3", "3"], &["5", "5"]],
    );
    set_lit(
        &db,
        &format!("{INNER}c.s LIKE 'a%'"),
        &[&["1", "1"], &["4", "4"]],
    );
    set_lit(&db, &format!("{INNER}LOWER(c.s) = 'A'"), &[]);
    set_lit(
        &db,
        &format!("{INNER}LOWER(c.s) = 'a'"),
        &[&["1", "1"], &["4", "4"]],
    );
    set_lit(
        &db,
        &format!("{INNER}CASE WHEN c.g = 1 THEN 1 ELSE 0 END = 1"),
        &[&["1", "1"]],
    );
    set_lit(
        &db,
        &format!("{INNER}-c.w < -35"),
        &[&["4", "4"], &["5", "5"]],
    );
    // both sides, each read on its own
    set_lit(&db, &format!("{INNER}c.g = 1 AND p.g = 2"), &[]);
    set_lit(
        &db,
        &format!("{INNER}c.g IN (1, 2) AND c.w IS NOT NULL AND p.t LIKE '%x%'"),
        &[&["1", "1"]],
    );
    set_lit(
        &db,
        &format!("{INNER}c.w > 20 AND c.w < 60 AND p.t <> 'y'"),
        &[&["4", "4"], &["5", "5"]],
    );
    // with an `ORDER BY` and a `LIMIT`
    rows_lit(
        &db,
        "SELECT c.cid, p.id FROM c JOIN p ON c.cid = p.id WHERE c.g = 1 ORDER BY c.cid DESC LIMIT 2",
        &[&["1", "1"]],
    );
}

#[test]
fn the_hash_route_and_the_written_order() {
    let (_d, db) = setup();
    // the left table is the one without the key: the hash route
    set_lit(
        &db,
        "SELECT c.cid, p.id FROM p JOIN c ON c.cid = p.id WHERE c.cid BETWEEN 2 AND 4",
        &[&["3", "3"], &["4", "4"]],
    );
    set_lit(
        &db,
        "SELECT c.cid, p.v FROM c JOIN p ON p.id = c.cid WHERE c.cid IN (5, 1)",
        &[&["1", "100"], &["5", "500"]],
    );
    // aliases
    set_lit(
        &db,
        "SELECT x.cid, y.v FROM c AS x JOIN p AS y ON x.cid = y.id \
         WHERE x.cid IN (2, 4) AND y.t LIKE 'x'",
        &[&["4", "400"]],
    );
    // `ON` written with the right table's column first
    set_lit(
        &db,
        "SELECT c.cid, p.id FROM c JOIN p ON p.id = c.cid WHERE p.v BETWEEN 300 AND 500",
        &[&["3", "3"], &["4", "4"], &["5", "5"]],
    );
}

#[test]
fn left_join_the_nullable_side() {
    let (_d, db) = setup();
    // the kept side: any condition
    set_lit(
        &db,
        &format!("{LEFT}c.cid IN (2, 4)"),
        &[&["2", "NULL"], &["4", "4"]],
    );
    set_lit(
        &db,
        &format!("{LEFT}c.g = 1 OR c.g = 2"),
        &[
            &["1", "1"],
            &["2", "NULL"],
            &["3", "3"],
            &["5", "5"],
            &["6", "NULL"],
        ],
    );
    set_lit(&db, &format!("{LEFT}c.w IS NULL"), &[&["2", "NULL"]]);
    // the nullable side: conditions that are not TRUE on NULLs
    set_lit(
        &db,
        &format!("{LEFT}p.id IN (3, 5, 99)"),
        &[&["3", "3"], &["5", "5"]],
    );
    set_lit(
        &db,
        &format!("{LEFT}p.id BETWEEN 3 AND 5"),
        &[&["3", "3"], &["4", "4"], &["5", "5"]],
    );
    set_lit(
        &db,
        &format!("{LEFT}p.id NOT IN (3, 5)"),
        &[&["1", "1"], &["4", "4"]],
    );
    set_lit(&db, &format!("{LEFT}NOT (p.g = 1)"), &[&["4", "4"]]);
    set_lit(
        &db,
        &format!("{LEFT}p.g IN (1)"),
        &[&["1", "1"], &["3", "3"]],
    );
    set_lit(
        &db,
        &format!("{LEFT}p.t LIKE 'x'"),
        &[&["1", "1"], &["4", "4"]],
    );
    set_lit(&db, &format!("{LEFT}v > 350"), &[&["4", "4"], &["5", "5"]]);
    set_lit(
        &db,
        &format!("{LEFT}p.v IS NOT NULL AND p.g = 2"),
        &[&["4", "4"]],
    );
    set_lit(
        &db,
        &format!("{LEFT}p.id IS NOT NULL"),
        &[&["1", "1"], &["3", "3"], &["4", "4"], &["5", "5"]],
    );
    // the nullable side: TRUE on NULLs — the padded rows are the answer
    set_lit(
        &db,
        &format!("{LEFT}p.g IS NULL"),
        &[&["2", "NULL"], &["5", "5"], &["6", "NULL"]],
    );
    set_lit(
        &db,
        &format!("{LEFT}COALESCE(p.v, 0) = 0"),
        &[&["2", "NULL"], &["6", "NULL"]],
    );
    set_lit(
        &db,
        &format!("{LEFT}CASE WHEN p.g = 1 THEN 1 ELSE 0 END = 1"),
        &[&["1", "1"], &["3", "3"]],
    );
    // both sides
    set_lit(&db, &format!("{LEFT}c.g = 2 AND p.t = 'x'"), &[]);
    // the other conjuncts of `ON` are a condition of the join
    set_lit(
        &db,
        "SELECT c.cid, p.id FROM c LEFT JOIN p ON c.cid = p.id AND p.g = 1 \
         WHERE c.cid BETWEEN 3 AND 5",
        &[&["3", "3"], &["4", "NULL"], &["5", "NULL"]],
    );
    set_lit(
        &db,
        "SELECT c.cid, p.id FROM c LEFT JOIN p ON c.cid = p.id AND p.g = 1 WHERE p.g = 1",
        &[&["1", "1"], &["3", "3"]],
    );
    set_lit(
        &db,
        "SELECT c.cid, p.id FROM c LEFT JOIN p ON c.cid = p.id AND p.g = 1 WHERE p.id IS NOT NULL",
        &[&["1", "1"], &["3", "3"]],
    );
}

#[test]
fn right_join() {
    let (_d, db) = setup();
    // the right table is the kept side
    set_lit(
        &db,
        &format!("{RIGHT}p.id IN (1, 9)"),
        &[&["1", "1"], &["NULL", "9"]],
    );
    set_lit(
        &db,
        &format!("{RIGHT}p.id BETWEEN 3 AND 5"),
        &[&["3", "3"], &["4", "4"], &["5", "5"]],
    );
    // the left table is the nullable one
    set_lit(&db, &format!("{RIGHT}c.w IS NULL"), &[&["NULL", "9"]]);
    set_lit(
        &db,
        &format!("{RIGHT}c.w IS NOT NULL"),
        &[&["1", "1"], &["3", "3"], &["4", "4"], &["5", "5"]],
    );
    set_lit(&db, &format!("{RIGHT}c.g = 2"), &[&["3", "3"], &["5", "5"]]);
    set_lit(&db, &format!("{RIGHT}ABS(c.w) > 45"), &[&["5", "5"]]);
    set_lit(
        &db,
        &format!("{RIGHT}COALESCE(c.w, 0) = 0"),
        &[&["NULL", "9"]],
    );
}

#[test]
fn what_names_both_tables_is_read_after_the_join() {
    let (_d, db) = setup();
    set_lit(&db, &format!("{INNER}c.g = p.g"), &[&["1", "1"]]);
    set_lit(
        &db,
        &format!("{INNER}c.w + p.v > 400"),
        &[&["4", "4"], &["5", "5"]],
    );
    set_lit(
        &db,
        &format!("{INNER}c.cid IN (2, 4) OR p.id IN (1, 9)"),
        &[&["1", "1"], &["4", "4"]],
    );
    set_lit(&db, &format!("{INNER}c.g = 1 AND p.g = 2"), &[]);
    // a bare name both tables have is still refused
    assert!(db
        .execute("SELECT c.cid FROM c JOIN p ON c.cid = p.id WHERE g = 1")
        .is_err());
    // an `IN (SELECT …)` of one side
    set_lit(
        &db,
        &format!("{INNER}c.cid NOT IN (SELECT cid FROM c WHERE cid > 2)"),
        &[&["1", "1"]],
    );
}

#[test]
fn aggregates_over_a_pushed_condition() {
    let (_d, db) = setup();
    rows_lit(
        &db,
        "SELECT COUNT(*) FROM c LEFT JOIN p ON c.cid = p.id WHERE p.g = 1",
        &[&["2"]],
    );
    set_lit(
        &db,
        "SELECT c.cid, COUNT(*) AS n FROM c JOIN p ON c.cid = p.id WHERE c.g IS NOT NULL \
         GROUP BY c.cid",
        &[&["1", "1"], &["3", "1"], &["5", "1"]],
    );
}

/// The same statement with a subquery in the WHERE goes down the general
/// path: the rows have to be the same there.
#[test]
fn the_same_rows_on_the_general_path() {
    let (_d, db) = setup();
    let conditions = [
        "c.cid IN (1, 3, 5)",
        "c.cid BETWEEN 2 AND 4",
        "c.cid < 2 OR c.cid > 4",
        "cid < 3",
        "NOT (c.cid >= 3)",
        "c.g = 1",
        "p.g = 1",
        "ABS(c.w) > 35",
        "c.w IS NULL",
        "NOT (c.g = 1)",
        "c.s LIKE 'a%'",
        "LOWER(c.s) = 'a'",
        "CASE WHEN c.g = 1 THEN 1 ELSE 0 END = 1",
        "c.g IN (1, 2) AND c.w IS NOT NULL AND p.t LIKE '%x%'",
        "c.g = 2 AND p.t = 'x'",
        "c.g = p.g",
        "p.v > 350",
        "p.id IS NOT NULL",
        "p.g IS NULL",
        "COALESCE(p.v, 0) = 0",
        "CASE WHEN p.g = 1 THEN 1 ELSE 0 END = 1",
        "c.g IS NULL OR p.t = 'z'",
    ];
    for join in ["JOIN", "LEFT JOIN", "RIGHT JOIN"] {
        for cond in conditions {
            let fast = format!("SELECT c.cid, p.id FROM c {join} p ON c.cid = p.id WHERE {cond}");
            let general = format!("{fast} AND EXISTS (SELECT 1)");
            assert_eq!(rows_set(&db, &general), rows_set(&db, &fast), "{general}");
        }
    }
    // three tables: the multi-way path and the general one
    for cond in [
        "p.g = 1",
        "e.w > 85",
        "p.t LIKE 'x'",
        "c.w IS NULL OR p.t = 'z'",
        "NOT (p.g = 1)",
    ] {
        let fast = format!(
            "SELECT c.cid, p.id, e.w FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id WHERE {cond}"
        );
        let general = format!("{fast} AND EXISTS (SELECT 1)");
        assert_eq!(rows_set(&db, &general), rows_set(&db, &fast), "{general}");
    }
}

/// 🔴 0.18.9: every join path names a selected column by its column name
/// (`SELECT a.id, d.k …` → `id, k`). The multi-way path — three tables, or
/// two with a `GROUP BY` — named them as written (`a.id, d.k`).
#[test]
fn every_join_path_names_a_column_the_same() {
    let (_d, db) = setup();
    let two = "SELECT c.cid, e.w FROM c JOIN e ON e.k = c.cid";
    let three = "SELECT c.cid, e.w FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id";
    assert_eq!(cols(&db, two), vec!["cid", "w"]);
    assert_eq!(cols(&db, three), vec!["cid", "w"], "{three}");
    assert_eq!(
        cols(
            &db,
            "SELECT * FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id"
        ),
        vec!["cid", "g", "s", "w", "id", "g", "t", "v", "k", "w"]
    );
    assert_eq!(
        cols(
            &db,
            "SELECT *, e.w FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id"
        ),
        vec!["cid", "g", "s", "w", "id", "g", "t", "v", "k", "w", "w"]
    );
    assert_eq!(
        cols(
            &db,
            "SELECT p.*, c.g FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id"
        ),
        vec!["id", "g", "t", "v", "g"]
    );
    assert_eq!(
        cols(
            &db,
            "SELECT c.cid AS x, e.w FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id"
        ),
        vec!["x", "w"]
    );
    // a key of `ORDER BY` is still found by its written name
    rows_lit(
        &db,
        "SELECT c.cid, e.w FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id \
         ORDER BY e.w DESC, c.cid",
        &[&["4", "90"], &["3", "80"], &["1", "70"]],
    );
    rows_lit(
        &db,
        "SELECT c.cid, e.w FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id \
         ORDER BY c.cid DESC LIMIT 2",
        &[&["4", "90"], &["3", "80"]],
    );
    rows_lit(
        &db,
        "SELECT c.cid AS x, e.w FROM c JOIN p ON c.cid = p.id JOIN e ON e.k = p.id \
         ORDER BY x DESC LIMIT 1",
        &[&["4", "90"]],
    );
}
